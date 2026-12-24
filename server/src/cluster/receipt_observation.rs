//! Synchronous API routing observes accepted work without submitting it again.
use super::{Result, route_failure, unknown};
use crate::{
    api::response::{EncodedResponse, encode_error, encode_synchronous_receipt},
    protocol,
    request_queue::{Receipt, RequestRecord, RequestState},
    storage::context::RequestContext,
};
use futures_util::FutureExt;
use nabedra_rt::time;
use nabedra_rt::time::timeout_at;
use std::{
    future::Future,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use uuid::Uuid;

pub(super) trait QueueAccess {
    fn submit(
        &self,
        body: Vec<u8>,
        context: Option<RequestContext>,
        disconnect: impl Future + Send,
    ) -> impl Future<Output = Result<RequestRecord>> + Send;
    fn lookup(
        &self,
        run_id: Uuid,
        request_id: Uuid,
        context: Option<RequestContext>,
    ) -> impl Future<Output = Result<Receipt>> + Send;
}

/// How long nobody may prove that the work is alive. Work itself takes as long as it takes: the machine that
/// does it proves that it goes on, and the clock starts again.
pub(super) const SILENCE: Duration = Duration::from_secs(25);
/// Work that failed and is tried again only counts as alive once it runs for this long.
const STEADY: Duration = Duration::from_secs(5);
/// How often work may fail and be tried again while somebody waits for it.
const MAX_TROUBLES: usize = 10;
const MIN_POLL_INTERVAL: Duration = Duration::from_millis(25);
const MAX_POLL_INTERVAL: Duration = Duration::from_millis(400);

/// How long to wait before the next look. Work that takes long is looked at less often.
fn next_look(last: Duration, waited: Duration) -> Duration {
    let slow = (waited / 50).min(Duration::from_secs(2));
    (last * 2).min(MAX_POLL_INTERVAL.max(slow))
}

fn transient(code: protocol::ErrorCode) -> bool {
    matches!(
        code,
        protocol::ErrorCode::StorageUnavailable
            | protocol::ErrorCode::Overloaded
            | protocol::ErrorCode::OutcomeUnknown
    )
}

pub(super) fn unobserved(id: Uuid, mutation: bool) -> EncodedResponse {
    let error = if mutation {
        unknown()
    } else {
        protocol::ProtocolError::new(
            protocol::ErrorCode::StorageUnavailable,
            "the machine that did this doesn't answer. Nothing was changed, so ask again",
            protocol::Outcome::NotApplied,
        )
    };
    encode_error(Some(id), error)
}

pub(super) async fn route<Q: QueueAccess, S>(
    queue: &Q,
    bytes: Vec<u8>,
    context: Option<RequestContext>,
    staging: S,
    disconnect: impl Future + Send,
) -> Result<EncodedResponse> {
    let parsed = protocol::parse_request(&bytes)?;
    let id = parsed.request_id;
    let mutation = parsed.operation.is_mutation();
    drop(parsed);
    let completion_end = time::now() + SILENCE;
    let gone = AtomicBool::new(false);
    let mut disconnect = std::pin::pin!(
        async {
            disconnect.await;
            gone.store(true, Ordering::Relaxed);
        }
        .fuse()
    );
    // While a machine joins, leaves or fails, the queue takes nothing for a moment. A request that
    // provably got nowhere waits here instead of failing. It keeps its identity, so a copy that
    // arrived after all is the same request.
    let submitted = timeout_at(completion_end, async {
        let mut pause = MIN_POLL_INTERVAL;
        loop {
            let submitted = queue
                .submit(bytes.clone(), context.clone(), disconnect.as_mut())
                .await;
            match submitted {
                Err(error)
                    if (error.code == protocol::ErrorCode::StorageUnavailable
                        && error.outcome == protocol::Outcome::NotApplied
                        // Perhaps some machines have a copy. The same request again finds it.
                        || error.code == protocol::ErrorCode::OutcomeUnknown)
                        && !gone.load(Ordering::Relaxed)
                        && time::now() + pause < completion_end =>
                {
                    time::sleep(pause).await;
                    pause = (pause * 2).min(MAX_POLL_INTERVAL);
                }
                submitted => return submitted,
            }
        }
    })
    .await;
    let record = match submitted {
        Ok(Ok(record)) if time::now() < completion_end => record,
        Ok(Err(error)) if time::now() < completion_end => {
            return Ok(route_failure(id, false, error));
        }
        _ => return Ok(unobserved(id, mutation)),
    };
    let run_id = record.run_id;
    let request_id = record.request_id;
    drop(record);
    drop(bytes);
    drop(staging);
    // The worker owns accepted work. The client only owns observation.
    tokio::select! {
        biased;
        _ = disconnect => Ok(unobserved(id, mutation)),
        response = observe(queue, id, mutation, run_id, request_id, context) => response,
    }
}

async fn observe(
    queue: &impl QueueAccess,
    id: Uuid,
    mutation: bool,
    run_id: Uuid,
    request_id: Uuid,
    context: Option<RequestContext>,
) -> Result<EncodedResponse> {
    let began = time::now();
    let (mut heard, mut trouble) = (began, None);
    let mut troubles = 0;
    let mut failures = 0u32;
    let mut poll_interval = MIN_POLL_INTERVAL;
    loop {
        // QueueAccess::lookup reloads authority and signs a new exchange each
        // time. This helper has no path back to Submit after acceptance.
        let end = heard + SILENCE;
        let observation =
            match timeout_at(end, queue.lookup(run_id, request_id, context.clone())).await {
                Ok(result) if time::now() < end => result,
                _ => return Ok(unobserved(id, mutation)),
            };
        let receipt = match observation {
            Ok(receipt) => receipt,
            // Another machine takes over accepted changes. Lost reads can be asked again at once.
            Err(error)
                if transient(error.code)
                    && (mutation || error.code != protocol::ErrorCode::OutcomeUnknown) =>
            {
                let backoff = Duration::from_millis(50 << failures.min(4));
                failures += 1;
                if time::now() + backoff >= end {
                    return Ok(unobserved(id, mutation));
                }
                time::sleep(backoff).await;
                continue;
            }
            Err(error) => {
                return Ok(if mutation {
                    route_failure(id, true, error)
                } else if error.code == protocol::ErrorCode::NotFound {
                    encode_error(Some(id), error)
                } else {
                    unobserved(id, false)
                });
            }
        };
        if receipt.run_id != run_id || receipt.request_id != request_id {
            return Ok(unobserved(id, mutation));
        }
        failures = 0;
        if receipt.state == RequestState::Abandoned {
            return Ok(unobserved(id, mutation));
        }
        if receipt.state.terminal() {
            return Ok(encode_synchronous_receipt(receipt));
        }
        let now = time::now();
        if receipt.state == RequestState::Reconciling {
            troubles += usize::from(trouble.is_none());
            trouble = Some(now);
            if troubles > MAX_TROUBLES {
                return Ok(unobserved(id, mutation));
            }
        } else if trouble.is_none_or(|last| now - last >= STEADY) {
            (heard, trouble) = (now, None);
        }
        time::sleep_until((now + poll_interval).min(heard + SILENCE)).await;
        poll_interval = next_look(poll_interval, now - began);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        node::http::failure,
        protocol::ErrorCode,
        request_queue::{QueueLimits, RequestQueue},
    };
    use nabedra_rt::{ids, time};
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex, atomic::AtomicUsize},
    };
    use tokio::time::Instant;
    struct IngressCharge(Arc<AtomicBool>);
    impl Drop for IngressCharge {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    struct LookupCharge(Arc<AtomicUsize>);
    impl Drop for LookupCharge {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    struct Script {
        accepted: RequestRecord,
        submissions: Mutex<Vec<(Vec<u8>, Option<RequestContext>)>>,
        observations: Mutex<Vec<(Uuid, Uuid, Option<RequestContext>, Instant)>>,
        replies: Mutex<VecDeque<(Duration, Result<Receipt>)>>,
        released: Arc<AtomicBool>,
        active: Arc<AtomicUsize>,
    }
    impl QueueAccess for Script {
        async fn submit(
            &self,
            body: Vec<u8>,
            context: Option<RequestContext>,
            _disconnect: impl Future + Send,
        ) -> Result<RequestRecord> {
            self.submissions.lock().unwrap().push((body, context));
            Ok(self.accepted.clone())
        }
        async fn lookup(
            &self,
            run: Uuid,
            id: Uuid,
            context: Option<RequestContext>,
        ) -> Result<Receipt> {
            assert!(
                self.released.load(Ordering::SeqCst),
                "ingress charge must be released before observation"
            );
            self.observations
                .lock()
                .unwrap()
                .push((run, id, context, time::now()));
            self.active.fetch_add(1, Ordering::SeqCst);
            let _charge = LookupCharge(self.active.clone());
            let (delay, result) = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected extra observation");
            time::sleep(delay).await;
            result
        }
    }
    fn fixture() -> (Script, Vec<u8>, RequestContext) {
        fixture_for(true)
    }
    fn fixture_for(mutation: bool) -> (Script, Vec<u8>, RequestContext) {
        let id = ids::uuid_v4();
        let member = ids::uuid_v4();
        let context:RequestContext=serde_json::from_value(serde_json::json!({"version":1,"bucket":"tenant-data","region":"eu-west-1","prefix":"db/","credentials":{"access_key_id":"accepted","secret_access_key":"fixture-secret","session_token":null,"expires_at":null}})).unwrap();
        let body=serde_json::to_vec(&serde_json::json!({"request_id":id,"operation":"table.create","payload":{"name":"original","columns":[["id","int"]],"key":"id","format":"parquet"}})).unwrap();
        let body = if mutation {
            body
        } else {
            serde_json::to_vec(&serde_json::json!({"request_id":id,"operation":"table.get","payload":{"table_id":ids::uuid_v4(),"key":1}})).unwrap()
        };
        let mut queue = RequestQueue::new(
            ids::uuid_v4(),
            1,
            1,
            QueueLimits {
                max_pending_requests: 4,
                max_queue_bytes_per_replica: 1 << 20,
                max_retained_result_bytes_per_worker: 1 << 20,
                result_retention_ms: 1000,
            },
            [member].into(),
        )
        .unwrap();
        let record = queue
            .propose_with_context(body.clone(), Some(context.clone()), 0)
            .unwrap();
        let accepted = queue.acknowledge(record.identity(), member).unwrap();
        (
            Script {
                accepted,
                submissions: Mutex::new(Vec::new()),
                observations: Mutex::new(Vec::new()),
                replies: Mutex::new(VecDeque::new()),
                released: Arc::new(AtomicBool::new(false)),
                active: Arc::new(AtomicUsize::new(0)),
            },
            body,
            context,
        )
    }
    async fn route(
        queue: &Script,
        body: Vec<u8>,
        context: Option<RequestContext>,
        staging: IngressCharge,
    ) -> Result<EncodedResponse> {
        super::route(queue, body, context, staging, std::future::pending::<()>()).await
    }

    #[tokio::test(start_paused = true)]
    async fn q04_disconnect_stops_observing_the_accepted_request() {
        let (script, body, context) = fixture_for(false);
        script
            .replies
            .lock()
            .unwrap()
            .push_back((Duration::from_secs(30), Ok(terminal(&script))));
        let (client, disconnected) = tokio::sync::oneshot::channel::<()>();
        let observation = super::route(
            &script,
            body.clone(),
            Some(context.clone()),
            IngressCharge(script.released.clone()),
            disconnected,
        );
        let mut observation = std::pin::pin!(observation);
        assert!(futures_util::poll!(&mut observation).is_pending());
        assert_eq!(script.active.load(Ordering::SeqCst), 1);
        drop(client);
        let closed = time::now();
        observation.await.unwrap();
        assert_eq!(time::now(), closed);
        assert_once(&script, &body, &context, 1);
    }

    fn terminal(script: &Script) -> Receipt {
        Receipt {
            run_id: script.accepted.run_id,
            request_id: script.accepted.request_id,
            state: RequestState::Succeeded,
            result: Some(
                serde_json::value::to_raw_value(&serde_json::json!({"original":17})).unwrap(),
            ),
            error: None,
        }
    }
    fn assert_once(script: &Script, body: &[u8], context: &RequestContext, observations: usize) {
        assert_eq!(
            *script.submissions.lock().unwrap(),
            vec![(body.to_vec(), Some(context.clone()))]
        );
        assert_eq!(
            script.active.load(Ordering::SeqCst),
            0,
            "observation ownership must settle even at the recovery deadline"
        );
        let calls = script.observations.lock().unwrap();
        assert_eq!(calls.len(), observations);
        for (run, id, grant, _) in calls.iter() {
            assert_eq!(
                (*run, *id),
                (script.accepted.run_id, script.accepted.request_id)
            );
            assert_eq!(grant.as_ref(), Some(context));
        }
    }
    #[tokio::test(start_paused = true)]
    async fn q04_a_queue_that_stays_silent_ends_in_unknown() {
        for code in [
            ErrorCode::StorageUnavailable,
            ErrorCode::Overloaded,
            ErrorCode::OutcomeUnknown,
        ] {
            let (script, body, context) = fixture();
            let began = time::now();
            script
                .replies
                .lock()
                .unwrap()
                .extend((0..64).map(|_| (Duration::ZERO, Err(failure(code)))));
            let response = route(
                &script,
                body.clone(),
                Some(context.clone()),
                IngressCharge(script.released.clone()),
            )
            .await
            .unwrap();
            assert_eq!(response.status, 503);
            let value: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(value["error"]["outcome"], "unknown");
            assert_eq!(value["request_id"], script.accepted.request_id.to_string());
            let calls = script.observations.lock().unwrap().len();
            assert_once(&script, &body, &context, calls);
            let waited = time::now() - began;
            assert!(waited <= SILENCE && waited > SILENCE - Duration::from_secs(1));
        }
    }
    #[tokio::test(start_paused = true)]
    async fn q04_read_recovers_after_four_overloaded_observations() {
        let (script, body, context) = fixture_for(false);
        let original = terminal(&script);
        let began = time::now();
        {
            let mut replies = script.replies.lock().unwrap();
            replies.extend((0..4).map(|_| (Duration::ZERO, Err(failure(ErrorCode::Overloaded)))));
            replies.push_back((Duration::ZERO, Ok(original.clone())));
        }

        let response = route(
            &script,
            body.clone(),
            Some(context.clone()),
            IngressCharge(script.released.clone()),
        )
        .await
        .unwrap();

        assert_eq!(response.status, 200);
        let decoded: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(
            decoded["data"],
            serde_json::from_str::<serde_json::Value>(original.result.unwrap().get()).unwrap()
        );
        assert_once(&script, &body, &context, 5);
        let calls = script.observations.lock().unwrap();
        for (call, elapsed_ms) in calls.iter().zip([0, 50, 150, 350, 750]) {
            assert_eq!(call.3 - began, Duration::from_millis(elapsed_ms));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn q04_observation_deadline_cancels_slow_recovery_without_resubmission() {
        let (script, body, context) = fixture();
        let began = time::now();
        script.replies.lock().unwrap().extend([
            (Duration::ZERO, Err(failure(ErrorCode::StorageUnavailable))),
            (Duration::from_secs(30), Ok(terminal(&script))),
        ]);
        let response = route(
            &script,
            body.clone(),
            Some(context.clone()),
            IngressCharge(script.released.clone()),
        )
        .await
        .unwrap();
        assert_eq!(response.status, 503);
        assert_eq!(time::now() - began, SILENCE);
        assert_once(&script, &body, &context, 2);
    }
    #[tokio::test(start_paused = true)]
    async fn q04_reconciling_receipts_do_not_prove_that_the_work_is_alive() {
        for mutation in [false, true] {
            let (script, body, context) = fixture_for(mutation);
            let mut pending = terminal(&script);
            pending.state = RequestState::Reconciling;
            pending.result = None;
            script.replies.lock().unwrap().extend([
                (Duration::from_secs(10), Ok(pending.clone())),
                (Duration::from_secs(10), Ok(pending)),
                (Duration::from_secs(10), Ok(terminal(&script))),
            ]);
            let began = time::now();
            let response = route(
                &script,
                body.clone(),
                Some(context.clone()),
                IngressCharge(script.released.clone()),
            )
            .await
            .unwrap();
            assert_eq!(time::now() - began, SILENCE);
            assert_eq!(response.status, 503);
            let value: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(
                value["error"]["code"],
                if mutation {
                    "outcome_unknown"
                } else {
                    "storage_unavailable"
                }
            );
            assert_eq!(
                value["error"]["outcome"],
                if mutation { "unknown" } else { "not_applied" }
            );
            assert_once(&script, &body, &context, 3);
        }
    }
    #[tokio::test(start_paused = true)]
    async fn q04_work_that_runs_is_waited_for_as_long_as_it_takes() {
        let (script, body, context) = fixture();
        let mut running = terminal(&script);
        running.state = RequestState::Running;
        running.result = None;
        {
            let mut replies = script.replies.lock().unwrap();
            replies.extend((0..60).map(|_| (Duration::from_secs(20), Ok(running.clone()))));
            replies.push_back((Duration::ZERO, Ok(terminal(&script))));
        }
        let staging = IngressCharge(script.released.clone());
        let response = route(&script, body, Some(context), staging).await.unwrap();
        assert_eq!(response.status, 200);
    }
    #[tokio::test(start_paused = true)]
    async fn q04_read_losing_object_access_returns_storage_error() {
        let (script, body, context) = fixture_for(false);
        script
            .replies
            .lock()
            .unwrap()
            .push_back((Duration::ZERO, Err(failure(ErrorCode::Unauthorized))));
        let response = route(
            &script,
            body.clone(),
            Some(context.clone()),
            IngressCharge(script.released.clone()),
        )
        .await
        .unwrap();
        assert_eq!(response.status, 503);
        let value: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(value["error"]["code"], "storage_unavailable");
        assert_eq!(value["error"]["outcome"], "not_applied");
        assert_once(&script, &body, &context, 1);
    }
    #[tokio::test(start_paused = true)]
    async fn u02_q06_nontransient_malformed_and_foreign_receipts_stop_immediately() {
        for code in [
            ErrorCode::Unauthorized,
            ErrorCode::ValidationError,
            ErrorCode::Conflict,
            ErrorCode::NotFound,
            ErrorCode::LimitExceeded,
            ErrorCode::UnsupportedOperation,
            ErrorCode::InternalError,
        ] {
            let (script, body, context) = fixture();
            script
                .replies
                .lock()
                .unwrap()
                .push_back((Duration::ZERO, Err(failure(code))));
            let response = route(
                &script,
                body.clone(),
                Some(context.clone()),
                IngressCharge(script.released.clone()),
            )
            .await
            .unwrap();
            assert_eq!(response.status, 503);
            assert_once(&script, &body, &context, 1);
        }
        let (script, body, context) = fixture();
        let mut foreign = terminal(&script);
        foreign.run_id = ids::uuid_v4();
        script
            .replies
            .lock()
            .unwrap()
            .push_back((Duration::ZERO, Ok(foreign)));
        assert_eq!(
            route(
                &script,
                body.clone(),
                Some(context.clone()),
                IngressCharge(script.released.clone())
            )
            .await
            .unwrap()
            .status,
            503
        );
        assert_once(&script, &body, &context, 1);
    }
    #[tokio::test(start_paused = true)]
    async fn q04_q06_healthy_pending_resets_streak_without_shortening_queue_wait_or_retrying_terminal_errors()
     {
        let (script, body, context) = fixture();
        let began = time::now();
        let mut pending = terminal(&script);
        pending.state = RequestState::Running;
        pending.result = None;
        script.replies.lock().unwrap().extend([
            (Duration::ZERO, Err(failure(ErrorCode::Overloaded))),
            (Duration::ZERO, Ok(pending.clone())),
            (Duration::from_secs(20), Ok(pending)),
            (Duration::ZERO, Err(failure(ErrorCode::OutcomeUnknown))),
            (Duration::ZERO, Ok(terminal(&script))),
        ]);
        let response = route(
            &script,
            body.clone(),
            Some(context.clone()),
            IngressCharge(script.released.clone()),
        )
        .await
        .unwrap();
        assert_eq!(response.status, 200);
        assert!(time::now() - began > Duration::from_secs(20));
        assert_once(&script, &body, &context, 5);
        let (script, body, context) = fixture();
        let mut failed = terminal(&script);
        failed.state = RequestState::Failed;
        failed.result = None;
        failed.error = Some(failure(ErrorCode::Overloaded));
        script
            .replies
            .lock()
            .unwrap()
            .push_back((Duration::ZERO, Ok(failed)));
        assert_eq!(
            route(
                &script,
                body.clone(),
                Some(context.clone()),
                IngressCharge(script.released.clone())
            )
            .await
            .unwrap()
            .status,
            429
        );
        assert_once(&script, &body, &context, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn q04_t04_transient_receipt_observation_never_resubmits() {
        for mutation in [false, true] {
            let (script, body, context) = fixture_for(mutation);
            let original = terminal(&script);
            script.replies.lock().unwrap().extend([
                (Duration::ZERO, Err(failure(ErrorCode::StorageUnavailable))),
                (Duration::ZERO, Ok(original.clone())),
            ]);
            let response = route(
                &script,
                body.clone(),
                Some(context.clone()),
                IngressCharge(script.released.clone()),
            )
            .await
            .unwrap();
            assert_eq!(
                response.status, 200,
                "a transient receipt error must recover the accepted result"
            );
            let value: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(
                value["data"],
                serde_json::from_str::<serde_json::Value>(original.result.unwrap().get()).unwrap()
            );
            assert_eq!(value["request_id"], original.request_id.to_string());
            assert_eq!(
                *script.submissions.lock().unwrap(),
                vec![(body, Some(context.clone()))]
            );
            let observations = script.observations.lock().unwrap();
            assert_eq!(observations.len(), 2);
            for (run, id, grant, _) in observations.iter() {
                assert_eq!((*run, *id), (original.run_id, original.request_id));
                assert_eq!(grant.as_ref(), Some(&context));
            }
        }
    }
}
