//! Running one claimed public operation to its recorded outcome.
//!
//! The cluster-controller dispatcher and the native create's inline path
//! both drive a claimed operation through [`drive_deferrable_operation`],
//! under the [`OperationExecutionConfig`] both read from the environment: it
//! renews the claim while the execution runs, then records the result under
//! that claim (complete, fail, or release for a retry) with the same events
//! and metrics either way. Only the `executor` metric tag tells them apart.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use pplx_space_durations::format_simple_duration;
use pplx_space_public_api::{
    OperationId, OperationKind, OperationState, PublicErrorCode, PublicOperationResult,
};
use tokio::time::MissedTickBehavior;

use crate::public_operations::{
    ApiProduct, ClaimedPublicOperation, CompleteClaimedPublicOperation, ExpirePublicOperation,
    FailClaimedPublicOperation, OverdueQueuedPublicOperations, PublicOperationRequeueReason,
    PublicOperationStore, PublicOperationStoreError, ReleaseClaimedPublicOperation, ReleasedClaim,
};
use pplx_space_substrate::retry_deferral::RetryDeferral;

use crate::metrics::operations::ExecutionOutcome;
pub use crate::metrics::operations::OperationExecutor;

/// How long a claim may go unrenewed before the dispatcher reclaims it.
pub const DEFAULT_CLAIM_STALE_AFTER: Duration = Duration::from_secs(60);
pub const DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_RETRY_ATTEMPTS: i32 = 16;
pub const DEFAULT_NATIVE_MAX_AGE: Duration = Duration::from_secs(1_800);
/// The Native kinds that expire instead of starting once older than the
/// Native deadline. One that already started keeps the deadline it had: it gets
/// its attempt and fails if it requeues past the deadline, so a half-applied
/// change is driven to an end rather than abandoned. A delete is bound by the
/// deadline too, but only while it retries: it still runs however late it
/// starts, because expiring it would leave running a sandbox its owner asked
/// to remove.
pub const NATIVE_EXPIRING_KINDS: &[OperationKind] = &[
    OperationKind::CreateSandbox,
    OperationKind::PauseSandbox,
    OperationKind::SuspendSandbox,
    OperationKind::WakeSandbox,
];
/// How long an operation may keep deferring its retry waits, from its first
/// claim. Deferred retries spend no attempts, so this matches the longest a
/// fenced restore can retry in its slot on the attempt budget: 16 attempts of
/// a 130 s wait plus the 5 s requeue hint.
pub const DEFERRED_RETRY_WINDOW: Duration = Duration::from_secs(16 * 135);
/// Largest spacing ceiling between deferred retries.
const DEFERRED_RETRY_MAX_SPACING: Duration = Duration::from_secs(60);

fn native_deadline_message(max_age_seconds: u64) -> String {
    let max_age = format_simple_duration(Duration::from_secs(max_age_seconds));
    format!(
        "Operation did not reach a terminal result within {max_age}; \
         inspect the target state before retrying."
    )
}

/// The terminal record of a Native operation that passed its deadline
/// before it ran, with the reason a deadline failure carries.
fn native_expiry(
    operation_id: OperationId,
    kind: OperationKind,
    attempts: i32,
    max_age: Duration,
) -> ExpirePublicOperation {
    let max_age_seconds = max_age.as_secs();
    ExpirePublicOperation {
        operation_id,
        progress_message: native_deadline_message(max_age_seconds),
        terminal_error_code: PublicErrorCode::OperationFailed,
        terminal_error_json: serde_json::json!({
            "operation_id": operation_id.to_string(),
            "kind": kind.as_str(),
            "reason": "operation_deadline_exceeded",
            "max_age_seconds": max_age_seconds,
            "attempts": attempts,
        }),
    }
}

fn expires_unrun(api_product: ApiProduct, kind: OperationKind) -> bool {
    api_product == ApiProduct::Native && NATIVE_EXPIRING_KINDS.contains(&kind)
}

/// The root span of one claimed attempt of an operation, linked to the
/// request that created it.
///
/// Each attempt is a trace of its own rather than a child of the request.
/// Operations that share a caller's trace, such as parallel deletes or forks
/// one agent request fans out, run concurrently in this process; under the
/// native Datadog tracer a second span parented on a remote context of a trace
/// the process already has open splits that trace. And an operation retried
/// for as long as its admission keeps it waiting would grow one request's
/// trace without bound. The link names the request instead, and the span is
/// sampled as the request was. It is a consumer span, as for any queued
/// message.
///
/// A link is not searchable, so the span records the request's trace id as
/// `origin_trace_id`, with the operation's `operation_id` and `sandbox_id`:
/// a request's operations are found by any of them. An operation saved
/// without context links to nothing.
pub fn execution_span(operation: &ClaimedPublicOperation) -> tracing::Span {
    let operation_name = format!("operation.{}", operation.kind.as_str());
    let span = tracing::info_span!(
        parent: None,
        "public_operation.execute",
        otel.kind = "consumer",
        otel.name = %operation_name,
        "operation.name" = "public_operation.execute",
        "resource.name" = operation.kind.as_str(),
        operation_id = %operation.id,
        operation_kind = operation.kind.as_str(),
        api_product = operation.api_product.as_str(),
        attempt = operation.attempts,
        claim_generation = operation.claim_generation,
        sandbox_id = operation.sandbox_id(),
        origin_trace_id = tracing::field::Empty,
        origin_sampled = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
    );
    if let Some(traceparent) = operation.traceparent.as_deref() {
        pplx_space_observability::trace_propagation::link_root_to_origins(&span, [traceparent]);
    }
    span
}

/// Test-hook override of [`DEFAULT_CLAIM_STALE_AFTER`], in whole seconds.
/// A claimer judges staleness by its own value, so set it on `space-api` and
/// `space-cluster-controller` alike, or the dispatcher can steal an inline
/// execution that is still renewing.
pub const CLAIM_STALE_SECS_ENV: &str = "SPACE_PUBLIC_OPERATION_DISPATCHER_CLAIM_STALE_SECS";
/// Test-hook override of [`DEFAULT_NATIVE_MAX_AGE`], in whole seconds; `0` turns
/// the deadline off.
pub const NATIVE_MAX_AGE_ENV: &str = "SPACE_PUBLIC_OPERATION_DISPATCHER_NATIVE_MAX_AGE_SECS";
/// Kill switch for retry deferral.
pub const RETRY_DEFERRAL_ENABLED_ENV: &str =
    "SPACE_PUBLIC_OPERATION_DISPATCHER_RETRY_DEFERRAL_ENABLED";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationExecutionConfig {
    pub claim_stale_after: Duration,
    pub retry_after: Duration,
    pub max_retry_attempts: i32,
    pub native_max_age: Option<Duration>,
    /// Whether an execution may hand a retry wait back instead of waiting it
    /// out (see [`drive_deferrable_operation`]).
    pub defer_retry_waits: bool,
}

impl Default for OperationExecutionConfig {
    fn default() -> Self {
        Self {
            claim_stale_after: DEFAULT_CLAIM_STALE_AFTER,
            retry_after: DEFAULT_RETRY_AFTER,
            max_retry_attempts: DEFAULT_MAX_RETRY_ATTEMPTS,
            native_max_age: Some(DEFAULT_NATIVE_MAX_AGE),
            defer_retry_waits: true,
        }
    }
}

impl OperationExecutionConfig {
    pub fn from_env() -> Self {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    /// The settings every executor of claimed operations runs under: the
    /// cluster-controller dispatcher and an API process executing inline read
    /// the same variables, so an operation is renewed, retried and bounded by
    /// its deadline the same way whichever of them runs it. The staleness
    /// and deadline overrides are test hooks; the retry-deferral switch is a
    /// deployment setting. A malformed override keeps the default.
    pub fn from_environment(env: &dyn pplx_space_env_vars::Environment) -> Self {
        let default = Self::default();
        let test_secs = |name| {
            pplx_space_test_hooks::test_hook(env, name).and_then(|raw| raw.parse::<u64>().ok())
        };
        Self {
            claim_stale_after: test_secs(CLAIM_STALE_SECS_ENV)
                .filter(|secs| *secs > 0)
                .map_or(default.claim_stale_after, Duration::from_secs),
            retry_after: default.retry_after,
            max_retry_attempts: default.max_retry_attempts,
            native_max_age: match test_secs(NATIVE_MAX_AGE_ENV) {
                Some(0) => None,
                Some(secs) => Some(Duration::from_secs(secs)),
                None => default.native_max_age,
            },
            defer_retry_waits: match env.var(RETRY_DEFERRAL_ENABLED_ENV).as_deref() {
                Ok("1" | "true" | "True" | "TRUE") => true,
                Ok("0" | "false" | "False" | "FALSE") => false,
                _ => default.defer_retry_waits,
            },
        }
    }
}

#[derive(Debug, Clone)]
pub struct PublicOperationExecutionResult {
    pub state: OperationState,
    pub progress_message: String,
    pub result_json: Option<serde_json::Value>,
    /// The error code of a failed result. A requeue may carry one too: the
    /// error it stands for, recorded if the driver fails the operation instead
    /// of requeueing it (its deadline, deferral window, or retry budget). The
    /// carried code replaces the driver's own.
    pub terminal_error_code: Option<PublicErrorCode>,
    /// The error envelope of a failed result. A requeue's carried envelope is
    /// merged under the driver's own evidence: the driver keeps its fields and
    /// adds the carried ones it lacks.
    pub terminal_error_json: Option<serde_json::Value>,
    pub retry_after: Option<Duration>,
    pub requeue_reason: PublicOperationRequeueReason,
}

impl PublicOperationExecutionResult {
    pub fn succeeded(progress_message: impl Into<String>, result: PublicOperationResult) -> Self {
        Self {
            state: OperationState::Succeeded,
            progress_message: progress_message.into(),
            result_json: Some(
                serde_json::to_value(result).expect("public operation result serializes"),
            ),
            terminal_error_code: None,
            terminal_error_json: None,
            retry_after: None,
            requeue_reason: PublicOperationRequeueReason::TransientFailure,
        }
    }

    pub fn failed(
        progress_message: impl Into<String>,
        code: PublicErrorCode,
        error_json: serde_json::Value,
    ) -> Self {
        Self {
            state: OperationState::Failed,
            progress_message: progress_message.into(),
            result_json: None,
            terminal_error_code: Some(code),
            terminal_error_json: Some(error_json),
            retry_after: None,
            requeue_reason: PublicOperationRequeueReason::TransientFailure,
        }
    }

    pub fn retry(progress_message: impl Into<String>, retry_after: Duration) -> Self {
        Self {
            state: OperationState::Queued,
            progress_message: progress_message.into(),
            result_json: None,
            terminal_error_code: None,
            terminal_error_json: None,
            retry_after: Some(retry_after),
            requeue_reason: PublicOperationRequeueReason::TransientFailure,
        }
    }

    pub fn workflow_progress(progress_message: impl Into<String>, retry_after: Duration) -> Self {
        Self {
            requeue_reason: PublicOperationRequeueReason::WorkflowProgress,
            ..Self::retry(progress_message, retry_after)
        }
    }

    /// Mark a `retry` as backpressure so the dispatcher re-queues it without
    /// consuming the transient-error retry budget.
    pub fn with_backpressure(mut self) -> Self {
        self.requeue_reason = PublicOperationRequeueReason::ActivationBackpressure;
        self
    }
}

#[derive(Debug, Clone)]
pub struct OperationExecutionResult {
    pub state: OperationState,
    pub progress_message: String,
    pub result_json: Option<serde_json::Value>,
    pub terminal_error_code: Option<PublicErrorCode>,
    pub terminal_error_json: Option<serde_json::Value>,
    pub retry_after: Option<Duration>,
    pub requeue_reason: PublicOperationRequeueReason,
}

impl From<PublicOperationExecutionResult> for OperationExecutionResult {
    fn from(value: PublicOperationExecutionResult) -> Self {
        Self {
            state: value.state,
            progress_message: value.progress_message,
            result_json: value.result_json,
            terminal_error_code: value.terminal_error_code,
            terminal_error_json: value.terminal_error_json,
            retry_after: value.retry_after,
            requeue_reason: value.requeue_reason,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    pub claimed: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub retried: usize,
    pub stale_claims: usize,
    pub expired: usize,
    pub canceled: usize,
}

impl TickReport {
    pub fn merge(&mut self, other: Self) {
        self.claimed += other.claimed;
        self.succeeded += other.succeeded;
        self.failed += other.failed;
        self.retried += other.retried;
        self.stale_claims += other.stale_claims;
        self.expired += other.expired;
        self.canceled += other.canceled;
    }
}

/// [`drive_claimed_operation`] for an executor's work, which may hand its
/// retry waits back. With `config.defer_retry_waits`, `execution` runs under a
/// [`RetryDeferral`] scope, and a transient retry after one of its steps
/// deferred a wait is released as [`PublicOperationRequeueReason::RetryDeferred`],
/// which spends no attempt, so the wait does not hold the executor's slot.
/// Without it, an execution that asks for a deferred retry itself gets a
/// transient one, which spends an attempt: the switch governs every deferral.
pub async fn drive_deferrable_operation<F>(
    store: PublicOperationStore,
    claim_token: String,
    config: OperationExecutionConfig,
    operation: ClaimedPublicOperation,
    executor: OperationExecutor,
    execution: F,
) -> Result<TickReport, PublicOperationStoreError>
where
    F: Future<Output = OperationExecutionResult>,
{
    let deferral = config.defer_retry_waits.then(RetryDeferral::new);
    let recorded = deferral.clone();
    // Heap-pin `execution` before embedding it into the driver state machines so
    // large operation futures (`ForkSandbox`, `CreateSandbox`, `RestoreSandbox`)
    // never blow Tokio's 2 MiB worker stack in unoptimized builds.
    let execution = Box::pin(pplx_space_substrate::retry_deferral::scope(
        deferral, execution,
    ));
    Box::pin(drive_claimed_operation(
        store,
        claim_token,
        config,
        operation,
        executor,
        async move {
            let mut result = execution.await;
            // A transient retry after a step handed its wait back is the
            // deferral; other requeue reasons keep their own accounting.
            if result.state == OperationState::Queued
                && result.requeue_reason == PublicOperationRequeueReason::TransientFailure
                && recorded.as_ref().is_some_and(RetryDeferral::deferred)
            {
                result.requeue_reason = PublicOperationRequeueReason::RetryDeferred;
            }
            // With the switch off, a deferral the execution asked for itself
            // is a transient retry, which spends an attempt.
            if result.state == OperationState::Queued
                && result.requeue_reason == PublicOperationRequeueReason::RetryDeferred
                && !config.defer_retry_waits
            {
                result.requeue_reason = PublicOperationRequeueReason::TransientFailure;
            }
            result
        },
    ))
    .await
}

/// Run `execution` under the claim `claim_token` holds on `operation`, then
/// record its result. The claim is renewed every third of
/// `claim_stale_after` while the execution runs; a lost renewal returns
/// without recording anything, since another claimant now owns the
/// operation. A caller that stops polling the returned future (a crash, a
/// panic, a cancelled task) leaves the claim to go stale, and the
/// dispatcher reclaims and re-drives the same idempotent operation.
///
/// A Native operation of [`NATIVE_EXPIRING_KINDS`] first claimed when
/// already older than the deadline is recorded `expired` without running, and
/// so is one that passes it while its work waits for a renewal to start.
/// Every other claim records `operations.execution_ms`, from here to the
/// recorded outcome, unless the caller stops polling first.
pub async fn drive_claimed_operation<F>(
    store: PublicOperationStore,
    claim_token: String,
    config: OperationExecutionConfig,
    operation: ClaimedPublicOperation,
    executor: OperationExecutor,
    execution: F,
) -> Result<TickReport, PublicOperationStoreError>
where
    F: Future<Output = OperationExecutionResult>,
{
    let operation_id = operation.id;
    let api_product = operation.api_product;
    let api_product_label = api_product.as_str();
    let kind = operation.kind;
    if let Some(max_age) = config.native_max_age
        && expires_unrun(api_product, kind)
        && let Some(age_secs) = operation.age_at_first_claim_secs
        && Duration::from_secs(age_secs.into()) >= max_age
    {
        let mut report = TickReport::default();
        if !expire_unrun(&store, &claim_token, &operation, max_age, &mut report).await? {
            record_lost_claim(&mut report, api_product_label, kind, executor, operation_id);
        }
        return Ok(report);
    }
    crate::metrics::operations::claimed_by(api_product_label, kind.as_str(), executor);
    let started_at = Instant::now();
    let (report, outcome) = match execute_and_record(
        store,
        claim_token,
        config,
        operation,
        executor,
        execution,
    )
    .await
    {
        Ok((report, outcome)) => (Ok(report), outcome),
        Err(error) => (Err(error), ExecutionOutcome::Error),
    };
    crate::metrics::operations::execution(
        api_product_label,
        kind.as_str(),
        executor,
        outcome,
        started_at,
    );
    report
}

/// When the claim of a running execution is renewed.
trait RenewalClock {
    /// Waits until the next renewal is due. A wait that is dropped loses no
    /// renewal.
    async fn due(&mut self);
}

impl RenewalClock for tokio::time::Interval {
    async fn due(&mut self) {
        self.tick().await;
    }
}

/// `execution`, polled only before `claim_ends`. From then on another claimant
/// may have the operation, and one poll can send a new action beside it.
fn while_claimed<F: Future>(
    mut execution: std::pin::Pin<&mut F>,
    claim_ends: tokio::time::Instant,
) -> impl Future<Output = F::Output> {
    std::future::poll_fn(move |context| {
        if tokio::time::Instant::now() >= claim_ends {
            std::task::Poll::Pending
        } else {
            execution.as_mut().poll(context)
        }
    })
}

/// Run `execution` to its end and renew the claim each time `renewals` has
/// one due. A renewal that fails is asked again until the
/// time of the claim is gone, and then ends the attempt with its error. `None` means that there is no
/// result to record: the store refused a renewal, so another claimant owns the operation, or no renewal
/// proved the claim of work that was too late to start on the claim alone, or
/// `start_by` passed before the first poll of that work.
async fn run_under_renewed_claim<F>(
    store: &PublicOperationStore,
    claim_token: &str,
    operation: &ClaimedPublicOperation,
    claim_stale_after: Duration,
    mut renewals: impl RenewalClock,
    start_by: Option<tokio::time::Instant>,
    execution: F,
) -> Result<Option<F::Output>, PublicOperationStoreError>
where
    F: Future,
{
    // Set by the first poll of the work. Past `start_by` there is none: the
    // check sits on that poll, so no stall or first drive can come after it.
    let polled = AtomicBool::new(false);
    let too_late = || start_by.is_some_and(|by| tokio::time::Instant::now() >= by);
    let mut work = std::pin::pin!(execution);
    let mut execution = std::pin::pin!(std::future::poll_fn(|context| {
        if !polled.load(Ordering::Relaxed) {
            if too_late() {
                return std::task::Poll::Ready(None);
            }
            polled.store(true, Ordering::Relaxed);
        }
        work.as_mut().poll(context).map(Some)
    }));
    // The work stands still from this long after the send of the last renewal
    // that succeeded, a sixth before another claimant may take the operation,
    // until the store answers: a renewal that gets no answer must not leave
    // the work running beside that claimant. It is kept, not dropped, as it
    // may have done things that must not be done twice. Nothing here limits
    // the wait for that answer: one that never comes leaves the work stopped.
    let holds_for = claim_stale_after - claim_stale_after / 6;
    // When the claim or its last successful renewal was sent. Before the first
    // renewal that is the claim. Nobody else can have the operation until
    // `claim_stale_after` from then.
    let mut good_send = operation.claim_sent;
    let mut run_out = std::pin::pin!(tokio::time::sleep_until(good_send + holds_for));
    // Set while the latest answer is too old to say that the claim is still
    // held: the next renewal is sent at once and the work stays stopped. Work
    // whose first renewal is overdue before it starts waits for such an answer
    // too: started on the old claim, it could be dropped half done when the
    // little time left runs out.
    let mut stopped =
        tokio::time::Instant::now() >= good_send + claim_renewal_interval(claim_stale_after);
    loop {
        // A process that stood still past the end of its claim stops at once.
        stopped |= tokio::time::Instant::now() >= good_send + claim_stale_after;
        // Late answers keep the work stopped, and must not keep it from
        // expiring.
        if stopped && !polled.load(Ordering::Relaxed) && too_late() {
            return Ok(None);
        }
        if !stopped {
            // The work is asked first, here and below: what has just finished
            // is recorded, though its time ran out in the same moment, as
            // long as the claim has not ended.
            tokio::select! {
                biased;
                executed = while_claimed(execution.as_mut(), good_send + claim_stale_after) => {
                    return Ok(executed);
                }
                () = &mut run_out => {}
                () = renewals.due() => {}
            }
        }
        let started = Instant::now();
        let never_polled = !polled.load(Ordering::Relaxed);
        // A renewal that fails says nothing about the claim. Before the bound
        // it is asked again, so the work loses nothing to a short trouble. It
        // ends the attempt after the bound: the stopped work may itself hold
        // the connection the next one would wait for.
        // Work that never started loses nothing by waiting as long as the
        // claim can still be nobody else's.
        let bound = if never_polled {
            good_send + claim_stale_after
        } else {
            run_out.deadline()
        };
        let mut renewal = std::pin::pin!(async {
            loop {
                let sent = tokio::time::Instant::now();
                match store.renew_claimed_operation(claim_token, operation).await {
                    Ok(renewed) => break Ok((sent, renewed)),
                    Err(error) => {
                        tracing::warn!(
                            operation_id = %operation.id,
                            claim_generation = operation.claim_generation,
                            phase = "claim_renewal",
                            result = "failed",
                            error = %error,
                            "public operation lease renewal failed"
                        );
                        if tokio::time::Instant::now() >= bound {
                            break Err(error);
                        }
                        tokio::time::sleep(RENEWAL_RETRY).await;
                    }
                }
            }
        });
        // The execution runs on while the store answers the renewal. A
        // renewal waits for the row of the operation, and an execution may
        // hold that row: one that stood still meanwhile would never let go
        // of it, and the two would wait for each other.
        let answered = if stopped {
            None
        } else {
            tokio::select! {
                biased;
                executed = while_claimed(execution.as_mut(), good_send + claim_stale_after) => {
                    return Ok(executed);
                }
                () = &mut run_out => None,
                answered = &mut renewal => Some(answered),
            }
        };
        let answered = match answered {
            Some(answered) => answered,
            None => {
                tracing::warn!(
                    operation_id = %operation.id,
                    claim_generation = operation.claim_generation,
                    phase = "claim_renewal",
                    result = "run_out",
                    "public operation stopped until a renewal of its claim is answered in time"
                );
                let mut pause = LOCKED_ROW_RECHECK;
                loop {
                    // Run out, but the row is held, and the holder may be this
                    // work. A look that fails says nothing: the next follows.
                    let seen = tokio::select! {
                        biased;
                        answered = &mut renewal => break answered,
                        seen = store.claimed_row_is_locked(claim_token, operation) => seen.ok(),
                    };
                    // Another claimant may hold the row and not yet have
                    // committed its claim: this work then runs beside it for
                    // one `LOCKED_ROW_SLICE`.
                    let locked = match seen {
                        Some(Some(locked)) => locked,
                        Some(None) => break Ok((tokio::time::Instant::now(), false)),
                        None => false,
                    };
                    let held_until = good_send + claim_stale_after;
                    let now = tokio::time::Instant::now();
                    // Once another claimant may have the operation, a held row
                    // may be its claim in the making: no more slices.
                    if locked && !never_polled && now < held_until {
                        tokio::select! {
                            biased;
                            answered = &mut renewal => break answered,
                            executed = while_claimed(execution.as_mut(), held_until) => {
                                return Ok(executed);
                            }
                            () = tokio::time::sleep_until(held_until.min(now + LOCKED_ROW_SLICE)) => {}
                        }
                    } else {
                        tokio::select! {
                            biased;
                            answered = &mut renewal => break answered,
                            () = tokio::time::sleep(pause) => {}
                        }
                        // The looks use the pool of the renewal, which must
                        // get its share.
                        pause = (pause * 2).min(LOOK_PAUSE_MAX);
                    }
                }
            }
        };
        let (sent, renewed) = match answered {
            Ok(answered) => answered,
            // What the work has finished is still recorded.
            Err(error) => {
                if never_polled {
                    return Ok(None);
                }
                let claim_ends = good_send + claim_stale_after;
                let mut last = while_claimed(execution.as_mut(), claim_ends);
                return match std::future::poll_fn(|context| {
                    std::task::Poll::Ready(std::pin::Pin::new(&mut last).poll(context))
                })
                .await
                {
                    std::task::Poll::Ready(executed) => Ok(executed),
                    std::task::Poll::Pending => Err(error),
                };
            }
        };
        tracing::info!(
            operation_id = %operation.id,
            claim_generation = operation.claim_generation,
            phase = "claim_renewal",
            result = if renewed { "renewed" } else { "lost" },
            elapsed_ms = started.elapsed().as_millis(),
            "public operation lease renewal completed"
        );
        if !renewed {
            return Ok(None);
        }
        good_send = sent;
        // An answer that took longer than the time it gives says only that the
        // claim was held when the store stamped it.
        // Work not yet started needs a renewal sent within the last interval.
        let fresh_for = if never_polled {
            claim_renewal_interval(claim_stale_after)
        } else {
            holds_for
        };
        stopped = sent + fresh_for <= tokio::time::Instant::now();
        if !stopped {
            run_out.as_mut().reset(sent + holds_for);
        }
    }
}

/// How long stopped work runs on a held row after each look at it.
const LOCKED_ROW_SLICE: Duration = Duration::from_millis(50);

/// How long stopped work waits before a free row is first looked at again.
const LOCKED_ROW_RECHECK: Duration = Duration::from_millis(250);

/// The longest time between two looks at a row of stopped work that is not
/// held.
const LOOK_PAUSE_MAX: Duration = Duration::from_secs(1);

/// How long after a failed renewal the next one is sent.
const RENEWAL_RETRY: Duration = Duration::from_secs(1);

/// The longest time an operation handed back unrun waits for its next claim.
const HAND_BACK_DELAY_MAX: Duration = Duration::from_secs(30);

/// The execution half of [`drive_claimed_operation`]: run `execution` under
/// the renewed claim, then record its result. Every exit returns how the
/// execution ended beside the report of what it recorded.
async fn execute_and_record<F>(
    store: PublicOperationStore,
    claim_token: String,
    config: OperationExecutionConfig,
    operation: ClaimedPublicOperation,
    executor: OperationExecutor,
    execution: F,
) -> Result<(TickReport, ExecutionOutcome), PublicOperationStoreError>
where
    F: Future<Output = OperationExecutionResult>,
{
    let operation_id = operation.id;
    let api_product = operation.api_product;
    let api_product_label = api_product.as_str();
    let kind = operation.kind;
    let attempts = operation.attempts;
    let period = claim_renewal_interval(config.claim_stale_after);
    let mut renewals = tokio::time::interval_at(operation.claim_sent + period, period);
    renewals.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // The Native deadline of a first start, if its kind expires unrun, and the
    // moment it passes.
    let deadline = config
        .native_max_age
        .filter(|_| expires_unrun(api_product, kind))
        .zip(operation.age_at_first_claim_secs)
        .map(|(max_age, age_secs)| {
            let left = max_age.saturating_sub(Duration::from_secs(age_secs.into()));
            (max_age, operation.claim_answered + left)
        });
    let mut ran = false;
    let Some(result) = run_under_renewed_claim(
        &store,
        &claim_token,
        &operation,
        config.claim_stale_after,
        renewals,
        deadline.map(|(_, start_by)| start_by),
        Box::pin(async {
            ran = true;
            execution.await
        }),
    )
    .await?
    else {
        // Another claimant owns the operation, nothing proved the claim of
        // late work, or its deadline passed first: there is no result to
        // record. A first start whose work never ran expires if it is past its
        // deadline, and else is undone, so that it still can.
        let mut report = TickReport::default();
        let overdue = deadline.filter(|(_, start_by)| tokio::time::Instant::now() >= *start_by);
        let outcome = if !ran && let Some((max_age, _)) = overdue {
            if expire_unrun(&store, &claim_token, &operation, max_age, &mut report).await? {
                ExecutionOutcome::Expired
            } else {
                ExecutionOutcome::Lost
            }
        } else if !ran && operation.is_first_start() {
            hand_back_unrun(&store, claim_token, &operation, &mut report).await?
        } else {
            ExecutionOutcome::Lost
        };
        return Ok((report, outcome));
    };
    let mut report = TickReport::default();
    // The outcome this claim recorded, or `None` if the claim was lost first.
    let recorded = match result.state {
        OperationState::Succeeded => {
            let duration_ms = store
                .complete_claimed_operation_with_duration(CompleteClaimedPublicOperation {
                    claim_token,
                    operation_id,
                    progress_message: result.progress_message,
                    result_json: result.result_json.unwrap_or_else(|| serde_json::json!({})),
                })
                .await?;
            if let Some(duration_ms) = duration_ms {
                report.succeeded += 1;
                crate::metrics::operations::completed_by(
                    api_product_label,
                    kind.as_str(),
                    OperationState::Succeeded.as_str(),
                    executor,
                );
                crate::metrics::operations::duration_by(
                    api_product_label,
                    kind.as_str(),
                    OperationState::Succeeded.as_str(),
                    executor,
                    duration_ms,
                );
            }
            duration_ms.map(|_| ExecutionOutcome::Succeeded)
        }
        OperationState::Failed => {
            let terminal_error_code = result
                .terminal_error_code
                .unwrap_or(PublicErrorCode::Internal);
            let terminal_error_label = terminal_error_code.as_str().to_string();
            let span = tracing::Span::current();
            span.record("otel.status_code", "ERROR");
            span.record("otel.status_description", terminal_error_label.as_str());
            let duration_ms = store
                .fail_claimed_operation_with_duration(FailClaimedPublicOperation {
                    claim_token,
                    operation_id,
                    progress_message: result.progress_message,
                    terminal_error_code,
                    terminal_error_json: result
                        .terminal_error_json
                        .unwrap_or_else(|| serde_json::json!({})),
                })
                .await?;
            if let Some(duration_ms) = duration_ms {
                report.failed += 1;
                crate::metrics::operations::failed(
                    api_product_label,
                    kind.as_str(),
                    &terminal_error_label,
                    executor,
                );
                crate::metrics::operations::completed_by(
                    api_product_label,
                    kind.as_str(),
                    OperationState::Failed.as_str(),
                    executor,
                );
                crate::metrics::operations::duration_by(
                    api_product_label,
                    kind.as_str(),
                    OperationState::Failed.as_str(),
                    executor,
                    duration_ms,
                );
            }
            duration_ms.map(|_| ExecutionOutcome::Failed)
        }
        // Executors only produce the known states; an `Other` here would be a
        // programming error, and releasing the claim is the safe reading.
        OperationState::Queued
        | OperationState::Running
        | OperationState::Canceled
        | OperationState::Expired
        | OperationState::Other(_) => {
            let supported_requeue = result.state == OperationState::Queued;
            let requeue_reason = if supported_requeue {
                result.requeue_reason
            } else {
                PublicOperationRequeueReason::TransientFailure
            };
            let retry_reason = if !supported_requeue {
                "unsupported_executor_state"
            } else {
                match requeue_reason {
                    PublicOperationRequeueReason::TransientFailure => "executor_requested_retry",
                    reason => reason.as_str(),
                }
            };
            let last_progress_message = result.progress_message;
            let progress_message = if supported_requeue {
                last_progress_message.clone()
            } else {
                format!("executor returned unsupported state {}", result.state)
            };
            let preserve_retry_budget =
                supported_requeue && requeue_reason.preserves_retry_budget();
            let last_requeue_reason = if supported_requeue {
                requeue_reason.as_str()
            } else {
                "unsupported_executor_state"
            };
            let retry_deferred =
                supported_requeue && requeue_reason == PublicOperationRequeueReason::RetryDeferred;
            // Deferred retries spend no attempts; past the deferral window
            // they fail as an exhausted budget would.
            let deferred_for = if retry_deferred {
                store.time_since_first_claim(operation_id).await?
            } else {
                None
            };
            let deferral_exhausted_after =
                deferred_for.filter(|deferred_for| *deferred_for >= DEFERRED_RETRY_WINDOW);
            let deadline = if is_native_terminalized_kind(api_product, kind) {
                config.native_max_age
            } else {
                None
            };
            let deadline_exceeded = if let Some(deadline) = deadline {
                store
                    .remaining_deadline(operation_id, deadline)
                    .await?
                    .is_some_and(|remaining| remaining.is_zero())
            } else {
                false
            };
            if deadline_exceeded {
                let max_age_seconds = deadline
                    .expect("deadline is configured when it is exceeded")
                    .as_secs();
                let terminal_error_code = result
                    .terminal_error_code
                    .unwrap_or(PublicErrorCode::OperationFailed);
                let terminal_error_json = with_carried_error(
                    serde_json::json!({
                        "operation_id": operation_id.to_string(),
                        "kind": kind.as_str(),
                        "reason": "operation_deadline_exceeded",
                        "max_age_seconds": max_age_seconds,
                        "last_requeue_reason": last_requeue_reason,
                        "last_progress_message": last_progress_message,
                        "attempts": attempts,
                    }),
                    result.terminal_error_json,
                );
                let duration_ms = store
                    .fail_claimed_operation_with_duration(FailClaimedPublicOperation {
                        claim_token,
                        operation_id,
                        progress_message: native_deadline_message(max_age_seconds),
                        terminal_error_code: terminal_error_code.clone(),
                        terminal_error_json,
                    })
                    .await?;
                if let Some(duration_ms) = duration_ms {
                    report.failed += 1;
                    crate::metrics::operations::failed(
                        api_product_label,
                        kind.as_str(),
                        terminal_error_code.as_str(),
                        executor,
                    );
                    crate::metrics::operations::completed_by(
                        api_product_label,
                        kind.as_str(),
                        OperationState::Failed.as_str(),
                        executor,
                    );
                    crate::metrics::operations::duration_by(
                        api_product_label,
                        kind.as_str(),
                        OperationState::Failed.as_str(),
                        executor,
                        duration_ms,
                    );
                    crate::metrics::operations::deadline_exceeded(
                        api_product_label,
                        kind.as_str(),
                        last_requeue_reason,
                    );
                    tracing::warn!(
                        operation_id = %operation_id,
                        api_product = api_product_label,
                        kind = kind.as_str(),
                        last_requeue_reason,
                        max_age_seconds,
                        attempts,
                        "public operation exceeded the Native terminalization deadline"
                    );
                }
                duration_ms.map(|_| ExecutionOutcome::Failed)
            } else if deferral_exhausted_after.is_some()
                || (!preserve_retry_budget
                    && retry_budget_exhausted(attempts, config.max_retry_attempts))
            {
                let terminal_error_code = result
                    .terminal_error_code
                    .unwrap_or(PublicErrorCode::Internal);
                let mut terminal_error_json = with_carried_error(
                    serde_json::json!({
                        "operation_id": operation_id.to_string(),
                        "kind": kind.as_str(),
                        "reason": "retry_attempts_exhausted",
                        "retry_reason": retry_reason,
                        "attempts": attempts,
                        "max_retry_attempts": config.max_retry_attempts.max(1),
                    }),
                    result.terminal_error_json,
                );
                // Deferred retries give their attempts back, so the window,
                // not the attempt count, is what ran out, whichever error
                // the operation fails with.
                if let (Some(elapsed), Some(fields)) = (
                    deferral_exhausted_after,
                    terminal_error_json.as_object_mut(),
                ) {
                    fields.insert(
                        "deferred_retry_window_ms".to_owned(),
                        serde_json::json!(DEFERRED_RETRY_WINDOW.as_millis()),
                    );
                    fields.insert(
                        "elapsed_since_first_claim_ms".to_owned(),
                        serde_json::json!(elapsed.as_millis()),
                    );
                }
                let progress_message = match deferral_exhausted_after {
                    Some(elapsed) => format!(
                        "retry deferral window of {} exhausted {} after the first claim: \
                         {progress_message}",
                        format_simple_duration(DEFERRED_RETRY_WINDOW),
                        format_simple_duration(Duration::from_secs(elapsed.as_secs())),
                    ),
                    None => format!(
                        "retry attempts exhausted after {attempts} attempt(s): \
                         {progress_message}"
                    ),
                };
                let duration_ms = store
                    .fail_claimed_operation_with_duration(FailClaimedPublicOperation {
                        claim_token,
                        operation_id,
                        progress_message,
                        terminal_error_code: terminal_error_code.clone(),
                        terminal_error_json,
                    })
                    .await?;
                if let Some(duration_ms) = duration_ms {
                    if let Some(elapsed) = deferral_exhausted_after {
                        tracing::warn!(
                            operation_id = %operation_id,
                            api_product = api_product_label,
                            kind = kind.as_str(),
                            deferred_retry_window_ms = DEFERRED_RETRY_WINDOW.as_millis(),
                            elapsed_since_first_claim_ms = elapsed.as_millis(),
                            "public operation exhausted its retry deferral window"
                        );
                    }
                    report.failed += 1;
                    crate::metrics::operations::failed(
                        api_product_label,
                        kind.as_str(),
                        terminal_error_code.as_str(),
                        executor,
                    );
                    crate::metrics::operations::completed_by(
                        api_product_label,
                        kind.as_str(),
                        OperationState::Failed.as_str(),
                        executor,
                    );
                    crate::metrics::operations::duration_by(
                        api_product_label,
                        kind.as_str(),
                        OperationState::Failed.as_str(),
                        executor,
                        duration_ms,
                    );
                }
                duration_ms.map(|_| ExecutionOutcome::Failed)
            } else {
                let retry_hint = result
                    .retry_after
                    .filter(|retry_after| !retry_after.is_zero())
                    .unwrap_or(config.retry_after);
                let retry_after = match deferred_for {
                    Some(deferred_for) => {
                        deferred_retry_delay(operation_id, deferred_for, retry_hint)
                    }
                    None => retry_hint,
                };
                let (released, duration_ms) = store
                    .release_claimed_operation_with_duration(ReleaseClaimedPublicOperation {
                        claim_token,
                        operation_id,
                        progress_message,
                        retry_after,
                        // Expected workflow progress and activation admission
                        // waits do not consume the transient-failure budget.
                        count_attempt: !preserve_retry_budget,
                        undo_first_start: false,
                        // A create a later delete supersedes ends rather than
                        // retrying, so the delete need not wait out its
                        // retries and the create never runs after it.
                        cancel_if_superseded: true,
                        carried_error: Some(with_carried_error(
                            serde_json::json!({ "last_progress_message": last_progress_message }),
                            result.terminal_error_json,
                        )),
                    })
                    .await?;
                match released {
                    ReleasedClaim::Requeued => {
                        report.retried += 1;
                        crate::metrics::operations::requeued(
                            api_product_label,
                            kind.as_str(),
                            retry_reason,
                            executor,
                        );
                        Some(ExecutionOutcome::Requeued)
                    }
                    ReleasedClaim::Superseded { delete_id } => {
                        report.canceled += 1;
                        crate::metrics::operations::completed_by(
                            api_product_label,
                            kind.as_str(),
                            OperationState::Canceled.as_str(),
                            executor,
                        );
                        if let Some(duration_ms) = duration_ms {
                            crate::metrics::operations::duration_by(
                                api_product_label,
                                kind.as_str(),
                                OperationState::Canceled.as_str(),
                                executor,
                                duration_ms,
                            );
                        }
                        tracing::info!(
                            operation_id = %operation_id,
                            delete_operation_id = %delete_id,
                            "public create canceled instead of retried: a later delete supersedes it"
                        );
                        Some(ExecutionOutcome::Canceled)
                    }
                    ReleasedClaim::Lost => None,
                }
            }
        }
    };

    let Some(outcome) = recorded else {
        record_lost_claim(&mut report, api_product_label, kind, executor, operation_id);
        return Ok((report, ExecutionOutcome::Lost));
    };
    Ok((report, outcome))
}

/// The error envelope of a requeue the driver fails: its own `evidence`, with
/// any fields of the error the requeue `carried` that the evidence lacks. The
/// carried code replaces the driver's own; see
/// [`PublicOperationExecutionResult`].
pub(crate) fn with_carried_error(
    mut evidence: serde_json::Value,
    carried: Option<serde_json::Value>,
) -> serde_json::Value {
    if let (Some(evidence), Some(serde_json::Value::Object(cause))) =
        (evidence.as_object_mut(), carried)
    {
        for (field, value) in cause {
            evidence.entry(field).or_insert(value);
        }
    }
    evidence
}

/// Record a first claim whose work never ran, past the Native deadline, as
/// `expired`. `false` if another claimant has it by now.
async fn expire_unrun(
    store: &PublicOperationStore,
    claim_token: &str,
    operation: &ClaimedPublicOperation,
    max_age: Duration,
    report: &mut TickReport,
) -> Result<bool, PublicOperationStoreError> {
    let operation_id = operation.id;
    let api_product_label = operation.api_product.as_str();
    let kind = operation.kind;
    // The expiry undoes this claim's attempt, as the operation never ran.
    let attempts = (operation.attempts - 1).max(0);
    let Some(duration_ms) = store
        .expire_claimed_operation_with_duration(
            native_expiry(operation_id, kind, attempts, max_age),
            claim_token,
        )
        .await?
    else {
        return Ok(false);
    };
    report.expired += 1;
    // Not an execution, so counted as the sweep counts an expiry:
    // no claim by this executor, and a completion with no executor.
    crate::metrics::operations::completed(
        api_product_label,
        kind.as_str(),
        OperationState::Expired.as_str(),
    );
    crate::metrics::operations::duration(
        api_product_label,
        kind.as_str(),
        OperationState::Expired.as_str(),
        duration_ms,
    );
    tracing::warn!(
        operation_id = %operation_id,
        api_product = api_product_label,
        kind = kind.as_str(),
        age_secs = operation.age_at_first_claim_secs,
        max_age_seconds = max_age.as_secs(),
        "public operation expired at claim: older than the Native terminalization deadline"
    );
    Ok(true)
}

/// Return a first claim whose work never ran to the queue as never started.
/// Nothing changes if another claimant has it by now.
async fn hand_back_unrun(
    store: &PublicOperationStore,
    claim_token: String,
    operation: &ClaimedPublicOperation,
    report: &mut TickReport,
) -> Result<ExecutionOutcome, PublicOperationStoreError> {
    // Every claim counts in the generation, so the wait grows while the same
    // operation keeps coming back unrun.
    let doublings = operation.claim_generation.clamp(1, 5) - 1;
    let retry_after = (DEFAULT_RETRY_AFTER * (1 << doublings)).min(HAND_BACK_DELAY_MAX);
    let (released, duration_ms) = store
        .release_claimed_operation_with_duration(ReleaseClaimedPublicOperation {
            claim_token,
            operation_id: operation.id,
            progress_message: "waiting to start".to_owned(),
            retry_after,
            count_attempt: false,
            undo_first_start: true,
            cancel_if_superseded: true,
            carried_error: None,
        })
        .await?;
    let api_product = operation.api_product.as_str();
    let kind = operation.kind.as_str();
    let outcome = match released {
        ReleasedClaim::Requeued => {
            crate::metrics::operations::handed_back(api_product, kind);
            ExecutionOutcome::Requeued
        }
        ReleasedClaim::Superseded { .. } => ExecutionOutcome::Canceled,
        ReleasedClaim::Lost => ExecutionOutcome::Lost,
    };
    if outcome == ExecutionOutcome::Canceled {
        let state = OperationState::Canceled.as_str();
        report.canceled += 1;
        crate::metrics::operations::completed(api_product, kind, state);
        if let Some(duration_ms) = duration_ms {
            crate::metrics::operations::duration(api_product, kind, state, duration_ms);
        }
    }
    Ok(outcome)
}

fn record_lost_claim(
    report: &mut TickReport,
    api_product_label: &str,
    kind: OperationKind,
    executor: OperationExecutor,
    operation_id: OperationId,
) {
    report.stale_claims += 1;
    crate::metrics::operations::stale_claim(api_product_label, kind.as_str(), executor);
    tracing::warn!(
        operation_id = %operation_id,
        "public operation claim was lost before completion update"
    );
}

/// Expire up to `limit` queued Native operations of
/// [`NATIVE_EXPIRING_KINDS`] that passed the deadline without ever
/// starting: held back behind earlier work on their sandbox, or waiting for
/// a free slot. One first claimed past the deadline expires in
/// [`drive_claimed_operation`] instead. Returns how many expired.
pub async fn expire_overdue_queued_operations(
    store: &PublicOperationStore,
    config: OperationExecutionConfig,
    limit: u32,
) -> Result<usize, PublicOperationStoreError> {
    let Some(max_age) = config.native_max_age else {
        return Ok(0);
    };
    let expired = store
        .expire_overdue_queued_operations(
            OverdueQueuedPublicOperations {
                api_product: ApiProduct::Native,
                kinds: NATIVE_EXPIRING_KINDS,
                max_age,
                limit,
            },
            |operation| native_expiry(operation.id, operation.kind, operation.attempts, max_age),
        )
        .await?;
    for operation in &expired {
        crate::metrics::operations::completed(
            ApiProduct::Native.as_str(),
            operation.kind.as_str(),
            OperationState::Expired.as_str(),
        );
        crate::metrics::operations::duration(
            ApiProduct::Native.as_str(),
            operation.kind.as_str(),
            OperationState::Expired.as_str(),
            operation.duration_ms,
        );
        tracing::warn!(
            operation_id = %operation.id,
            kind = operation.kind.as_str(),
            max_age_seconds = max_age.as_secs(),
            last_progress_message = operation.progress_message,
            "queued public operation expired: older than the Native terminalization deadline"
        );
    }
    Ok(expired.len())
}

/// How often a running execution renews its claim: a third of
/// `claim_stale_after`, so two renewals can be lost before it goes stale.
pub fn claim_renewal_interval(claim_stale_after: Duration) -> Duration {
    (claim_stale_after / 3).max(Duration::from_millis(10))
}

/// The delay before re-driving an operation that deferred its retry wait:
/// the executor's `hint` plus an equal-jittered eighth of `deferred_for`, the
/// wall-clock time since its first claim. The jittered term is capped at a
/// minute, so the longest delay is `hint` plus 60 s. An operation first
/// claimed moments ago is retried within seconds; one first claimed eight
/// minutes or more ago, however long it has been deferring, is retried about
/// once a minute. A native delete waiting on a snapshot upload spaces its
/// workflow progress the same way.
pub fn deferred_retry_delay(
    operation_id: OperationId,
    deferred_for: Duration,
    hint: Duration,
) -> Duration {
    let half = (deferred_for / 8).min(DEFERRED_RETRY_MAX_SPACING) / 2;
    hint + half + half.mul_f64(retry_jitter_fraction(operation_id, deferred_for.as_secs()))
}

fn retry_jitter_fraction(operation_id: OperationId, seed: u64) -> f64 {
    use std::hash::{DefaultHasher, Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    operation_id.to_string().hash(&mut hasher);
    seed.hash(&mut hasher);
    // The top 53 bits fill an f64 mantissa exactly: a fraction in [0, 1).
    (hasher.finish() >> 11) as f64 / (1_u64 << 53) as f64
}

fn retry_budget_exhausted(attempts: i32, max_retry_attempts: i32) -> bool {
    attempts >= max_retry_attempts.max(1)
}

/// The Native kinds bound by the Native deadline while they retry: the kinds
/// that expire unrun, and a delete.
fn is_native_terminalized_kind(api_product: ApiProduct, kind: OperationKind) -> bool {
    expires_unrun(api_product, kind)
        || (api_product == ApiProduct::Native && kind == OperationKind::DeleteSandbox)
}

#[cfg(test)]
mod claim_time_tests;
#[cfg(test)]
mod tests;
