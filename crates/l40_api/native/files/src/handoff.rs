//! Resending a held write across sandbox-manager's restart handoff.

use std::{future::Future, time::Duration};

use pplx_space_common_grpc::GrpcRetryPolicy;

use crate::FileCallFailure;

/// How long a held write is resent while sandbox-manager's restart handoff
/// refuses it: the predecessor drains its state writers for up to
/// [`DEFAULT_DRAIN_TIMEOUT`] before its successor serves, the budget node-api
/// waits out for the calls it can replay itself.
///
/// [`DEFAULT_DRAIN_TIMEOUT`]: pplx_space_service_lifecycle::DEFAULT_DRAIN_TIMEOUT
pub const RESTART_HANDOFF_RESEND_POLICY: GrpcRetryPolicy = GrpcRetryPolicy {
    max_retries: 64,
    initial_delay: Duration::from_millis(100),
    backoff_multiplier: 2.0,
    max_delay: Duration::from_secs(1),
    max_elapsed: pplx_space_service_lifecycle::DEFAULT_DRAIN_TIMEOUT
        .saturating_add(Duration::from_secs(5)),
    jitter_factor: 0.2,
    max_server_retry_after: Duration::from_secs(2),
};

/// Sends a write whose whole body this server holds, and sends it again while
/// the answer is sandbox-manager's restart-handoff refusal. node-api cannot
/// replay a streamed write itself, so it hands the refusal to its caller; the
/// refusal is made before dispatch, so the sandbox never saw the write and a
/// resend under the same key reaches the successor once it serves. Every
/// other outcome is returned as is. A caller that gives up drops the wait
/// with its request.
pub async fn resend_while_sandbox_manager_hands_over<T, E, Send, Fut>(
    mut send: Send,
) -> Result<T, E>
where
    E: FileCallFailure,
    Send: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let started_at = tokio::time::Instant::now();
    let mut resends = 0;
    loop {
        let refusal = match send().await {
            Err(error) if error.is_refused_for_successor() => error,
            outcome => return outcome,
        };
        let Some(delay) = RESTART_HANDOFF_RESEND_POLICY.backoff_delay(resends) else {
            return Err(refusal);
        };
        if started_at.elapsed() + delay >= RESTART_HANDOFF_RESEND_POLICY.max_elapsed {
            return Err(refusal);
        }
        tracing::debug!(
            resends,
            retry_in = ?delay,
            "sandbox-manager's handoff refused a held write; resending it to the successor"
        );
        tokio::time::sleep(delay).await;
        resends += 1;
    }
}

#[cfg(test)]
mod tests;
