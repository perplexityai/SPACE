use std::cell::Cell;

use super::*;
use crate::WorkerFailure;

fn handoff_refusal() -> WorkerFailure {
    WorkerFailure::from_status(
        &pplx_space_sbx_mgr_protocol::restart_retry_on_successor_status(
            "sandbox-manager state changes are draining; retry on successor (SpacedWrite)",
        ),
    )
}

#[tokio::test(start_paused = true)]
async fn a_write_the_handoff_refused_is_resent_until_the_successor_serves_it() {
    let sends = Cell::new(0);

    let written = resend_while_sandbox_manager_hands_over(|| {
        sends.set(sends.get() + 1);
        let attempt = sends.get();
        async move {
            if attempt < 4 {
                Err(handoff_refusal())
            } else {
                Ok(attempt)
            }
        }
    })
    .await
    .expect("the successor serves the resent write");

    assert_eq!(written, 4);
}

#[tokio::test(start_paused = true)]
async fn any_other_failure_is_answered_without_a_resend() {
    let sends = Cell::new(0);

    let error = resend_while_sandbox_manager_hands_over(|| {
        sends.set(sends.get() + 1);
        // An unmarked UNAVAILABLE may have run: only the marker proves the
        // write was refused before dispatch.
        async {
            Err::<(), _>(WorkerFailure::from_status(&tonic::Status::unavailable(
                "gone",
            )))
        }
    })
    .await
    .expect_err("an unmarked failure is the answer");

    assert_eq!(sends.get(), 1);
    assert!(!error.is_refused_for_successor());
}

#[tokio::test(start_paused = true)]
async fn a_handoff_that_outlasts_the_drain_budget_answers_with_its_refusal() {
    let started_at = tokio::time::Instant::now();

    let error =
        resend_while_sandbox_manager_hands_over(|| async { Err::<(), _>(handoff_refusal()) })
            .await
            .expect_err("a handoff that never ends is answered");

    assert!(error.is_refused_for_successor());
    assert!(started_at.elapsed() < RESTART_HANDOFF_RESEND_POLICY.max_elapsed);
}

#[test]
fn a_handoff_refusal_a_client_still_sees_carries_a_retry_hint() {
    assert_eq!(
        handoff_refusal().retry_after(),
        Some(Duration::from_secs(1))
    );
}
