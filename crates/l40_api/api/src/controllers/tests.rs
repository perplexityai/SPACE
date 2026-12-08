use std::time::Duration;

use axum::{
    http::{StatusCode, header},
    response::IntoResponse,
};

use super::*;

#[test]
fn retry_after_renders_header_in_seconds() {
    let err = ControllerError::service_unavailable("still converging")
        .with_retry_after(Duration::from_secs(7));
    assert_eq!(err.retry_after(), Some(Duration::from_secs(7)));
    assert_eq!(err.retry_after_header(), Some(Duration::from_secs(7)));

    let response = err.into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(header::RETRY_AFTER)
            .expect("Retry-After header present"),
        "7"
    );
}

#[test]
fn no_retry_after_header_without_hint() {
    let response = ControllerError::service_unavailable("nope").into_response();
    assert!(response.headers().get(header::RETRY_AFTER).is_none());
}

#[test]
fn retry_after_header_does_not_set_converging_marker() {
    let err = ControllerError::rate_limited("slow down")
        .with_retry_after_header(Duration::from_millis(250));
    assert_eq!(err.retry_after(), None);
    assert_eq!(err.retry_after_header(), Some(Duration::from_millis(250)));

    let response = err.into_response();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response
            .headers()
            .get(header::RETRY_AFTER)
            .expect("Retry-After header present"),
        "1"
    );
}

#[test]
fn retry_after_header_value_rounds_a_partial_second_up_and_clamps_to_one() {
    fn rendered(hint: Duration) -> String {
        retry_after_header_value(hint)
            .expect("a bounded hint renders as a header value")
            .to_str()
            .expect("header value is ASCII")
            .to_string()
    }

    // Delay-seconds form is an integer, and the rounding direction is a
    // contract callers build on: `cluster_admission` samples its jitter in
    // whole seconds precisely so a hint reaches the client as the second it
    // picked. Rounding down instead — or truncating — would silently advertise
    // a retry before the wait it was derived from had elapsed.
    assert_eq!(rendered(Duration::from_secs(3)), "3");
    assert_eq!(rendered(Duration::from_millis(3_001)), "4");
    assert_eq!(rendered(Duration::from_nanos(3_000_000_001)), "4");
    // Nothing below one second is representable. Two distinct mechanisms reach
    // that result and both are covered: a sub-second remainder rounds *up* into
    // 1, while an exactly-zero hint has no remainder to round and is carried by
    // the `.max(1)` clamp instead.
    assert_eq!(rendered(Duration::from_millis(1)), "1");
    assert_eq!(rendered(Duration::ZERO), "1");
}

#[test]
fn without_retry_after_drops_the_marker_and_header() {
    let err = ControllerError::service_unavailable("rolled back")
        .with_retry_after(Duration::from_secs(5))
        .with_retry_after_header(Duration::from_secs(3))
        .without_retry_after();
    assert_eq!(err.retry_after(), None);
    assert_eq!(err.retry_after_header(), None);
    let response = err.into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.headers().get(header::RETRY_AFTER).is_none());
}

/// A create whose irreversible work already landed must not tell the caller to
/// retry — and the *whole* disposition has to go, not just the hints.
///
/// `without_retry_after` was not enough and that is the trap this pins:
/// it clears `retry_after`/`retry_after_header` but leaves
/// `ControllerErrorKind::LockContention` set, and every surface translator
/// rebuilds a retryable 503 from the kind alone
/// (`public::sandboxes::controller_error`, `e2b::translate::controller_error`).
/// So an error that had been "downgraded" still arrived at the client as
/// `retry this` — which, on a create path that mints a fresh `SandboxId` with
/// no idempotency key, provisions a second sandbox.
#[test]
fn demoting_after_a_side_effect_strips_the_whole_retryable_disposition() {
    let demoted = ControllerError::lock_contention().demoted_after_side_effect();

    assert_eq!(
        demoted.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "a 503 still reads as retryable to a client, marking or not"
    );
    assert!(
        !demoted.is_lock_contention(),
        "the kind is what the surface translators rebuild a retryable 503 from"
    );
    assert_eq!(demoted.retry_after(), None);
    assert_eq!(demoted.retry_after_header(), None);
    assert_eq!(demoted.retry_after_cause(), None);

    // Contrast with `without_retry_after`, which is the insufficient form: it
    // drops the hints and keeps the identity that regenerates them.
    let half_done = ControllerError::lock_contention().without_retry_after();
    assert!(
        half_done.is_lock_contention(),
        "if this ever stops holding, the two methods have converged and the \
         comment above is stale"
    );

    // An error that was never contention keeps its *status* — the demotion must
    // not quietly rewrite an unrelated 503 into a 500 — but it does lose its
    // pacing hints, because those three fields are cleared unconditionally.
    // The fixture carries a hint and a cause so that second half is observable:
    // with an un-hinted fixture the clearing cannot be seen at all, and this
    // block would pass on a demotion that stripped nothing.
    let fleet = ControllerError::service_unavailable("no capacity")
        .with_retry_after(Duration::from_secs(30))
        .with_retry_after_cause(ControllerRetryAfterCause::RestoreInFlight);
    assert!(
        fleet.retry_after().is_some() && fleet.retry_after_cause().is_some(),
        "fixture must actually carry the hints this asserts the loss of"
    );

    let demoted_fleet = fleet.demoted_after_side_effect();
    assert_eq!(
        demoted_fleet.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "only a contention error's status is rewritten; an out-of-capacity 503 stays a 503"
    );
    assert!(!demoted_fleet.is_lock_contention());
    assert_eq!(
        demoted_fleet.retry_after(),
        None,
        "the converging marker goes even on a non-contention error: after a side \
         effect landed, nothing may tell the caller to retry this resource"
    );
    assert_eq!(demoted_fleet.retry_after_cause(), None);
    assert_eq!(demoted_fleet.retry_after_header(), None);
}

/// A node's refusal of a VM activation because a drain sealed it reaches the
/// caller as the drain gate's retryable 503, with a `Retry-After`, whichever
/// way the call met it: a node RPC's status, or the substrate's error, an
/// orphaned seal's included. Only the substrate's answer for a recorded
/// drain waits for the drain; the node RPC's status, which no read of the
/// node's drain qualifies, waits until the node is unsealed, and says so.
#[test]
fn a_sealed_nodes_refusal_is_the_drains_retryable_503() {
    use super::ControllerRetryAfterCause::{NodeDrain, NodeDrainUntilUndrained};
    use axum::response::IntoResponse as _;
    let status = tonic::Status::failed_precondition(format!(
        "{} (generation 7); refusing the resume activation of sandbox s",
        pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER
    ));
    let sealed = |orphaned| {
        ControllerError::from(super::substrate::SubstrateError::NodeSealed {
            message: "sealed".to_owned(),
            orphaned,
        })
    };
    let from_status = ControllerError::from(status);
    assert!(
        from_status
            .to_string()
            .contains("refuses this until it is unsealed"),
        "{from_status}"
    );
    for (error, cause) in [
        (from_status, NodeDrainUntilUndrained),
        (sealed(false), NodeDrain),
        (sealed(true), NodeDrainUntilUndrained),
    ] {
        assert_eq!(error.retry_after_cause(), Some(cause), "{error}");
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
            Some("10")
        );
    }
    // Another FailedPrecondition keeps its own answer.
    let other = ControllerError::from(tonic::Status::failed_precondition("something else"));
    assert_ne!(
        other.into_response().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}
