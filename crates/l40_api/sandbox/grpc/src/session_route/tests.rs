use super::*;

#[test]
fn an_at_rest_session_route_round_trips_its_sandbox_and_state() {
    let sandbox_id = SandboxId::new();
    let marked = mark_session_route_at_rest(
        Status::failed_precondition("no node"),
        sandbox_id,
        SandboxLifecycle::Paused,
    );
    assert_eq!(
        session_route_at_rest(&marked),
        Some(SessionRouteAtRest {
            sandbox_id: Some(sandbox_id),
            state: Some(SandboxLifecycle::Paused),
            unrestorable: false,
        })
    );
    let unrestorable =
        mark_session_route_unrestorable(Status::failed_precondition("no source"), sandbox_id);
    assert_eq!(
        session_route_at_rest(&unrestorable),
        Some(SessionRouteAtRest {
            sandbox_id: Some(sandbox_id),
            state: Some(SandboxLifecycle::Restoring),
            unrestorable: true,
        })
    );
    // A reader that knows only the at-rest mark sees none on it, and keeps
    // waiting as it always did rather than offering a wake.
    assert_ne!(
        unrestorable
            .metadata()
            .get(SANDBOX_SERVICE_ROUTE_ERROR_METADATA)
            .and_then(|value| value.to_str().ok()),
        Some(SESSION_ROUTE_AT_REST)
    );
    assert_eq!(
        session_route_at_rest(&Status::failed_precondition("no node")),
        None
    );
    let unavailable = mark_session_route_at_rest(
        Status::unavailable("no node"),
        sandbox_id,
        SandboxLifecycle::Paused,
    );
    assert_eq!(session_route_at_rest(&unavailable), None);
}

#[test]
fn a_not_ready_session_route_round_trips_its_sandbox_and_every_reason() {
    use SessionRouteNotReadyReason::{
        ActivationPending, BackendEndpointMissing, Restoring, Unplaced,
    };
    let sandbox_id = SandboxId::new();
    for reason in [
        Unplaced,
        ActivationPending,
        Restoring,
        BackendEndpointMissing,
    ] {
        let marked = mark_session_route_not_ready(
            Status::failed_precondition("not yet"),
            sandbox_id,
            reason,
        );
        assert_eq!(
            session_route_not_ready(&marked),
            SessionRouteNotReady {
                sandbox_id: Some(sandbox_id),
                reason: Some(reason),
            },
            "{reason}"
        );
        // Not ready is not at rest: the attach keeps waiting.
        assert_eq!(session_route_at_rest(&marked), None, "{reason}");
    }
    assert_eq!(
        session_route_not_ready(&Status::failed_precondition("not yet")),
        SessionRouteNotReady::default()
    );
}
