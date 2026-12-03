use super::NodeDrain;
use crate::action::SandboxAction;
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase};

fn state(phase: NodeDrainPhase, mode: NodeDrainMode) -> NodeDrain {
    NodeDrain::V1 { phase, mode }
}

#[test]
fn drain_state_blocks_every_phase_under_a_forced_drain() {
    for phase in [
        NodeDrainPhase::Draining,
        NodeDrainPhase::Drained,
        NodeDrainPhase::Terminating,
    ] {
        assert!(
            state(phase, NodeDrainMode::Forced).blocks_placement(),
            "phase '{phase}' should block placement under a forced drain",
        );
    }
}

#[test]
fn gentle_draining_does_not_block_but_gentle_drained_and_terminating_do() {
    // The whole point of gentle mode: while the node is still `draining`,
    // residents keep serving traffic, so the gate stays open. Once the node
    // reaches `drained` it is waiting to be destroyed and placing a sandbox
    // back on it is wrong in either mode.
    assert!(
        !state(NodeDrainPhase::Draining, NodeDrainMode::Gentle).blocks_placement(),
        "a gentle drain must not 409 user calls while the node is draining",
    );
    for phase in [NodeDrainPhase::Drained, NodeDrainPhase::Terminating] {
        assert!(
            state(phase, NodeDrainMode::Gentle).blocks_placement(),
            "phase '{phase}' must block placement even under a gentle drain",
        );
    }
}

#[test]
fn absent_or_unreadable_drain_mode_leaves_the_gate_open_while_draining() {
    // A NULL column (a row nobody has drained, or a writer that set no mode) and
    // a value this build does not recognize both read as gentle,
    // so neither closes the gate on a `draining` node. The direction matters
    // here specifically: a missing mode resolving to forced would 409 every
    // access and placement call for sandboxes on that node — user-visible
    // breakage — on the strength of a value nobody set.
    for raw in [None, Some("gentel"), Some("")] {
        let mode = NodeDrainMode::from_column_str(raw);
        assert_eq!(mode, NodeDrainMode::Gentle, "{raw:?} must read as gentle");
        assert!(
            !state(NodeDrainPhase::Draining, mode).blocks_placement(),
            "{raw:?} must not block placement while the node is draining",
        );
        // The node still stops accepting placement once it is past `draining`,
        // whatever the column says.
        assert!(state(NodeDrainPhase::Drained, mode).blocks_placement());
    }
}

#[test]
fn unknown_drain_phase_strings_are_rejected_rather_than_guessed() {
    // The CHECK constraint on `nodes.drain_phase` allows only these three
    // values, and the column is decoded into `NodeDrainPhase` at the sqlx
    // boundary. A future fourth value therefore fails the decode — the gate
    // surfaces a 500 and the call is refused — rather than being silently
    // classified. That keeps the failure closed, and adding a variant to the
    // enum forces `blocks_placement`'s match to state what it means.
    //
    // Note this is deliberately the *opposite* of how an unrecognized
    // `drain_mode` is treated (see the test above: it reads as gentle). The two
    // columns answer different questions. An unknown phase means the drain
    // state machine itself is in a state this build cannot reason about, so
    // refusing is right. An unknown mode only means "how aggressively" is
    // unclear, and there the safe answer exists — leave the residents alone —
    // so failing the read would deny users their working sandboxes for no gain.
    NodeDrainPhase::parse("future-phase").unwrap_err();
    for phase in ["draining", "drained", "terminating"] {
        NodeDrainPhase::parse(phase).unwrap();
    }
}

/// The gate answers with the candidate that blocks placement, wherever it
/// came from; else one that refuses VM activations, the primary first; else
/// the primary; else the first sibling.
#[test]
fn the_gate_prefers_a_blocking_candidate_then_a_refusing_one() {
    use pplx_space_node_drain::V2DrainPhase;
    let v1 = state(NodeDrainPhase::Draining, NodeDrainMode::Gentle);
    let v2 = NodeDrain::V2 {
        phase: V2DrainPhase::Draining,
    };
    let forced = state(NodeDrainPhase::Draining, NodeDrainMode::Forced);
    for (primary, siblings, expected) in [
        (Some(v1), &[v2, forced][..], Some(forced)),
        (Some(forced), &[v2][..], Some(forced)),
        (Some(v1), &[v1, v2][..], Some(v2)),
        (None, &[v1, v2][..], Some(v2)),
        (Some(v2), &[v2][..], Some(v2)),
        (
            Some(v1),
            &[NodeDrain::Unknown][..],
            Some(NodeDrain::Unknown),
        ),
        (Some(v1), &[v1][..], Some(v1)),
        (None, &[v1][..], Some(v1)),
        (None, &[][..], None),
    ] {
        assert_eq!(
            super::drain_state_precedence(primary, siblings),
            expected,
            "{primary:?} with {siblings:?}"
        );
    }
}

/// The one allow-list of actions a sealed node lets through on a sandbox
/// that isn't running ([`super::activates_no_vm`]), pinned for every
/// `SandboxAction`. The match below is exhaustive, so a new action fails to
/// compile here until it is listed with its answer; the gate refuses it
/// meanwhile, since the allow-list's own match names it nowhere.
#[test]
fn every_action_is_listed_for_a_sealed_node() {
    use pplx_space_substrate::ExecutionActivityKind;
    let expected = |action: SandboxAction| match action {
        SandboxAction::Suspend
        | SandboxAction::Stop
        | SandboxAction::Kill
        | SandboxAction::Pause
        | SandboxAction::Checkpoint
        | SandboxAction::EnableSnapshots
        | SandboxAction::DisableSnapshots
        | SandboxAction::Stats => true,
        SandboxAction::Start
        | SandboxAction::Wake
        | SandboxAction::ImplicitWake(_)
        | SandboxAction::Restore
        | SandboxAction::Resume
        | SandboxAction::OpenPort
        | SandboxAction::Rollback
        | SandboxAction::Spaced
        | SandboxAction::Update => false,
    };
    for action in [
        SandboxAction::Start,
        SandboxAction::Wake,
        SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
        SandboxAction::ImplicitWake(ExecutionActivityKind::Command),
        SandboxAction::Resume,
        SandboxAction::Restore,
        SandboxAction::Suspend,
        SandboxAction::Stop,
        SandboxAction::Kill,
        SandboxAction::Pause,
        SandboxAction::Checkpoint,
        SandboxAction::EnableSnapshots,
        SandboxAction::DisableSnapshots,
        SandboxAction::Stats,
        SandboxAction::OpenPort,
        SandboxAction::Rollback,
        SandboxAction::Spaced,
        SandboxAction::Update,
    ] {
        assert_eq!(super::activates_no_vm(action), expected(action), "{action}");
    }
}

/// A v1 refusal stays a 409; a v2 one, and one this build doesn't know, is a
/// 503 with `Retry-After`, whose text says what the call waits for: a cancel
/// pending, a stopped sandbox a v2 drain doesn't move, or the drain making the
/// sandbox durable. Only the stopped sandbox waits for the undrain, and so
/// does a call that would leave it stopped, a rollback without restart,
/// whatever the drain state, without saying the drain will make it durable.
#[test]
fn a_v2_refusal_is_a_retryable_503() {
    use axum::response::IntoResponse as _;
    use pplx_space_node_drain::V2DrainPhase;
    use pplx_space_substrate::ControllerRetryAfterCause::{
        NodeDrain as ForNow, NodeDrainUntilUndrained,
    };
    let v2 = |phase| NodeDrain::V2 { phase };
    let undrain_text = "it would leave the sandbox stopped, which a v2 drain doesn't move: \
                        retry once the node is undrained, or delete the sandbox";
    for (drain, stopped, leaves_stopped, status, cause, says) in [
        (
            state(NodeDrainPhase::Drained, NodeDrainMode::Gentle),
            false,
            false,
            axum::http::StatusCode::CONFLICT,
            None,
            "the node-drain reconciler is migrating it off",
        ),
        (
            v2(V2DrainPhase::Cancelling),
            true,
            false,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(ForNow),
            "the node is being undrained; retry shortly",
        ),
        (
            v2(V2DrainPhase::Cancelling),
            false,
            true,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(NodeDrainUntilUndrained),
            "the node is being undrained; retry shortly",
        ),
        (
            v2(V2DrainPhase::Terminating),
            false,
            false,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(ForNow),
            "the drain is making it durable elsewhere",
        ),
        (
            v2(V2DrainPhase::Draining),
            true,
            false,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(NodeDrainUntilUndrained),
            "a v2 drain doesn't move stopped sandboxes: undrain the node or delete the sandbox",
        ),
        (
            v2(V2DrainPhase::Draining),
            false,
            true,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(NodeDrainUntilUndrained),
            undrain_text,
        ),
        (
            v2(V2DrainPhase::Terminating),
            false,
            true,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(NodeDrainUntilUndrained),
            undrain_text,
        ),
        (
            NodeDrain::Unknown,
            false,
            false,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(ForNow),
            "under a node drain; retry shortly",
        ),
        (
            NodeDrain::Unknown,
            false,
            true,
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Some(NodeDrainUntilUndrained),
            "under a node drain; it would leave the sandbox stopped: retry once the node is \
             undrained",
        ),
    ] {
        let case = format!("{drain:?}, stopped: {stopped}, leaves it stopped: {leaves_stopped}");
        let action = if leaves_stopped {
            SandboxAction::Rollback
        } else {
            SandboxAction::Wake
        };
        let refusal = super::drain_refusal(action, drain, stopped, leaves_stopped);
        assert!(refusal.to_string().contains(says), "{case}: {refusal}");
        if leaves_stopped {
            assert!(
                !refusal.to_string().contains("durable"),
                "{case}: {refusal}"
            );
        }
        assert_eq!(refusal.retry_after_cause(), cause, "{case}");
        let response = refusal.into_response();
        assert_eq!(response.status(), status, "{case}");
        assert_eq!(
            response
                .headers()
                .contains_key(axum::http::header::RETRY_AFTER),
            status == axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{case}"
        );
    }
}
