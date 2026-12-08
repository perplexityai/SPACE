use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_substrate::ExecutionActivityKind;

use super::SandboxAction;
use crate::metrics::requested_size::RequestedKind;

#[test]
fn requested_size_kind_classifies_by_action_and_entry_lifecycle() {
    use SandboxAction::*;
    use SandboxLifecycle::{Created, Paused, Stopped, Suspended};

    // Each row lists the dormant states that require activation and the
    // resident states that only resume. Every other lifecycle must be excluded,
    // including already-running, in-flight and terminal sandboxes.
    for (action, activations, resumes, without_lifecycle) in [
        (
            Start,
            &[Created, Stopped, Suspended][..],
            &[][..],
            Some(RequestedKind::Activate),
        ),
        (
            Wake,
            &[Created, Stopped, Suspended][..],
            &[Paused][..],
            None,
        ),
        (
            ImplicitWake(ExecutionActivityKind::Access),
            &[Created, Stopped, Suspended][..],
            &[Paused][..],
            None,
        ),
        (Resume, &[][..], &[Paused][..], None),
        (
            Restore,
            &[Suspended][..],
            &[][..],
            Some(RequestedKind::Activate),
        ),
        (Suspend, &[][..], &[][..], None),
        (Stop, &[][..], &[][..], None),
        (Kill, &[][..], &[][..], None),
        (Pause, &[][..], &[][..], None),
        (Checkpoint, &[][..], &[][..], None),
        (EnableSnapshots, &[][..], &[][..], None),
        (DisableSnapshots, &[][..], &[][..], None),
        (Stats, &[][..], &[][..], None),
        (OpenPort, &[][..], &[][..], None),
        (Rollback, &[][..], &[][..], None),
        (Spaced, &[][..], &[][..], None),
        (Update, &[][..], &[][..], None),
    ] {
        for &lifecycle in SandboxLifecycle::all() {
            let expected = if activations.contains(&lifecycle) {
                Some(RequestedKind::Activate)
            } else if resumes.contains(&lifecycle) {
                Some(RequestedKind::Resume)
            } else {
                None
            };
            assert_eq!(
                action.requested_size_kind(Some(lifecycle)),
                expected,
                "{action:?} from {lifecycle:?}"
            );
        }
        // Start and Restore conservatively classify missing context as an
        // activation; Wake needs a known dormant state and Resume a paused one.
        assert_eq!(
            action.requested_size_kind(None),
            without_lifecycle,
            "{action:?} without lifecycle context"
        );
    }
}

#[test]
fn placement_affecting_actions_match_design() {
    for action in [
        SandboxAction::Start,
        SandboxAction::Wake,
        SandboxAction::Resume,
        SandboxAction::Restore,
    ] {
        assert!(
            action.affects_lifecycle(),
            "expected {action} to be placement-affecting",
        );
    }
}

#[test]
fn cleanup_and_snapshot_actions_are_not_blocked() {
    for action in [
        SandboxAction::Stop,
        SandboxAction::Kill,
        SandboxAction::Pause,
        SandboxAction::Suspend,
        SandboxAction::Checkpoint,
        SandboxAction::EnableSnapshots,
        SandboxAction::DisableSnapshots,
    ] {
        assert!(
            !action.affects_lifecycle(),
            "expected {action} to be allowed through during drain",
        );
    }
}

#[test]
fn lifecycle_action_activation_class_marks_only_resource_adding_actions() {
    use pplx_space_substrate::activation_class::ClusterActivationClass;

    assert_eq!(
        SandboxAction::Start.activation_class(None),
        Some(ClusterActivationClass::Cold),
    );
    assert_eq!(
        SandboxAction::Start.activation_class(Some(SandboxLifecycle::Created)),
        Some(ClusterActivationClass::Cold),
    );
    assert_eq!(
        SandboxAction::Start.activation_class(Some(SandboxLifecycle::Stopped)),
        Some(ClusterActivationClass::Cold),
    );
    // `start` on a suspended sandbox is a restore activation (snapshot load).
    assert_eq!(
        SandboxAction::Start.activation_class(Some(SandboxLifecycle::Suspended)),
        Some(ClusterActivationClass::Restore),
    );
    // A start that joins an in-flight restore adds no new slot.
    assert_eq!(
        SandboxAction::Start.activation_class(Some(SandboxLifecycle::Restoring)),
        None,
    );
    // Retry/no-op start against a running or terminal sandbox must not charge.
    assert_eq!(
        SandboxAction::Start.activation_class(Some(SandboxLifecycle::Started)),
        None,
    );
    assert_eq!(
        SandboxAction::Start.activation_class(Some(SandboxLifecycle::Failed)),
        None,
    );
    assert_eq!(
        SandboxAction::Restore.activation_class(None),
        Some(ClusterActivationClass::Restore),
    );
    assert_eq!(
        SandboxAction::Restore.activation_class(Some(SandboxLifecycle::Suspended)),
        Some(ClusterActivationClass::Restore),
    );
    // Redundant resume/restore against an already-active sandbox must not
    // charge a shared activation token.
    assert_eq!(
        SandboxAction::Restore.activation_class(Some(SandboxLifecycle::Started)),
        None,
    );
    assert_eq!(
        SandboxAction::Restore.activation_class(Some(SandboxLifecycle::Restoring)),
        None,
    );
    assert_eq!(
        SandboxAction::Wake.activation_class(Some(SandboxLifecycle::Created)),
        Some(ClusterActivationClass::Cold),
    );
    assert_eq!(
        SandboxAction::Wake.activation_class(Some(SandboxLifecycle::Stopped)),
        Some(ClusterActivationClass::Cold),
    );
    assert_eq!(
        SandboxAction::Wake.activation_class(Some(SandboxLifecycle::Suspended)),
        Some(ClusterActivationClass::Restore),
    );
    assert_eq!(
        SandboxAction::Wake.activation_class(Some(SandboxLifecycle::Started)),
        None,
    );
    assert_eq!(
        SandboxAction::Wake.activation_class(Some(SandboxLifecycle::Paused)),
        None,
    );
    assert!(SandboxAction::Wake.activation_class(None).is_none());
    assert_eq!(
        SandboxAction::Resume.activation_class(Some(SandboxLifecycle::Paused)),
        None,
    );

    // The implicit access / control-wake charge (`implicit_activation_class`)
    // is a one-line delegation to `Wake.activation_class`, so cover every
    // remaining lifecycle here: only the dormant slot-reoccupying states
    // charge; `paused` (resident, cheap resume) and every live / in-flight /
    // terminal state is a no-op reconnect.
    for lifecycle in [
        SandboxLifecycle::Creating,
        SandboxLifecycle::Starting,
        SandboxLifecycle::Restoring,
        SandboxLifecycle::Pausing,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Resuming,
        SandboxLifecycle::Suspending,
        SandboxLifecycle::Stopping,
        SandboxLifecycle::Deleting,
        SandboxLifecycle::Checkpointing,
        SandboxLifecycle::Failed,
    ] {
        assert_eq!(
            SandboxAction::Wake.activation_class(Some(lifecycle)),
            None,
            "expected implicit wake from {lifecycle} to be a no-op activation class",
        );
    }
}

#[test]
fn from_str_round_trips_for_known_actions() {
    for action in [
        SandboxAction::Start,
        SandboxAction::Wake,
        SandboxAction::Resume,
        SandboxAction::Restore,
        SandboxAction::Suspend,
        SandboxAction::Stop,
        SandboxAction::Kill,
        SandboxAction::Pause,
        SandboxAction::Checkpoint,
        SandboxAction::EnableSnapshots,
        SandboxAction::DisableSnapshots,
    ] {
        let parsed: SandboxAction = action.as_str().parse().expect("known action parses");
        assert_eq!(parsed, action, "round-trip mismatch for {action}");
    }
}

#[test]
fn from_str_rejects_unknown_action() {
    let err = "frobnicate".parse::<SandboxAction>().unwrap_err();
    assert!(err.to_string().contains("frobnicate"));
}
