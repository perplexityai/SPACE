use pplx_space_sbx_mgr_client::proto::{
    ArtifactKind as ProtoArtifactKind, ArtifactOrigin as ProtoArtifactOrigin,
    PrepareTeardownSuspendResponse, PublishedArtifact, TeardownSuspendOutcome,
};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};

use super::{
    NodeHeldTeardownSuspend, classify_teardown_suspend_response, classify_teardown_suspend_status,
};

#[test]
fn classify_teardown_suspend_response_maps_all_outcomes() {
    let artifact_id = LocalArtifactId::new();
    let durable = classify_teardown_suspend_response(
        PrepareTeardownSuspendResponse {
            outcome: TeardownSuspendOutcome::Durable as i32,
            reason: None,
            published_artifact: Some(PublishedArtifact {
                local_artifact_id: artifact_id.to_string(),
                artifact_kind: ProtoArtifactKind::Full as i32,
                origin: ProtoArtifactOrigin::Suspend as i32,
                snapshot_name: None,
            }),
        },
        "127.0.0.1:50051",
    );
    assert_eq!(
        durable,
        NodeHeldTeardownSuspend::Durable(super::PublishedLocalArtifact {
            id: artifact_id,
            kind: ArtifactKind::Full,
        })
    );

    // Reasonless Pending means sbx-mgr spawned or resumed the driver.
    assert_eq!(
        classify_teardown_suspend_response(
            PrepareTeardownSuspendResponse {
                outcome: TeardownSuspendOutcome::Pending as i32,
                reason: None,
                published_artifact: None,
            },
            "127.0.0.1:50051",
        ),
        NodeHeldTeardownSuspend::InProgress
    );

    // Reasoned Pending, Superseded, Deleted, and malformed Durable all map to
    // Unrecoverable so the caller quarantines rather than spinning forever.
    for response in [
        PrepareTeardownSuspendResponse {
            outcome: TeardownSuspendOutcome::Pending as i32,
            reason: Some("sandbox record is not present on this node".to_string()),
            published_artifact: None,
        },
        PrepareTeardownSuspendResponse {
            outcome: TeardownSuspendOutcome::Superseded as i32,
            reason: Some("a newer local execution owns generation suspend".to_string()),
            published_artifact: None,
        },
        PrepareTeardownSuspendResponse {
            outcome: TeardownSuspendOutcome::Deleted as i32,
            reason: Some("a generation-fenced local delete covers this execution".to_string()),
            published_artifact: None,
        },
        PrepareTeardownSuspendResponse {
            outcome: TeardownSuspendOutcome::Durable as i32,
            reason: None,
            published_artifact: None,
        },
    ] {
        assert!(
            matches!(
                classify_teardown_suspend_response(response, "127.0.0.1:50051"),
                NodeHeldTeardownSuspend::Unrecoverable(_)
            ),
            "expected Unrecoverable outcome"
        );
    }
}

#[test]
fn classify_teardown_suspend_status_treats_transport_timeouts_as_unreachable() {
    for status in [
        tonic::Status::unavailable("connection refused"),
        tonic::Status::deadline_exceeded("deadline exceeded"),
        tonic::Status::cancelled("Timeout expired"),
    ] {
        assert!(
            matches!(
                classify_teardown_suspend_status(&status, "127.0.0.1:50051"),
                NodeHeldTeardownSuspend::WorkerUnreachable(_)
            ),
            "expected WorkerUnreachable for {status:?}"
        );
    }

    for status in [
        tonic::Status::not_found("missing sandbox"),
        tonic::Status::failed_precondition("not suspendable"),
        tonic::Status::internal("unexpected failure"),
    ] {
        assert!(
            matches!(
                classify_teardown_suspend_status(&status, "127.0.0.1:50051"),
                NodeHeldTeardownSuspend::Unrecoverable(_)
            ),
            "expected Unrecoverable for {status:?}"
        );
    }
}
