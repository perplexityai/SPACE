use pplx_space_sbx_mgr_client::proto::{
    ArtifactKind as ProtoArtifactKind, ArtifactOrigin as ProtoArtifactOrigin,
    PrepareTeardownSuspendResponse, PublishedArtifact, TeardownSuspendOutcome,
};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};

use std::time::Duration;

use super::{
    NodeHeldTeardownSuspend, SubstrateError, classify_teardown_suspend_response,
    classify_teardown_suspend_status, run_node_held_probe_within,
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

    // Reasoned Pending leaves the node's state open (its generation doesn't
    // own the local runtime, or the record is absent or deleting), so it
    // defers rather than settling as terminal.
    for reason in [
        "the requested execution does not own the local runtime",
        "sandbox record is not present on this node",
    ] {
        assert!(
            matches!(
                classify_teardown_suspend_response(
                    PrepareTeardownSuspendResponse {
                        outcome: TeardownSuspendOutcome::Pending as i32,
                        reason: Some(reason.to_string()),
                        published_artifact: None,
                    },
                    "127.0.0.1:50051",
                ),
                NodeHeldTeardownSuspend::Unconfirmed(_)
            ),
            "expected Unconfirmed for {reason}"
        );
    }

    // Deleted proves the node's work is over; Superseded ends only the
    // requested generation, since a newer one may be live; an unknown outcome
    // or a malformed Durable is Unrecoverable. The match makes a new outcome
    // fail to compile until it's classified here.
    for outcome in [
        TeardownSuspendOutcome::Unspecified,
        TeardownSuspendOutcome::Superseded,
        TeardownSuspendOutcome::Deleted,
        TeardownSuspendOutcome::Durable,
    ] {
        match outcome {
            TeardownSuspendOutcome::Unspecified
            | TeardownSuspendOutcome::Superseded
            | TeardownSuspendOutcome::Deleted
            | TeardownSuspendOutcome::Durable => {}
            TeardownSuspendOutcome::Pending => unreachable!("covered above"),
        }
        let response = PrepareTeardownSuspendResponse {
            outcome: outcome as i32,
            reason: Some("node-provided reason".to_string()),
            // A Durable without its artifact is malformed.
            published_artifact: None,
        };
        let classified = classify_teardown_suspend_response(response, "127.0.0.1:50051");
        assert!(
            match outcome {
                TeardownSuspendOutcome::Deleted => {
                    matches!(classified, NodeHeldTeardownSuspend::Terminated(_))
                }
                TeardownSuspendOutcome::Superseded => {
                    matches!(classified, NodeHeldTeardownSuspend::Superseded(_))
                }
                _ => matches!(classified, NodeHeldTeardownSuspend::Unrecoverable(_)),
            },
            "unexpected {classified:?} for {outcome:?}"
        );
    }
}

#[test]
fn classify_teardown_suspend_status_treats_post_send_transport_failures_as_unconfirmed() {
    for status in [
        tonic::Status::unavailable("connection refused"),
        tonic::Status::deadline_exceeded("deadline exceeded"),
        tonic::Status::cancelled("Timeout expired"),
        tonic::Status::internal("db error: database is locked"),
    ] {
        assert!(
            matches!(
                classify_teardown_suspend_status(&status, "127.0.0.1:50051"),
                NodeHeldTeardownSuspend::Unconfirmed(_)
            ),
            "expected Unconfirmed for {status:?}"
        );
    }

    for status in [
        tonic::Status::not_found("missing sandbox"),
        tonic::Status::failed_precondition("not suspendable"),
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

#[tokio::test(start_paused = true)]
async fn node_held_probe_budget_covers_the_holding_node_lookup() {
    // A lookup slower than the whole budget never reaches the probe.
    let result = run_node_held_probe_within(
        Duration::from_secs(1),
        async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok::<_, SubstrateError>(Ok(()))
        },
        |(), _budget| async { panic!("probe must not run after the budget expires") },
    )
    .await;
    assert!(matches!(result, Err(SubstrateError::Unavailable { .. })));

    // A fast lookup leaves the probe only the budget it didn't use.
    let result = run_node_held_probe_within(
        Duration::from_secs(1),
        async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            Ok::<_, SubstrateError>(Ok(()))
        },
        |(), budget| async move {
            assert_eq!(budget, Duration::from_millis(700));
            NodeHeldTeardownSuspend::InProgress
        },
    )
    .await;
    assert!(matches!(result, Ok(NodeHeldTeardownSuspend::InProgress)));

    // An early outcome from the lookup skips the probe.
    let result = run_node_held_probe_within(
        Duration::from_secs(1),
        async {
            Ok::<Result<(), _>, SubstrateError>(Err(NodeHeldTeardownSuspend::Unrecoverable(
                "no endpoint".to_string(),
            )))
        },
        |(), _budget| async { panic!("probe must not run without a target") },
    )
    .await;
    assert!(matches!(
        result,
        Ok(NodeHeldTeardownSuspend::Unrecoverable(_))
    ));
}
