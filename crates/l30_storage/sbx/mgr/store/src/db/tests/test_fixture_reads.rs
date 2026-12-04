//! The test-only reads other suites use, and the retained-evidence getter,
//! each read back after a production writer wrote what it reads.

use super::*;
use crate::auto_lifecycle_delete_receipts::{RouteEvidence, RouteIdentityProvenance};
use crate::db::test_fixtures::{
    QuarantineAudit, QuarantineAuditHistoryRow, QuarantineRetry, node_execution_retired,
    quarantine_audit, quarantine_retry,
};
use pplx_space_node_mgr_protocol::execution_fence::ExecutionFence;

fn insert_started(conn: &Connection) -> SandboxId {
    let id = SandboxId::new();
    insert_test_sandbox(
        conn,
        TestSandboxInsert::new(
            id.to_string(),
            SandboxRuntimeLabel::from_sandbox_id(id).to_string(),
            SandboxState::Started,
        ),
    );
    id
}

#[test]
fn quarantine_retry_reads_the_attempts_and_reason_each_pass_records() {
    let conn = test_conn();
    let reason = SandboxQuarantineReasonCode::RestoreFirecrackerLaunchFailed;
    let sandbox_id = setup_quarantine_recovery_episode(&conn, reason);
    let fresh = Some(QuarantineRetry {
        attempt_count: 0,
        last_error: None,
    });
    assert_eq!(quarantine_retry(&conn, sandbox_id), fresh);
    for (attempt_count, last_error) in [
        (1, "plan_not_found"),
        (2, "plan_not_found;consecutive_plan_rejections=2"),
    ] {
        record_quarantine_recovery_attempt(
            &conn,
            sandbox_id,
            QuarantineRecoveryNoProgressReason::PlanNotFound,
        );
        assert_eq!(
            quarantine_retry(&conn, sandbox_id),
            Some(QuarantineRetry {
                attempt_count,
                last_error: Some(last_error.to_owned()),
            })
        );
    }
    // Seeded after the passes, which claim the node's only candidate.
    let untouched = setup_quarantine_recovery_episode(&conn, reason);
    assert_eq!(quarantine_retry(&conn, untouched), fresh);
    assert_eq!(quarantine_retry(&conn, SandboxId::new()), None);
}

#[test]
fn quarantine_audit_reads_the_current_episode_and_only_its_history() {
    let conn = test_conn();
    let sandbox_id = insert_started(&conn);
    let id = sandbox_id.to_string();
    assert!(
        mark_quarantined_from_state(
            &conn,
            &id,
            SandboxState::Started,
            SandboxQuarantineSource::SbxManager,
            SandboxQuarantineReasonCode::PauseFailed,
            "pause failed",
            SandboxQuarantineNextAction::RequiresOperatorAttention,
        )
        .unwrap()
    );
    assert_eq!(
        quarantine_audit(&conn, sandbox_id),
        Some(QuarantineAudit {
            source: "sbx_manager".to_owned(),
            reason_code: "pause_failed".to_owned(),
            reason_message: Some("pause failed".to_owned()),
            next_action: "requires_operator_attention".to_owned(),
            history: vec![QuarantineAuditHistoryRow {
                action: "entered_quarantine".to_owned(),
                reason_code: Some("pause_failed".to_owned()),
            }],
        })
    );

    // Recovery ends the episode and keeps its history; the next quarantine is
    // a new episode, which reads none of it.
    assert!(
        recover_pause_failed_quarantine(&conn, &sandbox_id, PauseFailedRecoveryTarget::Started)
            .unwrap()
    );
    assert_eq!(quarantine_audit(&conn, sandbox_id), None);
    assert!(
        mark_quarantined_from_state(
            &conn,
            &id,
            SandboxState::Started,
            SandboxQuarantineSource::NodeStatePublish,
            SandboxQuarantineReasonCode::RuntimeProbeInconsistent,
            "probe disagreed",
            SandboxQuarantineNextAction::SweeperCleanup,
        )
        .unwrap()
    );
    assert_eq!(
        quarantine_audit(&conn, sandbox_id),
        Some(QuarantineAudit {
            source: "node_state_publish".to_owned(),
            reason_code: "runtime_probe_inconsistent".to_owned(),
            reason_message: Some("probe disagreed".to_owned()),
            next_action: "sweeper_cleanup".to_owned(),
            history: vec![QuarantineAuditHistoryRow {
                action: "entered_quarantine".to_owned(),
                reason_code: Some("runtime_probe_inconsistent".to_owned()),
            }],
        })
    );
    // A blank message is stored as NULL, which the read returns as `None`.
    let blank = insert_started(&conn);
    assert!(
        mark_quarantined_from_state(
            &conn,
            &blank.to_string(),
            SandboxState::Started,
            SandboxQuarantineSource::SbxManager,
            SandboxQuarantineReasonCode::PauseFailed,
            " ",
            SandboxQuarantineNextAction::RequiresOperatorAttention,
        )
        .unwrap()
    );
    assert_eq!(
        quarantine_audit(&conn, blank).map(|audit| audit.reason_message),
        Some(None)
    );
    assert_eq!(quarantine_audit(&conn, SandboxId::new()), None);
}

#[test]
fn node_execution_retired_reads_what_insert_and_orphan_inheritance_write() {
    let conn = test_conn();
    let inherited = insert_started(&conn);
    let staged = insert_started(&conn);
    // An insert's staging authority has never owned an allocation.
    assert_eq!(node_execution_retired(&conn, inherited), Some(true));
    let tx = immediate_transaction(&conn).unwrap();
    inherit_orphan_node_execution(
        &tx,
        &inherited.to_string(),
        ExecutionFence::new(SandboxActivationAttemptId::new(), None),
    )
    .unwrap();
    tx.commit().unwrap();
    assert_eq!(node_execution_retired(&conn, inherited), Some(false));
    assert_eq!(node_execution_retired(&conn, staged), Some(true));
    assert_eq!(node_execution_retired(&conn, SandboxId::new()), None);
}

#[test]
fn retained_evidence_reads_the_route_evidence_an_identity_update_retains() {
    let conn = test_conn();
    let sandbox_id = insert_started(&conn);
    assert_eq!(
        read::route_identity_adoption(&conn, sandbox_id)
            .unwrap()
            .retained_evidence(),
        None
    );
    let attempt = SandboxActivationAttemptId::new();
    let identity = SpaceApiRouteIdentity {
        execution_generation: Some(ExecutionGeneration::new(4).unwrap()),
        activation_attempt_id: Some(attempt),
        substrate_kind: Some(NodeManagedBy::Kubernetes),
        ..SpaceApiRouteIdentity::default()
    };
    for provenance in [
        RouteIdentityProvenance::Unfenced,
        RouteIdentityProvenance::ClusterFenced,
    ] {
        update_space_api_route_identity(&conn, sandbox_id, &identity, provenance).unwrap();
        assert_eq!(
            read::route_identity_adoption(&conn, sandbox_id)
                .unwrap()
                .retained_evidence(),
            Some(RouteEvidence {
                execution_generation: ExecutionGeneration::new(4).unwrap(),
                activation_attempt_id: attempt,
                substrate: NodeManagedBy::Kubernetes,
                provenance,
            }),
            "{provenance:?}"
        );
    }
    // A same-generation, same-attempt unfenced write moves only the current
    // provenance; the retained cluster-fenced evidence stays.
    update_space_api_route_identity(
        &conn,
        sandbox_id,
        &identity,
        RouteIdentityProvenance::Unfenced,
    )
    .unwrap();
    let adoption = read::route_identity_adoption(&conn, sandbox_id).unwrap();
    assert_eq!(
        adoption.current_provenance,
        Some(RouteIdentityProvenance::Unfenced)
    );
    assert_eq!(
        adoption
            .retained_evidence()
            .map(|evidence| evidence.provenance),
        Some(RouteIdentityProvenance::ClusterFenced)
    );
}
