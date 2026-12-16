use super::*;
use crate::db::{ActivationKind, CleanupEpisode};
use crate::service::tests::service_tests::insert_test_sandbox;
use crate::state::SandboxState;
use pplx_space_sandbox_model::{SandboxId, SandboxQuarantineNextAction, SandboxQuarantineSource};
use pplx_space_snapshot_model::LocalArtifactId;

const ALL_STAGES: [ActivationFailureStage; 13] = [
    ActivationFailureStage::ColdPrepare,
    ActivationFailureStage::ColdMetadata,
    ActivationFailureStage::ColdEncryptedRootfsPrepare,
    ActivationFailureStage::ColdFirecrackerLaunch,
    ActivationFailureStage::ColdSidecarLaunch,
    ActivationFailureStage::RestorePrepare,
    ActivationFailureStage::RestoreMetadata,
    ActivationFailureStage::RestoreEncryptedDevicesPrepare,
    ActivationFailureStage::RestoreFirecrackerLaunch,
    ActivationFailureStage::RestoreNetGatewayLaunch,
    ActivationFailureStage::RestoreSnapshotLoad,
    ActivationFailureStage::RestoreSpacedHostLaunch,
    ActivationFailureStage::RestoreResume,
];

// Fails to compile when a stage is added, so `ALL_STAGES` stays complete.
const fn listed(stage: ActivationFailureStage) {
    match stage {
        ActivationFailureStage::ColdPrepare
        | ActivationFailureStage::ColdMetadata
        | ActivationFailureStage::ColdEncryptedRootfsPrepare
        | ActivationFailureStage::ColdFirecrackerLaunch
        | ActivationFailureStage::ColdSidecarLaunch
        | ActivationFailureStage::RestorePrepare
        | ActivationFailureStage::RestoreMetadata
        | ActivationFailureStage::RestoreEncryptedDevicesPrepare
        | ActivationFailureStage::RestoreFirecrackerLaunch
        | ActivationFailureStage::RestoreNetGatewayLaunch
        | ActivationFailureStage::RestoreSnapshotLoad
        | ActivationFailureStage::RestoreSpacedHostLaunch
        | ActivationFailureStage::RestoreResume => {}
    }
}

struct FailedUpgrade {
    db: crate::db::SharedConnection,
    sandbox_id: SandboxId,
    artifact: LocalArtifactId,
    episode: CleanupEpisode,
}

/// A suspended sandbox with an adopted suspend checkpoint whose upgrading
/// restore failed at `stage`: its activation armed a cleanup episode and the
/// failure requested it with the upgrade's reason code.
fn failed_upgrade(stage: ActivationFailureStage) -> FailedUpgrade {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    let artifact = LocalArtifactId::new();
    assert!(
        crate::db::adopt_suspended_local_artifact(&conn, &id, artifact, "/cache/suspend").unwrap(),
        "the suspended row adopts its checkpoint"
    );
    let episode = crate::db::begin_activation(
        &conn,
        &id,
        SandboxState::Suspended,
        ActivationKind::Restore,
        None,
        None,
    )
    .unwrap()
    .expect("the restore arms a cleanup episode");
    assert_eq!(episode.completion, CleanupCompletion::MarkSuspended);
    assert!(episode.keep_filesystem);
    crate::db::request_cleanup_episode(
        &conn,
        &id,
        episode.id,
        restore_upgrade_failure_reason_code(stage),
        "restore upgrade failed",
    )
    .unwrap();
    FailedUpgrade {
        db: crate::db::SharedConnection::new(conn),
        sandbox_id,
        artifact,
        episode,
    }
}

fn failure(stage: ActivationFailureStage) -> RestoreUpgradeFailure<'static> {
    RestoreUpgradeFailure {
        stage,
        activation_attempt_id: None,
        detail: "the new environment didn't boot",
    }
}

#[test]
fn no_restore_upgrade_failure_recovers_automatically() {
    for stage in ALL_STAGES {
        listed(stage);
        let code = restore_upgrade_failure_reason_code(stage);
        assert_eq!(code.automatic_recovery_policy(), None, "{stage:?}");
        if stage.reason_code().automatic_recovery_policy().is_none() {
            assert_eq!(code, stage.reason_code(), "{stage:?} keeps its own code");
        } else {
            assert_eq!(
                code,
                SandboxQuarantineReasonCode::RestoreActivationInterrupted,
                "{stage:?}"
            );
        }
    }
}

#[test]
fn a_failed_upgrade_is_held_for_an_operator_with_its_checkpoint() {
    // Every stage, including the three whose ordinary restore failure retries
    // automatically.
    for stage in ALL_STAGES {
        let upgrade = failed_upgrade(stage);
        let id = upgrade.sandbox_id.to_string();
        let attempt = SandboxActivationAttemptId::new();
        let failure = RestoreUpgradeFailure {
            activation_attempt_id: Some(attempt),
            ..failure(stage)
        };

        let outcome =
            quarantine_failed_restore_upgrade(&upgrade.db, &id, upgrade.episode.id, &failure, None)
                .unwrap();

        assert_eq!(outcome, RestoreUpgradeQuarantine::Quarantined, "{stage:?}");
        let conn = upgrade.db.lock().unwrap();
        let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
        assert_eq!(
            row.state.lifecycle(),
            SandboxState::Quarantined,
            "{stage:?}"
        );
        assert_eq!(
            row.current_local_artifact_id,
            Some(upgrade.artifact),
            "{stage:?} keeps the checkpoint registered"
        );
        let artifact = crate::db::get_local_artifact(&conn, upgrade.artifact)
            .unwrap()
            .expect("the checkpoint's artifact row survives");
        assert_eq!(artifact.local_path, "/cache/suspend", "{stage:?}");
        assert!(
            !crate::db::read::sandbox_view(&conn, &id)
                .cleanup_episode()
                .present()
                .unwrap(),
            "{stage:?} retires the cleanup episode"
        );

        let audit = crate::db::test_fixtures::quarantine_audit(&conn, upgrade.sandbox_id)
            .expect("the quarantine is recorded");
        assert_eq!(audit.source, SandboxQuarantineSource::SbxManager.as_str());
        assert_eq!(
            audit.reason_code,
            restore_upgrade_failure_reason_code(stage).as_str(),
            "{stage:?}"
        );
        assert_eq!(
            audit.next_action,
            SandboxQuarantineNextAction::RequiresOperatorAttention.as_str()
        );
        let message = audit.reason_message.unwrap();
        assert!(message.contains("restore upgrade failed"), "{message}");
        assert!(message.contains(&attempt.to_string()), "{message}");
        assert!(
            message.contains("suspend checkpoint is retained"),
            "{message}"
        );
    }
}

#[test]
fn a_held_upgrade_is_neither_retried_nor_restored() {
    let upgrade = failed_upgrade(ActivationFailureStage::RestorePrepare);
    let id = upgrade.sandbox_id.to_string();
    quarantine_failed_restore_upgrade(
        &upgrade.db,
        &id,
        upgrade.episode.id,
        &failure(ActivationFailureStage::RestorePrepare),
        None,
    )
    .unwrap();
    let conn = upgrade.db.lock().unwrap();

    let scan = crate::db::scan_quarantine_recovery_candidates(&conn).unwrap();
    assert!(
        scan.candidates
            .iter()
            .all(|candidate| candidate.sandbox_id != upgrade.sandbox_id),
        "quarantine recovery doesn't retry the upgrade"
    );
    assert_eq!(
        crate::db::rearm_stopped_quarantine_recoveries(&conn).unwrap(),
        0
    );
    let restore = crate::db::begin_activation(
        &conn,
        &id,
        SandboxState::Suspended,
        ActivationKind::Restore,
        None,
        None,
    );
    assert!(
        !matches!(restore, Ok(Some(_))),
        "a restore can't start from the held row: {restore:?}"
    );
    let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    assert_eq!(row.state.lifecycle(), SandboxState::Quarantined);
    assert_eq!(row.current_local_artifact_id, Some(upgrade.artifact));
}

#[test]
fn a_superseded_episode_changes_nothing() {
    let upgrade = failed_upgrade(ActivationFailureStage::RestoreResume);
    let id = upgrade.sandbox_id.to_string();
    let failure = failure(ActivationFailureStage::RestoreResume);
    let before = crate::db::test_fixtures::database_rows(&upgrade.db.lock().unwrap());

    let stale = SandboxCleanupEpisodeId::new();
    let outcome = quarantine_failed_restore_upgrade(&upgrade.db, &id, stale, &failure, None);

    assert_eq!(outcome.unwrap(), RestoreUpgradeQuarantine::Superseded);
    assert_eq!(
        crate::db::test_fixtures::database_rows(&upgrade.db.lock().unwrap()),
        before
    );

    // A second call after the quarantine finds its episode retired.
    let first =
        quarantine_failed_restore_upgrade(&upgrade.db, &id, upgrade.episode.id, &failure, None);
    assert_eq!(first.unwrap(), RestoreUpgradeQuarantine::Quarantined);
    let held = crate::db::test_fixtures::database_rows(&upgrade.db.lock().unwrap());
    let again =
        quarantine_failed_restore_upgrade(&upgrade.db, &id, upgrade.episode.id, &failure, None);
    assert_eq!(again.unwrap(), RestoreUpgradeQuarantine::Superseded);
    assert_eq!(
        crate::db::test_fixtures::database_rows(&upgrade.db.lock().unwrap()),
        held
    );
}

#[test]
fn an_automatically_recovering_reason_is_refused() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    let episode = crate::db::begin_activation(
        &conn,
        &id,
        SandboxState::Suspended,
        ActivationKind::Restore,
        None,
        None,
    )
    .unwrap()
    .unwrap();
    // The ordinary restore's code, not the upgrade's.
    crate::db::request_cleanup_episode(
        &conn,
        &id,
        episode.id,
        SandboxQuarantineReasonCode::RestorePrepareFailed,
        "restore failed",
    )
    .unwrap();
    let db = crate::db::SharedConnection::new(conn);
    let before = crate::db::test_fixtures::database_rows(&db.lock().unwrap());

    let refused = quarantine_failed_restore_upgrade(
        &db,
        &id,
        episode.id,
        &failure(ActivationFailureStage::RestorePrepare),
        None,
    )
    .unwrap_err();

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        crate::db::test_fixtures::database_rows(&db.lock().unwrap()),
        before
    );
}

#[test]
fn an_episode_that_drops_the_filesystem_is_refused() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    // A cold start from stopped completes to stopped, not to suspended.
    let episode = crate::db::begin_activation(
        &conn,
        &id,
        SandboxState::Stopped,
        ActivationKind::ColdStart,
        None,
        None,
    )
    .unwrap()
    .unwrap();
    assert_ne!(episode.completion, CleanupCompletion::MarkSuspended);
    crate::db::request_cleanup_episode(
        &conn,
        &id,
        episode.id,
        SandboxQuarantineReasonCode::ColdActivationPrepareFailed,
        "cold start failed",
    )
    .unwrap();
    let db = crate::db::SharedConnection::new(conn);
    let before = crate::db::test_fixtures::database_rows(&db.lock().unwrap());

    let refused = quarantine_failed_restore_upgrade(
        &db,
        &id,
        episode.id,
        &failure(ActivationFailureStage::ColdPrepare),
        None,
    )
    .unwrap_err();

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        crate::db::test_fixtures::database_rows(&db.lock().unwrap()),
        before
    );
}
