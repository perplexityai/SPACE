use super::*;
use crate::db::{ActivationKind, CleanupEpisode};
use crate::service::suspend_snapshot_publication::{
    LOCAL_SNAPSHOT_DIR, write_full_suspend_artifact,
};
use crate::service::tests::service_tests::insert_test_sandbox;
use crate::state::SandboxState;
use pplx_space_sandbox_model::{SandboxId, SandboxQuarantineNextAction, SandboxQuarantineSource};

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

// Stops compiling when a stage is added, prompting its addition to `ALL_STAGES`.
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

/// The activation shapes an upgrading restore of a suspended sandbox can arm.
const UPGRADE_KINDS: [ActivationKind; 2] = [ActivationKind::Restore, ActivationKind::ColdStart];

const CONFIRMED: RestoreUpgradeEvidence = RestoreUpgradeEvidence {
    new_runtime_gone: Verified::Yes,
    attempt_isolated: Verified::Yes,
    old_binding_intact: Verified::Yes,
};

struct ArmedUpgrade {
    db: crate::db::SharedConnection,
    cache: tempfile::TempDir,
    sandbox_id: SandboxId,
    checkpoint: LocalArtifactId,
    attempt: SandboxActivationAttemptId,
    episode: CleanupEpisode,
}

impl ArmedUpgrade {
    fn id(&self) -> String {
        self.sandbox_id.to_string()
    }

    fn failure(&self, stage: ActivationFailureStage) -> RestoreUpgradeFailure<'static> {
        RestoreUpgradeFailure {
            stage,
            activation_attempt_id: Some(self.attempt),
            checkpoint: self.checkpoint,
            detail: "the new environment didn't boot",
        }
    }

    fn resolve(
        &self,
        failure: &RestoreUpgradeFailure<'_>,
        evidence: RestoreUpgradeEvidence,
    ) -> Result<RestoreUpgradeResolution, Status> {
        resolve_failed_restore_upgrade(
            &self.db,
            self.cache.path(),
            &self.id(),
            self.episode.id,
            failure,
            evidence,
            &Default::default(),
            None,
        )
    }

    fn request(&self, code: SandboxQuarantineReasonCode) {
        crate::db::request_cleanup_episode(
            &self.db.lock().unwrap(),
            &self.id(),
            self.episode.id,
            code,
            "activation failed",
        )
        .unwrap();
    }

    fn rows(&self) -> std::collections::BTreeMap<String, Vec<String>> {
        crate::db::test_fixtures::database_rows(&self.db.lock().unwrap())
    }

    fn snapshot_dir(&self) -> std::path::PathBuf {
        self.cache.path().join(self.id()).join(LOCAL_SNAPSHOT_DIR)
    }

    /// The row after the failure, asserting its checkpoint is still registered.
    fn row_keeping_its_checkpoint(&self, case: &str) -> crate::db::SandboxRow {
        let conn = self.db.lock().unwrap();
        let row = crate::db::get_sandbox(&conn, &self.id()).unwrap().unwrap();
        assert_eq!(
            row.current_local_artifact_id,
            Some(self.checkpoint),
            "{case}"
        );
        let artifact = crate::db::get_local_artifact(&conn, self.checkpoint)
            .unwrap()
            .expect("the checkpoint's artifact row survives");
        assert_eq!(artifact.local_path, "/cache/suspend", "{case}");
        assert!(self.snapshot_dir().join("memory").exists(), "{case}");
        assert!(self.snapshot_dir().join("vmstate").exists(), "{case}");
        row
    }
}

/// A suspended sandbox with an adopted suspend checkpoint, its canonical
/// suspend snapshot on disk, whose upgrading activation of `kind` armed a cleanup
/// episode and then failed.
fn armed_upgrade(kind: ActivationKind) -> ArmedUpgrade {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    let checkpoint = LocalArtifactId::new();
    assert!(
        crate::db::adopt_suspended_local_artifact(&conn, &id, checkpoint, "/cache/suspend")
            .unwrap(),
        "the suspended row adopts its checkpoint"
    );
    let attempt = SandboxActivationAttemptId::new();
    let episode = crate::db::begin_activation(
        &conn,
        &id,
        SandboxState::Suspended,
        kind,
        None,
        Some(attempt),
    )
    .unwrap()
    .expect("the activation arms a cleanup episode");
    assert_eq!(
        episode.completion,
        CleanupCompletion::MarkSuspended,
        "{kind:?}"
    );
    assert!(episode.keep_filesystem, "{kind:?}");
    let cache = tempfile::tempdir().unwrap();
    let snapshot_dir = cache.path().join(&id).join(LOCAL_SNAPSHOT_DIR);
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    write_full_suspend_artifact(&snapshot_dir, &id, checkpoint, b"checkpoint");
    ArmedUpgrade {
        db: crate::db::SharedConnection::new(conn),
        cache,
        sandbox_id,
        checkpoint,
        attempt,
        episode,
    }
}

fn assert_held(upgrade: &ArmedUpgrade, stage: ActivationFailureStage, because: &str) {
    let row = upgrade.row_keeping_its_checkpoint(because);
    assert_eq!(
        row.state.lifecycle(),
        SandboxState::Quarantined,
        "{because}"
    );
    let reason = row.failure_reason.unwrap();
    assert!(
        reason.contains(RESTORE_UPGRADE_FAILURE_EVIDENCE),
        "{reason}"
    );
    let audit =
        crate::db::test_fixtures::quarantine_audit(&upgrade.db.lock().unwrap(), upgrade.sandbox_id)
            .expect("the quarantine is recorded");
    assert_eq!(audit.source, SandboxQuarantineSource::SbxManager.as_str());
    assert_eq!(
        audit.reason_code,
        restore_upgrade_failure_reason_code(stage).as_str(),
        "{because}"
    );
    assert_eq!(
        audit.next_action,
        SandboxQuarantineNextAction::RequiresOperatorAttention.as_str()
    );
    let message = audit.reason_message.unwrap();
    assert!(
        message.contains(RESTORE_UPGRADE_FAILURE_EVIDENCE),
        "{message}"
    );
    assert!(message.contains(&upgrade.attempt.to_string()), "{message}");
    assert!(message.contains(because), "{message}");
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
fn a_locally_safe_failure_returns_to_suspended_with_its_checkpoint() {
    for kind in UPGRADE_KINDS {
        for stage in ALL_STAGES {
            let case = format!("{kind:?} {stage:?}");
            let upgrade = armed_upgrade(kind);
            let id = upgrade.id();

            let resolution = upgrade.resolve(&upgrade.failure(stage), CONFIRMED);

            assert_eq!(
                resolution.unwrap(),
                RestoreUpgradeResolution::Compensating,
                "{case}"
            );
            {
                let conn = upgrade.db.lock().unwrap();
                let episode = crate::db::read::sandbox_view(&conn, &id)
                    .cleanup_episode()
                    .strict()
                    .unwrap()
                    .expect("the episode waits for ordinary cleanup");
                assert_eq!(
                    episode.quarantine_reason_code,
                    Some(restore_upgrade_failure_reason_code(stage)),
                    "{case}"
                );
                crate::db::test_fixtures::complete_cleanup_episode(&conn, &id, upgrade.episode.id)
                    .unwrap()
                    .expect("ordinary cleanup completes the episode");
            }
            let row = upgrade.row_keeping_its_checkpoint(&case);
            assert_eq!(row.state.lifecycle(), SandboxState::Suspended, "{case}");
            let reason = row.failure_reason.unwrap();
            assert!(
                reason.contains(RESTORE_UPGRADE_FAILURE_EVIDENCE),
                "{reason}"
            );
            assert!(reason.contains("returning to suspended"), "{reason}");
            assert_eq!(
                crate::db::test_fixtures::quarantine_audit(
                    &upgrade.db.lock().unwrap(),
                    upgrade.sandbox_id
                ),
                None,
                "{case}"
            );
        }
    }
}

#[test]
fn each_unconfirmed_safety_fact_holds_the_row_for_an_operator() {
    type Unsafe = fn(&ArmedUpgrade, &mut RestoreUpgradeFailure<'_>, &mut RestoreUpgradeEvidence);
    let cases: [(&str, Unsafe); 7] = [
        (
            "the new environment's runtime isn't confirmed gone",
            |_, _, evidence| evidence.new_runtime_gone = Verified::Unknown,
        ),
        (
            "the attempt isn't confirmed isolated from the checkpoint's disk",
            |_, _, evidence| evidence.attempt_isolated = Verified::Unknown,
        ),
        (
            "the old environment binding isn't confirmed intact",
            |_, _, evidence| evidence.old_binding_intact = Verified::Unknown,
        ),
        (
            "the row's checkpoint isn't the one the restore started from",
            |_, failure, _| failure.checkpoint = LocalArtifactId::new(),
        ),
        (
            "the suspend snapshot on disk is artifact",
            |upgrade, _, _| {
                let other = LocalArtifactId::new();
                write_full_suspend_artifact(&upgrade.snapshot_dir(), &upgrade.id(), other, b"x");
            },
        ),
        (
            "the checkpoint's suspend snapshot doesn't validate on disk",
            |upgrade, _, _| {
                for artifact in crate::snapshot_upload::COMMON_VM_ARTIFACTS {
                    std::fs::rename(
                        upgrade.snapshot_dir().join(artifact.local_name),
                        upgrade.cache.path().join(artifact.local_name),
                    )
                    .unwrap();
                }
            },
        ),
        (
            "the suspend snapshot's encryption is false, the row's true",
            |upgrade, _, _| {
                upgrade
                    .db
                    .lock()
                    .unwrap()
                    .execute(
                        "UPDATE sandboxes SET volume_encryption = 1 WHERE id = ?1",
                        [upgrade.id()],
                    )
                    .unwrap();
            },
        ),
    ];
    // Includes the three stages whose ordinary restore failure retries
    // automatically.
    for stage in ALL_STAGES {
        for (because, make_unsafe) in cases {
            let upgrade = armed_upgrade(ActivationKind::Restore);
            let mut failure = upgrade.failure(stage);
            let mut evidence = CONFIRMED;
            make_unsafe(&upgrade, &mut failure, &mut evidence);

            let resolution = upgrade.resolve(&failure, evidence);

            assert_eq!(
                resolution.unwrap(),
                RestoreUpgradeResolution::Quarantined,
                "{stage:?}: {because}"
            );
            // The test moved the files aside; put them back for the shared
            // checkpoint assertions.
            if !upgrade.snapshot_dir().join("memory").exists() {
                for artifact in crate::snapshot_upload::COMMON_VM_ARTIFACTS {
                    std::fs::rename(
                        upgrade.cache.path().join(artifact.local_name),
                        upgrade.snapshot_dir().join(artifact.local_name),
                    )
                    .unwrap();
                }
            }
            assert_held(&upgrade, stage, because);
        }
    }
}

#[test]
fn unconfirmed_evidence_by_default_holds_the_row() {
    for kind in UPGRADE_KINDS {
        let upgrade = armed_upgrade(kind);
        let stage = ActivationFailureStage::RestoreResume;

        let resolution =
            upgrade.resolve(&upgrade.failure(stage), RestoreUpgradeEvidence::default());

        assert_eq!(resolution.unwrap(), RestoreUpgradeResolution::Quarantined);
        assert_held(
            &upgrade,
            stage,
            "the new environment's runtime isn't confirmed gone",
        );
    }
}

#[test]
fn a_held_upgrade_is_neither_retried_nor_restored() {
    // An ordinary failure at this stage retries automatically.
    let upgrade = armed_upgrade(ActivationKind::Restore);
    let id = upgrade.id();
    let failure = upgrade.failure(ActivationFailureStage::RestorePrepare);
    upgrade
        .resolve(&failure, RestoreUpgradeEvidence::default())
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
    assert_eq!(row.current_local_artifact_id, Some(upgrade.checkpoint));
    let audit = crate::db::test_fixtures::quarantine_audit(&conn, upgrade.sandbox_id).unwrap();
    assert_eq!(
        audit.reason_code,
        SandboxQuarantineReasonCode::RestoreActivationInterrupted.as_str(),
        "the retrying stage's own code isn't recorded"
    );
}

/// A runtime upgrade's own boot is a cold start the upgrade's `booting` row
/// admits, and a `verified` one is still retiring its checkpoint. Neither may
/// be routed here; the refusal is defensive. The rows are written directly
/// because the fixture's activation is already armed.
#[test]
fn an_unretired_runtime_upgrade_keeps_its_failure() {
    for phase in ["booting", "verified"] {
        let upgrade = armed_upgrade(ActivationKind::ColdStart);
        let id = upgrade.id();
        upgrade
            .db
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO sandbox_runtime_upgrades (
                     operation_id, sandbox_id, target_environment, target_state,
                     authorization_id, authorization_reason, memory_loss_authorized,
                     source_state, previous_execution_metadata_json, phase,
                     created_at, updated_at
                 ) VALUES (?1, ?2, 'e1', 'started', 'a', 'r', 1, 'suspended', '{}',
                           ?3, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
                [
                    uuid::Uuid::now_v7().to_string(),
                    id.clone(),
                    phase.to_owned(),
                ],
            )
            .unwrap();
        let before = upgrade.rows();

        let resolution = upgrade.resolve(
            &upgrade.failure(ActivationFailureStage::ColdFirecrackerLaunch),
            CONFIRMED,
        );

        let error = resolution.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{phase}");
        assert!(error_allows_ordinary_cleanup(&error), "{phase}");
        assert!(
            error
                .message()
                .contains("still fencing the sandbox or retiring"),
            "{phase}: {error}"
        );
        assert_eq!(
            upgrade.rows(),
            before,
            "{phase}: the upgrade's boot cleanup settles the row"
        );
    }
}

/// A hold the database can't write rolls back, and the error mustn't hand
/// the episode to ordinary cleanup, which would return the row to
/// `suspended` without the checks that held it.
#[test]
fn a_hold_that_fails_to_write_keeps_the_episode_from_ordinary_cleanup() {
    let upgrade = armed_upgrade(ActivationKind::Restore);
    upgrade
        .db
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_quarantine BEFORE INSERT ON sandbox_quarantine_state
             BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END",
        )
        .unwrap();
    let before = upgrade.rows();

    let resolution = upgrade.resolve(
        &upgrade.failure(ActivationFailureStage::RestoreResume),
        RestoreUpgradeEvidence {
            new_runtime_gone: Verified::Unknown,
            ..CONFIRMED
        },
    );

    let error = resolution.unwrap_err();
    assert!(!error_allows_ordinary_cleanup(&error), "{error}");
    assert_eq!(
        upgrade.rows(),
        before,
        "the request rolled back with the hold"
    );
}

#[test]
fn a_snapshot_must_match_the_rows_layout() {
    let digest = |byte: &str| format!("sha256:{}", byte.repeat(32));
    let (a, b) = (digest("5a"), digest("6b"));
    assert_eq!(layout_mismatch(false, None, false, Some(&a)), None);
    assert_eq!(layout_mismatch(true, Some(&a), true, Some(&a)), None);
    assert_eq!(
        layout_mismatch(false, None, true, Some(&a)).as_deref(),
        Some("the suspend snapshot's encryption is false, the row's true")
    );
    assert_eq!(
        layout_mismatch(true, Some(&a), false, Some(&a)).as_deref(),
        Some("the suspend snapshot's encryption is true, the row's false")
    );
    let other_template = layout_mismatch(true, Some(&a), true, Some(&b)).unwrap();
    assert!(
        other_template.contains(&format!("template {a}, the row names {b}")),
        "{other_template}"
    );
    assert!(layout_mismatch(true, None, true, Some(&a)).is_some());
}

#[test]
fn a_newer_owner_changes_nothing() {
    let upgrade = armed_upgrade(ActivationKind::Restore);
    let id = upgrade.id();
    let failure = upgrade.failure(ActivationFailureStage::RestoreResume);
    let before = upgrade.rows();

    let stale_episode = resolve_failed_restore_upgrade(
        &upgrade.db,
        upgrade.cache.path(),
        &id,
        SandboxCleanupEpisodeId::new(),
        &failure,
        CONFIRMED,
        &Default::default(),
        None,
    );
    let other_attempt = RestoreUpgradeFailure {
        activation_attempt_id: Some(SandboxActivationAttemptId::new()),
        ..failure.clone()
    };
    let stale_attempt = upgrade.resolve(&other_attempt, CONFIRMED);

    assert_eq!(stale_episode.unwrap(), RestoreUpgradeResolution::Superseded);
    assert_eq!(stale_attempt.unwrap(), RestoreUpgradeResolution::Superseded);
    assert_eq!(upgrade.rows(), before);

    // A second call after the quarantine finds its episode retired.
    let first = upgrade.resolve(&failure, RestoreUpgradeEvidence::default());
    assert_eq!(first.unwrap(), RestoreUpgradeResolution::Quarantined);
    let held = upgrade.rows();
    let again = upgrade.resolve(&failure, CONFIRMED);
    assert_eq!(again.unwrap(), RestoreUpgradeResolution::Superseded);
    assert_eq!(upgrade.rows(), held);
}

#[test]
fn an_episode_requested_without_automatic_recovery_is_settled() {
    let upgrade = armed_upgrade(ActivationKind::Restore);
    upgrade.request(SandboxQuarantineReasonCode::RestoreResumeFailed);
    let failure = upgrade.failure(ActivationFailureStage::RestorePrepare);

    let resolution = upgrade.resolve(&failure, RestoreUpgradeEvidence::default());

    assert_eq!(resolution.unwrap(), RestoreUpgradeResolution::Quarantined);
    let audit =
        crate::db::test_fixtures::quarantine_audit(&upgrade.db.lock().unwrap(), upgrade.sandbox_id)
            .unwrap();
    // The first request's reason stands.
    assert_eq!(
        audit.reason_code,
        SandboxQuarantineReasonCode::RestoreResumeFailed.as_str()
    );
}

#[test]
fn a_safe_failure_on_an_already_requested_episode_leaves_that_request() {
    let upgrade = armed_upgrade(ActivationKind::Restore);
    upgrade.request(SandboxQuarantineReasonCode::RestoreResumeFailed);
    let before = upgrade.rows();

    let resolution = upgrade.resolve(
        &upgrade.failure(ActivationFailureStage::RestorePrepare),
        CONFIRMED,
    );

    assert_eq!(
        resolution.unwrap(),
        RestoreUpgradeResolution::AlreadyCompensating
    );
    // The earlier request's reason and message stand, and nothing is
    // requested again.
    assert_eq!(upgrade.rows(), before);
}

#[test]
fn an_episode_requested_for_automatic_recovery_is_refused() {
    let upgrade = armed_upgrade(ActivationKind::Restore);
    // The ordinary restore's code, not the upgrade's.
    upgrade.request(SandboxQuarantineReasonCode::RestorePrepareFailed);
    let before = upgrade.rows();

    let refused = upgrade
        .resolve(
            &upgrade.failure(ActivationFailureStage::RestorePrepare),
            CONFIRMED,
        )
        .unwrap_err();

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(upgrade.rows(), before);
}

#[test]
fn an_episode_that_completes_elsewhere_is_refused() {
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
    let db = crate::db::SharedConnection::new(conn);
    let before = crate::db::test_fixtures::database_rows(&db.lock().unwrap());
    let cache = tempfile::tempdir().unwrap();
    let failure = RestoreUpgradeFailure {
        stage: ActivationFailureStage::ColdPrepare,
        activation_attempt_id: None,
        checkpoint: LocalArtifactId::new(),
        detail: "the new environment didn't boot",
    };

    let refused = resolve_failed_restore_upgrade(
        &db,
        cache.path(),
        &id,
        episode.id,
        &failure,
        CONFIRMED,
        &Default::default(),
        None,
    )
    .unwrap_err();

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        crate::db::test_fixtures::database_rows(&db.lock().unwrap()),
        before
    );
}
