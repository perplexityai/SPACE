use super::*;
use crate::service::activation_support::internal_request;
use pplx_space_node_model::NodeManagedBy;
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxId, SandboxRuntimeLabel,
};
use tokio::sync::oneshot;

#[test]
fn live_sandbox_state_includes_network_namespace() {
    let runtime_label = SandboxRuntimeLabel::from_sandbox_id(SandboxId::new());

    assert_eq!(
        live_sandbox_namespace(true, &runtime_label),
        Some(format!("sns-{runtime_label}"))
    );
    assert_eq!(live_sandbox_namespace(false, &runtime_label), None);
}

#[test]
fn cached_runtime_state_only_refines_resident_lifecycle() {
    for state in SandboxStatus::sweep() {
        for pid_alive in [false, true] {
            let expected = if pid_alive
                && matches!(
                    state.unowned(),
                    Some(SandboxState::Started | SandboxState::Paused)
                ) {
                SandboxState::Paused.into()
            } else {
                state
            };
            assert_eq!(
                sandbox_status_from_runtime_observation(state, pid_alive, Some(VmState::Paused),),
                expected,
                "{state}, pid_alive={pid_alive}"
            );
        }
    }
}

#[test]
fn retained_route_identity_provenance_wire_shape() {
    let mut sandbox = SandboxInfo {
        sandbox_id: "019e6370-cfc9-7a43-9337-399c7b51a1d9".to_string(),
        lifecycle: Some(crate::proto::SandboxLifecycleState::Suspended as i32),
        ..SandboxInfo::default()
    };
    apply_route_identity_provenance_to_state(
        &mut sandbox,
        crate::db::ActivationRouteProvenance {
            current_route_generation: None,
            current_execution_generation: None,
            current_substrate_kind: None,
            retained_route_generation: Some(RouteGeneration::new(7).unwrap()),
            retained_execution_generation: Some(ExecutionGeneration::new(9).unwrap()),
            retained_substrate_kind: Some(NodeManagedBy::Space),
        },
    );

    insta::assert_debug_snapshot!(sandbox);
}

#[test]
fn retained_kubernetes_provenance_cannot_be_reported_as_direct() {
    let mut sandbox = SandboxInfo::default();
    apply_route_identity_provenance_to_state(
        &mut sandbox,
        crate::db::ActivationRouteProvenance {
            current_route_generation: Some(RouteGeneration::new(7).unwrap()),
            current_execution_generation: Some(ExecutionGeneration::new(7).unwrap()),
            current_substrate_kind: Some(NodeManagedBy::Space),
            retained_route_generation: Some(RouteGeneration::new(9).unwrap()),
            retained_execution_generation: Some(ExecutionGeneration::new(9).unwrap()),
            retained_substrate_kind: Some(NodeManagedBy::Kubernetes),
        },
    );

    assert_eq!(
        sandbox.route_provenance_substrate_kind,
        crate::proto::SandboxSubstrateKind::Kubernetes as i32
    );
}

#[test]
fn partial_direct_provenance_publishes_a_conservative_common_floor() {
    let mut sandbox = SandboxInfo::default();
    apply_route_identity_provenance_to_state(
        &mut sandbox,
        crate::db::ActivationRouteProvenance {
            retained_route_generation: Some(RouteGeneration::new(7).unwrap()),
            retained_substrate_kind: Some(NodeManagedBy::Space),
            ..Default::default()
        },
    );

    assert_eq!(sandbox.route_provenance_generation, Some(7));
    assert_eq!(sandbox.route_provenance_execution_generation, Some(7));
    assert_eq!(
        sandbox.route_provenance_substrate_kind,
        crate::proto::SandboxSubstrateKind::Direct as i32
    );
}

#[tokio::test]
async fn full_snapshot_capture_serializes_resume_on_wake_lock() {
    let coordinator = AutoLifecycleCoordinator::default();
    let gate = crate::service::write_gate::NodeWriteGate::unsealed_for_test(coordinator.clone());
    let sandbox_id = "sandbox-full-snapshot-race";
    let (_wake_guard, _artifact_guard) = gate
        .lock_publication_for_read(
            sandbox_id,
            pplx_space_snapshot_model::ArtifactKind::Full,
            crate::service::write_gate::Reader::Test,
        )
        .await;

    let (resumed_tx, mut resumed_rx) = oneshot::channel();
    let resume_lock = coordinator.wake_lock(sandbox_id);
    let resume_task = tokio::spawn(async move {
        let _guard = resume_lock.lock().await;
        let _ = resumed_tx.send(());
    });

    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut resumed_rx)
            .await
            .is_err(),
        "resume must remain behind full snapshot publication while memory is captured"
    );
    drop(_artifact_guard);
    drop(_wake_guard);
    tokio::time::timeout(std::time::Duration::from_secs(1), resumed_rx)
        .await
        .expect("resume must proceed after full snapshot publication releases its locks")
        .unwrap();
    resume_task.await.unwrap();
}

#[tokio::test]
async fn candidate_snapshot_admission_uses_durable_execution_before_checkpointing() {
    use crate::service::tests::service_tests::insert_test_sandbox;
    use pplx_space_accounts::SandboxOwnerKind;
    use pplx_space_content_digest::Digest;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{
        EnvironmentReference, ExecutionMetadata, RuntimeIdentity, RuntimeKind,
    };
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Paused);
    crate::db::update_user(
        &conn,
        &id,
        SandboxOwnerKind::TemplateManager.reserved_owner().unwrap(),
    )
    .unwrap();
    let execution = ExecutionMetadata::new(
        RuntimeIdentity {
            kind: RuntimeKind::Firecracker,
            version: "1.17.0".parse().unwrap(),
        },
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]).guest(),
        None,
        vec![],
    )
    .unwrap()
    .with_environment(EnvironmentReference::new(Digest::sha256([8; 32])));
    crate::db::upsert_sandbox_execution_metadata(&conn, &id, &execution).unwrap();
    // A regression must stop before filesystem staging or dialing a host service.
    conn.execute_batch("CREATE TEMP TRIGGER refuse_checkpoint BEFORE UPDATE OF state ON sandboxes WHEN NEW.state = 'checkpointing' BEGIN SELECT RAISE(ABORT, 'test checkpoint fence'); END;").unwrap();
    let service = SandboxManagerService::for_test(conn);
    let sandbox = service.lookup_sandbox(&id).unwrap();
    service
        .ensure_memory_state_supported(&sandbox, "snapshot")
        .expect_err("durable candidate evidence must win when metadata.json is absent");
    let error = service
        .create_template_base_snapshot(internal_request(CreateTemplateBaseSnapshotRequest {
            sandbox_id: id.clone(),
            vcpu: 1,
            memory_mib: 128,
            cache_partition: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Paused)
    );
}

/// A refused cache partition fails before the sandbox enters checkpointing,
/// so no memory capture runs for a snapshot that can't be published.
#[tokio::test]
async fn template_snapshot_refuses_its_partition_before_checkpointing() {
    use crate::service::tests::service_tests::insert_test_sandbox;
    use pplx_space_accounts::SandboxOwnerKind;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{ExecutionMetadata, RuntimeIdentity, RuntimeKind};
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Paused);
    crate::db::update_user(
        &conn,
        &id,
        SandboxOwnerKind::TemplateManager.reserved_owner().unwrap(),
    )
    .unwrap();
    let execution = ExecutionMetadata::new(
        RuntimeIdentity {
            kind: RuntimeKind::Firecracker,
            version: "1.17.0".parse().unwrap(),
        },
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]).guest(),
        None,
        vec![],
    )
    .unwrap();
    crate::db::upsert_sandbox_execution_metadata(&conn, &id, &execution).unwrap();
    // A regression must stop before filesystem staging or dialing a host service.
    conn.execute_batch("CREATE TEMP TRIGGER refuse_checkpoint BEFORE UPDATE OF state ON sandboxes WHEN NEW.state = 'checkpointing' BEGIN SELECT RAISE(ABORT, 'test checkpoint fence'); END;").unwrap();
    let service = SandboxManagerService::for_test(conn);
    let error = service
        .create_template_base_snapshot(internal_request(CreateTemplateBaseSnapshotRequest {
            sandbox_id: id.clone(),
            vcpu: 1,
            memory_mib: 128,
            cache_partition: Some("not-a-partition".into()),
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error:?}");
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Paused)
    );
}

/// A sandbox restored from a base snapshot boots the drives the snapshot
/// records, so one whose count is not known is refused before the row is
/// written.
#[tokio::test]
async fn template_snapshot_without_a_slot_record_is_refused_before_checkpointing() {
    use crate::service::tests::service_tests::insert_test_sandbox;
    use pplx_space_accounts::SandboxOwnerKind;

    for record in [None, Some("{")] {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Paused);
        // No launch recorded the count of this VM.
        crate::db::forget_launched_empty_disk_slots(&conn, &id).unwrap();
        crate::db::update_user(
            &conn,
            &id,
            SandboxOwnerKind::TemplateManager.reserved_owner().unwrap(),
        )
        .unwrap();
        // A regression must stop before filesystem staging or dialing a host service.
        conn.execute_batch("CREATE TEMP TRIGGER refuse_checkpoint BEFORE UPDATE OF state ON sandboxes WHEN NEW.state = 'checkpointing' BEGIN SELECT RAISE(ABORT, 'test checkpoint fence'); END;").unwrap();
        let sandbox_dir = scratch.path().join("cache").join(&id);
        std::fs::create_dir_all(&sandbox_dir).unwrap();
        if let Some(record) = record {
            std::fs::write(sandbox_dir.join("metadata.json"), record).unwrap();
        }
        let service = SandboxManagerService::new_with_config(
            conn,
            crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path()),
            crate::config::SandboxConfig {
                empty_disk_slots: pplx_space_execution_spec::EmptyDiskSlots::new(2).unwrap(),
                ..Default::default()
            },
        );

        let error = service
            .create_template_base_snapshot(internal_request(CreateTemplateBaseSnapshotRequest {
                sandbox_id: id.clone(),
                vcpu: 1,
                memory_mib: 128,
                cache_partition: None,
            }))
            .await
            .unwrap_err();

        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{record:?}: {error:?}"
        );
        assert!(
            error.message().starts_with(&format!(
                "template base snapshot refused: cannot read the recorded empty disk slots of sandbox {id}: "
            )),
            "{record:?}: {error:?}"
        );
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            SandboxStatus::from(SandboxState::Paused),
            "{record:?}"
        );
    }
}

/// A sandbox without a record gets to the checkpoint of its base snapshot when
/// its jail holds no slot file, on a node that gives slots too, and is refused
/// by the files when it holds some. A node that gives no slot, of a sandbox
/// with none recorded, looks at neither.
#[rstest::rstest]
#[case::no_slot_file(2, &[], true)]
#[case::no_slot_file_and_none_given(0, &[], true)]
#[case::slot_files(2, &["slot_0.img", "slot_1.img"], false)]
#[case::slot_files_and_none_given(0, &["slot_0.img", "slot_1.img"], true)]
#[tokio::test]
async fn template_snapshot_without_a_record_is_judged_by_the_jail(
    #[case] setting: u8,
    #[case] files: &'static [&'static str],
    #[case] goes_on: bool,
) {
    use crate::service::tests::service_tests::insert_test_sandbox;
    use pplx_space_accounts::SandboxOwnerKind;

    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Paused);
    crate::db::update_user(
        &conn,
        &id,
        SandboxOwnerKind::TemplateManager.reserved_owner().unwrap(),
    )
    .unwrap();
    // The test ends at the checkpoint: it stages nothing and dials no host service.
    conn.execute_batch("CREATE TEMP TRIGGER refuse_checkpoint BEFORE UPDATE OF state ON sandboxes WHEN NEW.state = 'checkpointing' BEGIN SELECT RAISE(ABORT, 'test checkpoint fence'); END;").unwrap();
    let cache = scratch.path().join("cache");
    std::fs::create_dir_all(cache.join(&id)).unwrap();
    let jail = cache.join("jails").join(&id);
    std::fs::create_dir_all(&jail).unwrap();
    for file in files {
        std::fs::write(jail.join(file), b"").unwrap();
    }
    let service = SandboxManagerService::new_with_config(
        conn,
        crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path()),
        crate::config::SandboxConfig {
            empty_disk_slots: pplx_space_execution_spec::EmptyDiskSlots::new(setting).unwrap(),
            ..Default::default()
        },
    );

    let error = service
        .create_template_base_snapshot(internal_request(CreateTemplateBaseSnapshotRequest {
            sandbox_id: id.clone(),
            vcpu: 1,
            memory_mib: 128,
            cache_partition: None,
        }))
        .await
        .unwrap_err();

    if goes_on {
        assert!(
            error.message().contains("test checkpoint fence"),
            "{error:?}"
        );
    } else {
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
        assert!(error.message().contains(&files.join(", ")), "{error:?}");
    }
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Paused)
    );
}

/// The record is read again after the capture. One lost in between refuses
/// the base snapshot and leaves the sandbox paused.
#[tokio::test]
async fn a_template_lost_record_during_its_capture_refuses_the_base_snapshot() {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use crate::service::tests::service_tests::insert_test_sandbox;
    use pplx_space_accounts::SandboxOwnerKind;
    use pplx_space_node_mgr_client::proto::{CaptureVmStateRequest, CaptureVmStateResponse};

    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Paused);
    // No launch recorded the count of this VM.
    crate::db::forget_launched_empty_disk_slots(&conn, &id).unwrap();
    crate::db::update_user(
        &conn,
        &id,
        SandboxOwnerKind::TemplateManager.reserved_owner().unwrap(),
    )
    .unwrap();
    let sandbox_dir = scratch.path().join("cache").join(&id);
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    let record = sandbox_dir.join("metadata.json");
    let metadata = pplx_space_artifact_model::SandboxArtifactMetadata::new(
        id.parse().unwrap(),
        pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
            pplx_space_cpu_arch::Arch::X86_64,
            vec![],
        ),
        "seed".parse().unwrap(),
        None,
    );
    std::fs::write(&record, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let node = FakeNodeManager::default()
        .unary("CaptureVmState", move |request: CaptureVmStateRequest| {
            let dir = std::path::PathBuf::from(request.storage.unwrap().directory.unwrap());
            for file in ["memory", "vmstate"] {
                std::fs::write(dir.join(file), file).unwrap();
            }
            std::fs::remove_file(&record).unwrap();
            Ok(CaptureVmStateResponse {})
        })
        .serve();
    let service = SandboxManagerService::new_with_config(
        conn,
        crate::service::SandboxManagerServiceOptions {
            node_manager: node.connector(),
            ..crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path())
        },
        crate::config::SandboxConfig {
            empty_disk_slots: pplx_space_execution_spec::EmptyDiskSlots::new(2).unwrap(),
            ..Default::default()
        },
    );

    let error = service
        .create_template_base_snapshot(internal_request(CreateTemplateBaseSnapshotRequest {
            sandbox_id: id.clone(),
            vcpu: 1,
            memory_mib: 128,
            cache_partition: None,
        }))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
    assert!(
        error.message().starts_with(&format!(
            "template base snapshot refused: cannot read the recorded empty disk slots of sandbox {id}: "
        )),
        "{error:?}"
    );
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Paused)
    );
    assert!(
        !sandbox_dir
            .join("template-snapshot-staging/1vcpu-128mib")
            .exists()
    );
}

fn sandbox_state(conn: &crate::db::Connection, id: &str) -> SandboxStatus {
    crate::db::get_sandbox(conn, id).unwrap().unwrap().state
}

fn sandbox_inventory_dirty(conn: &crate::db::Connection, id: &str) -> bool {
    crate::db::list_node_dirty_refs(conn, 1000)
        .unwrap()
        .iter()
        .any(|reference| {
            reference.element_kind == "sandbox_inventory" && reference.element_value == id
        })
}

/// The template base-snapshot completion and its failure rollback hold only
/// the wake lock, which Stop does not take. A Stop that completes while the
/// snapshot is captured or hashed leaves `stopped`, and neither write may
/// revive the row as `paused`.
#[test]
fn template_base_snapshot_writes_leave_a_stop_that_completed_during_capture_stopped() {
    for completion in [true, false] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        crate::service::tests::service_tests::insert_test_sandbox_with_runtime(
            &conn,
            &id,
            SandboxState::Paused,
        );
        begin_template_base_snapshot_state(&conn, &id).unwrap();
        assert_eq!(
            sandbox_state(&conn, &id),
            SandboxStatus::from(SandboxState::Checkpointing)
        );
        crate::db::test_fixtures::state_write_fixtures::stop(&conn, &id);
        assert_eq!(
            sandbox_state(&conn, &id),
            SandboxStatus::from(SandboxState::Stopped)
        );
        let before = crate::db::test_fixtures::database_rows(&conn);
        let db = crate::db::SharedConnection::new(conn);

        if completion {
            let error = complete_template_base_snapshot_state(&db.lock().unwrap(), &id)
                .expect_err("completion must not revive a stopped row");
            assert_eq!(error.code(), tonic::Code::Aborted);
            assert_eq!(
                error.message(),
                "complete template checkpoint: sandbox state write was superseded: sandbox is stopped"
            );
        } else {
            rollback_template_base_snapshot_state(&db, &id);
        }

        assert_eq!(
            crate::db::test_fixtures::database_rows(&db.lock().unwrap()),
            before,
            "completion={completion}"
        );
    }
}

/// Both writes return only a `checkpointing` row to `paused`. Every other row
/// keeps every table unchanged; the completion reports why to its caller. Only
/// the best-effort rollback marks the inventory dirty, and only when it writes.
/// Rows carry a failure reason, a receipt and backdated timestamps, so a write
/// is visible in every column it touches.
#[test]
fn template_base_snapshot_writes_return_only_a_checkpointing_row_to_paused() {
    for state in SandboxStatus::all() {
        let expected_error = match state.unowned() {
            Some(SandboxState::Checkpointing) => None,
            // The generic guards: a stopping or cleanup row is never revived,
            // and a deleting row owns its `delete_row` cleanup.
            Some(SandboxState::Stopping | SandboxState::Deleting) | None => Some(
                "complete template checkpoint: sandbox state write was not applied: \
                 superseded_by_cleanup_episode"
                    .to_string(),
            ),
            Some(SandboxState::Quarantined) => Some(
                "complete template checkpoint: sandbox state write was not applied: \
                 blocked_by_quarantine"
                    .to_string(),
            ),
            Some(
                SandboxState::Creating
                | SandboxState::Created
                | SandboxState::Starting
                | SandboxState::Started
                | SandboxState::Stopped
                | SandboxState::Pausing
                | SandboxState::Paused
                | SandboxState::Resuming
                | SandboxState::Suspending
                | SandboxState::Suspended
                | SandboxState::Restoring
                | SandboxState::Failed,
            ) => Some(format!(
                "complete template checkpoint: sandbox state write was superseded: sandbox is {state}"
            )),
        };
        for completion in [true, false] {
            let conn = crate::db::test_conn();
            let id = SandboxId::new().to_string();
            crate::service::tests::service_tests::insert_test_sandbox_with_runtime(
                &conn, &id, state,
            );
            assert_eq!(
                crate::db::get_sandbox(&conn, &id).unwrap().unwrap().state,
                state
            );
            crate::db::test_fixtures::state_write_fixtures::decorate(
                &conn,
                &id,
                SandboxState::Started,
            );
            let before = crate::db::test_fixtures::database_rows(&conn);
            let db = crate::db::SharedConnection::new(conn);

            let result = if completion {
                complete_template_base_snapshot_state(&db.lock().unwrap(), &id)
            } else {
                rollback_template_base_snapshot_state(&db, &id);
                Ok(())
            };

            let conn = db.lock().unwrap();
            match &expected_error {
                None => {
                    result.unwrap();
                    assert_eq!(
                        sandbox_state(&conn, &id),
                        SandboxStatus::from(SandboxState::Paused)
                    );
                    assert_eq!(
                        sandbox_inventory_dirty(&conn, &id),
                        !completion,
                        "completion={completion}"
                    );
                }
                Some(message) => {
                    if completion {
                        let error = result.expect_err("refused completion must fail");
                        assert_eq!(error.code(), tonic::Code::Aborted, "{state}");
                        assert_eq!(error.message(), message, "{state}");
                    }
                    assert_eq!(
                        crate::db::test_fixtures::database_rows(&conn),
                        before,
                        "{state}, completion={completion}"
                    );
                }
            }
        }
    }
}

/// Template base-snapshot admission reads `paused` and writes `checkpointing`
/// under the same connection guard, so it writes only over a `paused` row.
/// Every other row keeps every table unchanged and reports why.
#[test]
fn template_base_snapshot_admission_writes_only_over_a_paused_row() {
    for state in SandboxStatus::all() {
        let expected_error = match state.unowned() {
            Some(SandboxState::Paused) => None,
            // The generic guards: a stopping or cleanup row is never revived,
            // and a deleting row owns its `delete_row` cleanup.
            Some(SandboxState::Stopping | SandboxState::Deleting) | None => Some(
                "begin template checkpoint: sandbox state write was not applied: \
                 superseded_by_cleanup_episode"
                    .to_string(),
            ),
            Some(SandboxState::Quarantined) => Some(
                "begin template checkpoint: sandbox state write was not applied: \
                 blocked_by_quarantine"
                    .to_string(),
            ),
            Some(
                SandboxState::Creating
                | SandboxState::Created
                | SandboxState::Starting
                | SandboxState::Started
                | SandboxState::Stopped
                | SandboxState::Pausing
                | SandboxState::Resuming
                | SandboxState::Checkpointing
                | SandboxState::Suspending
                | SandboxState::Suspended
                | SandboxState::Restoring
                | SandboxState::Failed,
            ) => Some(format!(
                "begin template checkpoint: sandbox state write was superseded: sandbox is {state}"
            )),
        };
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        crate::service::tests::service_tests::insert_test_sandbox_with_runtime(&conn, &id, state);
        assert_eq!(
            crate::db::get_sandbox(&conn, &id).unwrap().unwrap().state,
            state
        );
        let before = crate::db::test_fixtures::database_rows(&conn);

        let result = begin_template_base_snapshot_state(&conn, &id);

        match expected_error {
            None => {
                result.unwrap();
                assert_eq!(
                    sandbox_state(&conn, &id),
                    SandboxStatus::from(SandboxState::Checkpointing)
                );
            }
            Some(message) => {
                let error = result.expect_err("a refused admission must fail");
                assert_eq!(error.code(), tonic::Code::Aborted, "{state}");
                assert_eq!(error.message(), message, "{state}");
                assert_eq!(
                    crate::db::test_fixtures::database_rows(&conn),
                    before,
                    "{state}"
                );
            }
        }
    }
}

#[test]
fn cleanup_owner_names_the_cleanup_and_nothing_else() {
    for status in SandboxStatus::all() {
        let expected = match status.cleanup() {
            None => crate::proto::SandboxCleanupState::Unspecified,
            Some(CleanupState::Required) => crate::proto::SandboxCleanupState::Required,
            Some(CleanupState::Failed) => crate::proto::SandboxCleanupState::Failed,
        };
        assert_eq!(cleanup_owner(status), expected, "{status}");
    }
}

/// A count over the limit, in the database or in the record, refuses a base
/// snapshot by name before node-manager is reached, and a stop still ends the
/// sandbox.
#[tokio::test]
async fn a_count_over_the_limit_refuses_a_base_snapshot_and_not_a_stop() {
    use crate::service::tests::service_tests::insert_test_sandbox;
    use pplx_space_accounts::SandboxOwnerKind;
    use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
    use pplx_space_sbx_mgr_client::proto::StopRequest;

    for (in_database, said) in [
        (true, "launch count in the database"),
        (false, "count that no node can have: 200"),
    ] {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Paused);
        let count = if in_database { 200 } else { 0 };
        conn.execute(
            &format!("UPDATE sandboxes SET launched_empty_disk_slots = {count}"),
            [],
        )
        .unwrap();
        crate::db::update_user(
            &conn,
            &id,
            SandboxOwnerKind::TemplateManager.reserved_owner().unwrap(),
        )
        .unwrap();
        let sandbox_dir = scratch.path().join("cache").join(&id);
        std::fs::create_dir_all(&sandbox_dir).unwrap();
        std::fs::create_dir_all(scratch.path().join("cache/jails").join(&id)).unwrap();
        if !in_database {
            std::fs::write(
                sandbox_dir.join("metadata.json"),
                r#"{"empty_disk_slots":200}"#,
            )
            .unwrap();
        }
        let node = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary("CleanupSandbox", |_: CleanupSandboxRequest| {
                Ok(CleanupSandboxResponse::default())
            })
            .serve();
        let service = SandboxManagerService::new_with_config(
            conn,
            crate::service::SandboxManagerServiceOptions {
                node_manager: node.connector(),
                ..crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path())
            },
            crate::config::SandboxConfig {
                empty_disk_slots: pplx_space_execution_spec::EmptyDiskSlots::new(2).unwrap(),
                ..Default::default()
            },
        );

        let error = service
            .create_template_base_snapshot(internal_request(CreateTemplateBaseSnapshotRequest {
                sandbox_id: id.clone(),
                vcpu: 1,
                memory_mib: 128,
                cache_partition: None,
            }))
            .await
            .unwrap_err();

        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
        for part in ["template base snapshot refused", said] {
            assert!(error.message().contains(part), "{error:?}");
        }
        assert_eq!(node.calls(), Vec::<String>::new(), "{said}");

        // A stop looks for a runtime to end.
        std::fs::create_dir_all(scratch.path().join(&id)).unwrap();
        std::os::unix::fs::symlink(scratch.path(), scratch.path().join(&id).join("fc.pid"))
            .unwrap();
        service
            .stop(internal_request(StopRequest {
                sandbox_id: id.clone(),
                template_filter: None,
                blocking: true,
                immediate_kill: false,
            }))
            .await
            .unwrap();
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            SandboxStatus::from(SandboxState::Stopped),
            "{said}"
        );
    }
}
