//! Which execution generation a backup registration carries, so the cluster's
//! fence can refuse a superseded runtime's capture however it's requested.

use super::*;

/// Only this execution's own capture is fenced. A suspended row the teardown
/// merely binds registers its own attempt unfenced, since a refusal there
/// could only strand the pod.
#[test]
fn only_a_captured_teardown_artifact_carries_its_generation() {
    let artifact = crate::db::LocalArtifactRow {
        local_artifact_id: LocalArtifactId::new(),
        sandbox_id: SandboxId::new().to_string(),
        artifact_kind: ArtifactKind::Full,
        artifact_origin: ArtifactOrigin::Suspend,
        snapshot_name: None,
        local_path: "/var/lib/space/sandboxes/s/suspend".to_string(),
    };
    let backup = |origin| TeardownSuspendBackup {
        execution_generation: generation(GENERATION),
        artifact: &artifact,
        format: SuspendSnapshotFormat::Full,
        origin,
    };
    assert_eq!(
        backup(super::super::TeardownBackupOrigin::Captured).registration_generation(),
        Some(generation(GENERATION))
    );
    assert_eq!(
        backup(super::super::TeardownBackupOrigin::PreviouslySuspended).registration_generation(),
        None
    );
}

/// A node-local suspend registers under the Kubernetes execution its runtime
/// belongs to, so an orphaned restore pod's VM can't publish by idling into
/// auto-suspend. An older route identity that names its runtime only by pod
/// UID is Kubernetes too. A runtime with no Kubernetes execution registers
/// unfenced, even when its route identity carries a generation.
#[test]
fn node_local_suspend_registers_under_its_kubernetes_execution() {
    let conn = crate::db::test_conn();
    let k8s_sandbox = SandboxId::new();
    insert_stranded_teardown_suspend_sandbox(&conn, k8s_sandbox, generation(GENERATION));
    let row = crate::db::get_sandbox(&conn, &k8s_sandbox.to_string())
        .unwrap()
        .unwrap();
    assert_eq!(
        super::super::node_local_registration_generation(&row),
        Some(generation(GENERATION))
    );

    let mut pod_uid_only = row.clone();
    pod_uid_only.space_api_route_identity.substrate_kind = None;
    assert!(pod_uid_only.space_api_route_identity.pod_uid.is_some());
    assert_eq!(
        super::super::node_local_registration_generation(&pod_uid_only),
        Some(generation(GENERATION))
    );

    let mut space_runtime = row.clone();
    space_runtime.space_api_route_identity.substrate_kind =
        Some(pplx_space_node_model::NodeManagedBy::Space);
    assert!(space_runtime.space_api_route_identity.pod_uid.is_some());
    assert_eq!(
        super::super::node_local_registration_generation(&space_runtime),
        None
    );

    let unrouted = SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(
        &conn,
        &unrouted,
        SandboxState::Started,
    );
    let row = crate::db::get_sandbox(&conn, &unrouted).unwrap().unwrap();
    assert_eq!(super::super::node_local_registration_generation(&row), None);
}

async fn wake_live_rollback(service: &SandboxManagerService, sandbox_id: String) {
    service
        .wake_with_start_config(
            sandbox_id,
            Some(Duration::from_millis(20)),
            crate::service::activation_support::WakeStartConfig {
                target_state: SandboxState::Paused,
                ..Default::default()
            },
            true,
            None,
        )
        .await
        .expect("live rollback must remain wakeable");
}

/// The node-local suspend path end to end, up to the runtime it keeps: the
/// upload it persists carries the sandbox's Kubernetes execution generation
/// as the capture's own,
/// the cluster's refusal of that generation comes back as a backup-fence
/// failure, and that failure rolls back to a wakeable paused VM while retaining
/// the newly published capture instead of its retired predecessor.
#[rstest::rstest]
#[case::superseded(None, false, false)]
#[case::default_off(None, true, false)]
#[case::unmarked(Some::<fn() -> tonic::Status>(|| tonic::Status::failed_precondition("retired")), false, false)]
#[case::missing(Some::<fn() -> tonic::Status>(|| tonic::Status::not_found("retired")), false, false)]
#[case::transient_then_ready(Some::<fn() -> tonic::Status>(|| tonic::Status::unavailable("retired")), false, true)]
#[case::other_execution(Some::<fn() -> tonic::Status>(|| pplx_space_node_api_client::cluster::backup_execution_superseded_status(
    "retired", generation(GENERATION + 1)
)), false, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_local_suspend_retains_the_published_capture_on_live_rollback(
    #[case] begin_refusal: Option<fn() -> tonic::Status>,
    #[case] disabled: bool,
    #[case] artifact_backed: bool,
) {
    let cluster = RetiringClusterApi {
        begin_refusal,
        artifact_backed,
        ..RETIRING
    };
    with_cluster_api(cluster, async || {
        use crate::service::suspend_snapshot_publication as publication;
        use crate::service::tests::service_tests::{insert_test_sandbox, runtime_fields};
        let snapshot_root = tempfile::tempdir().unwrap();
        let db_path = snapshot_root.path().join("sandbox.db");
        crate::db::create_test_schema_on_disk(&db_path);
        let conn = crate::db::Connection::open_at(&db_path).unwrap();
        let sandbox_id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &sandbox_id, SandboxState::Paused);
        let mut fields = runtime_fields(generation(GENERATION), 7);
        fields.space_api_route_identity.substrate_kind =
            Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
        crate::db::update_runtime_fields(&conn, sandbox_id.parse().unwrap(), fields).unwrap();
        let mut service = service_with_runtime_probe(conn, true);
        service.drain_retain_paused_capture = !disabled;
        let sandbox = service.lookup_sandbox(&sandbox_id).unwrap();
        let local_artifact_id = LocalArtifactId::new();
        let dir = snapshot_root.path().join(&sandbox_id);
        let snapshot_dir = publication::canonical_suspend_snapshot_dir(&dir);
        let staging = publication::suspend_snapshot_staging_dir(&dir, local_artifact_id);
        publication::write_full_suspend_artifact(
            &staging,
            &sandbox_id,
            local_artifact_id,
            b"node-local-capture",
        );

        assert!(
            crate::db::begin_suspend(&service.db.lock().unwrap(), &sandbox_id, local_artifact_id)
                .unwrap()
        );
        publication::publish_recorded_suspend_snapshot_dir(
            &staging,
            &snapshot_dir,
            local_artifact_id,
            service.node_local_capture_generation(&sandbox),
            &Default::default(),
        )
        .unwrap();
        let refused = service
            .prepare_node_local_suspend_cleanup(
                &sandbox,
                local_artifact_id,
                snapshot_dir.to_str().unwrap(),
                SuspendSnapshotFormat::Full,
                0,
            )
            .await
            .expect_err("the cluster refuses this registration");
        let superseded = (!disabled && begin_refusal.is_none()).then_some(generation(GENERATION));
        assert_eq!(
            super::super::teardown_suspend::teardown_backup_drive_verdict(&refused),
            superseded.map(RegistrationProbe::Superseded)
        );
        assert_eq!(
            crate::capture_record::superseded_generation(&snapshot_dir, local_artifact_id).unwrap(),
            superseded
        );
        assert_eq!(refused.code(), tonic::Code::Internal);
        assert!(
            refused
                .metadata()
                .contains_key(super::super::AUTO_LIFECYCLE_SUSPEND_BACKUP_FENCE_FAILED_METADATA),
            "the idle scheduler needs the backup-fence classification: {refused:?}"
        );
        let job =
            crate::db::read::local_artifact_upload(&service.db.lock().unwrap(), local_artifact_id)
                .unwrap()
                .filter(|upload| upload.subject_id.as_deref() == Some(sandbox_id.as_str()))
                .expect("the suspend persists the sandbox's upload of its capture");
        let payload = job
            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
            .unwrap();
        assert_eq!(payload.execution_generation, Some(generation(GENERATION)));
        assert!(payload.execution_generation_names_capture);

        let row = service.lookup_sandbox(&sandbox_id).unwrap();
        assert_eq!(
            row.state,
            crate::state::SandboxStatus::from(SandboxState::Paused)
        );
        assert_eq!(row.pid, Some(std::process::id()));
        assert_eq!(
            row.space_api_route_identity.execution_generation,
            Some(generation(GENERATION))
        );
        assert_eq!(row.current_local_artifact_id, Some(local_artifact_id));
        assert_eq!(payload.meta.local_artifact_id, Some(local_artifact_id));
        assert!(!begun_attempts().is_empty());
        if disabled {
            assert_eq!(
                crate::capture_record::read(&snapshot_dir, local_artifact_id).unwrap(),
                None
            );
            service.assert_drain_would_suspend();
            Box::pin(wake_live_rollback(&service, sandbox_id)).await;
            drain(&service).await;
            return;
        }
        if superseded.is_some() {
            service
                .assert_drain_retains_capture(&sandbox_id, local_artifact_id, 1)
                .await;
        } else if !artifact_backed {
            // A legacy pin without capture-time evidence remains lookup-only
            // even after the job which carried its fence has been pruned.
            std::fs::remove_file(snapshot_dir.join(crate::capture_record::CAPTURE_RECORD_FILENAME))
                .unwrap();
        }
        // Drop the process-local drain history and let normal job retention
        // remove even the failed attempt. Only the row and bytes survive.
        drain(&service).await;
        // The foreground handoff and the worker can both send Begin for the
        // same job. Snapshot the request log only once both have finished.
        assert!(
            service
                .snapshot_upload_worker
                .yield_for_restart(Duration::from_secs(5))
                .await
        );
        let attempts = begun_attempts();
        assert!(attempts.iter().all(|id| id == &payload.snapshot_id));
        assert!(admitted_registrations().is_empty());
        drop(service);
        let db = crate::db::Connection::open_at(&db_path).unwrap();
        pplx_space_common_jobs::db::fail_job_permanent(db.raw(), &job.job_id, "refused", None)
            .unwrap();
        crate::db::test_fixtures::aged::job_completed_in_2000(&db, &job.job_id.to_string());
        let day = Duration::from_secs(86400);
        assert_eq!(
            pplx_space_common_jobs::db::prune_terminal_jobs(db.raw(), day, day).unwrap(),
            1
        );
        let mut service = service_with_runtime_probe(db, true);
        service.drain_retain_paused_capture = false;
        service.assert_drain_would_suspend();
        let artifact = service
            .local_artifacts
            .get(local_artifact_id)
            .unwrap()
            .unwrap();
        service.drain_retain_paused_capture = true;
        if artifact_backed {
            // A concurrent owner finished the exact attempt after transport
            // loss. Location is still NotFound on this former host.
            service.assert_exact_ready_pin_progresses().await;
        } else {
            service
                .assert_drain_retains_capture(&sandbox_id, local_artifact_id, 2)
                .await;
            // A new activation may still have the old pin. Neither the
            // new route nor pruning the old upload may relabel those bytes.
            let mut next = runtime_fields(generation(GENERATION + 1), 8);
            next.space_api_route_identity.substrate_kind =
                Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
            crate::db::update_runtime_fields(
                &service.db.lock().unwrap(),
                sandbox_id.parse().unwrap(),
                next,
            )
            .unwrap();
            service
                .assert_drain_retains_capture(&sandbox_id, local_artifact_id, 3)
                .await;
            let successor = service.lookup_sandbox(&sandbox_id).unwrap();
            assert_eq!(
                successor.space_api_route_identity.execution_generation,
                Some(generation(GENERATION + 1))
            );
            if superseded.is_some() {
                service.drain_retain_paused_capture = false;
                assert_eq!(
                    service
                        .capture_execution_generation(&successor, &artifact, None)
                        .unwrap(),
                    superseded
                );
                service.drain_retain_paused_capture = true;
            } else {
                service
                    .capture_execution_generation(&successor, &artifact, None)
                    .unwrap_err();
            }
        }
        assert_eq!(
            std::fs::read(snapshot_dir.join("memory")).unwrap(),
            b"node-local-capture"
        );
        assert!(
            crate::db::read::local_artifact_upload(&service.db.lock().unwrap(), local_artifact_id)
                .unwrap()
                .is_none()
        );
        assert_eq!(begun_attempts(), attempts);
        Box::pin(wake_live_rollback(&service, sandbox_id)).await;
        drain(&service).await;
    })
    .await;
}

/// Cleanup owns failed handoff retries; an inventory report alone cannot
/// restart them. Persisted transfers allow release even during a later outage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn suspend_cleanup_requires_handoff_and_retries_the_same_artifact() {
    with_cluster_api(
        RetiringClusterApi {
            unavailable: true,
            ..RETIRING
        },
        async || {
            use crate::db::{CleanupCompletion, cleanup_jobs::CleanupOutcome};
            use crate::service::cleanup::SynchronousCleanupRequest;
            use crate::service::tests::service_tests::{insert_test_sandbox, runtime_fields};
            for case in [
                "malformed_sidecar_handoff",
                "expired_concurrent_handoff",
                "expired_legacy_handoff",
                "expired_legacy_pending",
                "expired_legacy_wrong_artifact_handoff",
                "expired_legacy_missing_metadata_handoff",
                "expired_wrong_generation_handoff",
                "crosses_deadline",
                "restore_retirement",
                "new",
                "pending",
                "terminal",
                "expired",
                "expired_handoff",
            ] {
                let restore_retirement = case == "restore_retirement";
                let already_submitted = case != "new";
                let terminal = case == "terminal";
                let expired = case.starts_with("expired");
                let crosses_deadline = case == "crosses_deadline";
                let conn = crate::db::test_conn();
                let id = SandboxId::new();
                let subject = id.to_string();
                insert_test_sandbox(&conn, &subject, SandboxState::Suspending);
                let mut fields = runtime_fields(generation(GENERATION), 7);
                fields.space_api_route_identity.substrate_kind =
                    Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
                crate::db::update_runtime_fields(&conn, id, fields).unwrap();
                let artifact = LocalArtifactId::new();
                let scratch = tempfile::tempdir().unwrap();
                let path = scratch.path().join("snapshot");
                crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
                    &path,
                    &subject,
                    artifact,
                    b"restorable-capture",
                );
                if case == "malformed_sidecar_handoff" {
                    std::fs::write(
                        path.join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME),
                        b"malformed",
                    )
                    .unwrap();
                }
                crate::db::pin_suspended_artifact_for_cleanup(
                    &conn,
                    &subject,
                    artifact,
                    path.to_str().unwrap(),
                )
                .unwrap();
                if restore_retirement {
                    // A published predecessor belongs to an older execution. Restore
                    // retirement persists MarkSuspended as stopping, not suspending.
                    crate::db::complete_row_intent_cleanup(
                        &conn,
                        &subject,
                        CleanupCompletion::MarkSuspended,
                        Some((artifact, path.to_str().unwrap())),
                    )
                    .unwrap();
                    assert!(matches!(
                        crate::db::update_state_from_states(
                            &conn,
                            &subject,
                            crate::db::StateSet::of(&[SandboxState::Suspended]),
                            SandboxState::Restoring
                        )
                        .unwrap(),
                        crate::db::StateWriteOutcome::Applied { .. }
                    ));
                    let mut fields = runtime_fields(generation(GENERATION), 7);
                    fields.space_api_route_identity.substrate_kind =
                        Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
                    crate::db::update_runtime_fields(&conn, id, fields).unwrap();
                    crate::db::mark_cleanup_required(
                        &conn,
                        &subject,
                        true,
                        CleanupCompletion::MarkSuspended,
                        "retire incomplete restore",
                    )
                    .unwrap();
                }
                let mut payload = bound_upload_payload(artifact);
                payload.meta.local_artifact_id = Some(artifact);
                payload.meta.sandbox_id = subject.clone();
                payload.job_ids.clear();
                if case.starts_with("expired_legacy") {
                    payload.execution_generation = None;
                } else if case == "expired_wrong_generation_handoff" || restore_retirement {
                    payload.execution_generation = Some(generation(GENERATION + 1));
                }
                if case == "expired_legacy_wrong_artifact_handoff" {
                    payload.meta.local_artifact_id = Some(LocalArtifactId::new());
                }
                if case == "expired_legacy_missing_metadata_handoff" {
                    payload.includes_metadata_job = false;
                }
                if case.ends_with("_handoff") && case != "expired_concurrent_handoff" {
                    payload.job_ids = vec![JobId::new()];
                }
                if already_submitted {
                    let upload = insert_upload_job(
                        &conn,
                        &subject,
                        artifact,
                        &serde_json::to_string(&payload).unwrap(),
                    );
                    if terminal {
                        pplx_space_common_jobs::db::fail_job_permanent(
                            conn.raw(),
                            &upload,
                            "synthetic terminal handoff failure",
                            None,
                        )
                        .unwrap();
                    }
                }
                let service = service_with_runtime_probe(conn, true);
                let row = service.lookup_sandbox(&subject).unwrap();
                let work = crate::db::cleanup_jobs::CleanupWork {
                    retired_pod: None,
                    version: 1,
                    sandbox_id: id,
                    uuid8: row.uuid8.clone(),
                    execution_generation: row.space_api_route_identity.execution_generation,
                    cleanup_id: None,
                    completion: CleanupCompletion::MarkSuspended,
                    keep_filesystem: true,
                    immediate_kill: true,
                    guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                    published_artifact: None,
                };
                let cleanup_job = {
                    let db = service.db.lock().unwrap();
                    let job = crate::db::cleanup_jobs::persist(&db, work.clone()).unwrap();
                    if expired {
                        crate::db::test_fixtures::aged::job_created_16_minutes_ago(
                            &db,
                            &job.to_string(),
                        );
                    }
                    // Rediscovery joins the same obligation and preserves its clock.
                    assert_eq!(
                        crate::db::cleanup_jobs::persist(&db, work.clone()).unwrap(),
                        job
                    );
                    job
                };
                let pending_wake = service
                    .wake_with_start_config(subject.clone(), None, Default::default(), false, None)
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(
                    pending_wake.transition,
                    crate::proto::WakeTransition::Wait as i32
                );
                let waiting = service
                    .wake_with_start_config(
                        subject.clone(),
                        Some(Duration::from_millis(20)),
                        Default::default(),
                        true,
                        None,
                    )
                    .await
                    .expect_err("blocking wake must honor its budget during handoff");
                assert_eq!(waiting.code(), tonic::Code::DeadlineExceeded);
                for step in 0..if terminal
                    || expired
                    || case == "malformed_sidecar_handoff"
                    || restore_retirement
                    || crosses_deadline
                {
                    1
                } else {
                    2
                } {
                    let concurrent_handoff = case == "expired_concurrent_handoff";
                    let handed_off = step == 1
                        || case == "malformed_sidecar_handoff"
                        || case == "expired_handoff"
                        || case == "expired_legacy_handoff"
                        || concurrent_handoff;
                    assert!(
                        crate::db::cleanup_jobs::mark_running(
                            &service.db.lock().unwrap(),
                            &cleanup_job
                        )
                        .unwrap()
                    );
                    if concurrent_handoff {
                        service
                            .enqueue_node_local_suspend_backup(
                                &row,
                                artifact,
                                path.to_str().unwrap(),
                                Some(SuspendSnapshotFormat::Full),
                                0,
                            )
                            .await
                            .expect_err("the foreground attempt observes the outage");
                    }
                    if handed_off {
                        // Model the durable upload worker completing its handoff between
                        // cleanup attempts, without making the control plane available.
                        let upload = service
                            .snapshot_upload_worker
                            .find_job_by_dedup_key(
                                crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                                &crate::snapshot_upload_jobs::artifact_backup_dedup_key(artifact),
                            )
                            .unwrap()
                            .expect("cleanup must persist or join an upload");
                        let mut payload = upload
                            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                            .unwrap();
                        assert_eq!(payload.meta.local_artifact_id, Some(artifact));
                        payload.job_ids = vec![JobId::new()];
                        crate::snapshot_upload_jobs::persist_submitted_transfer_ids(
                            &service.db,
                            &upload.job_id,
                            &payload,
                        )
                        .unwrap();
                    }
                    if concurrent_handoff {
                        // The worker persists success after the failed foreground read,
                        // before the expired attempt decides whether to quarantine.
                        let settled = service
                            .settle_failed_suspend_handoff(
                                &row,
                                artifact,
                                Some(&cleanup_job),
                                "expired foreground handoff",
                            )
                            .unwrap();
                        assert!(
                            settled.is_none(),
                            "a concurrently persisted handoff must continue cleanup"
                        );
                    }
                    let fence = match service.try_cleanup_fence(&subject) {
                        crate::service::cleanup_support::CleanupLockTryResult::Acquired(fence) => {
                            fence
                        }
                        _ => panic!("test owns cleanup"),
                    };
                    let admission = crate::service::cleanup::CleanupAdmission::Persisted {
                        sandbox_id: id,
                        expected_execution_generation: row
                            .space_api_route_identity
                            .execution_generation,
                        dispatch_job_id: Some(cleanup_job),
                        auto_lifecycle_delete_receipt: None,
                        fence,
                    };
                    let dispatched = std::sync::atomic::AtomicBool::new(false);
                    let result = if crosses_deadline {
                        let created = crate::db::read::cleanup_job_created_at(
                            &service.db.lock().unwrap(),
                            &cleanup_job,
                        )
                        .unwrap()
                        .unwrap()
                        .get();
                        let sampled = std::sync::atomic::AtomicBool::new(false);
                        service
                            .ensure_suspend_backup_before_cleanup(
                                &subject,
                                None,
                                Some(&cleanup_job),
                                || {
                                    let age = if sampled
                                        .swap(true, std::sync::atomic::Ordering::SeqCst)
                                    {
                                        900
                                    } else {
                                        899
                                    };
                                    jiff::Timestamp::from_second(created + age).unwrap()
                                },
                            )
                            .await
                            .map(|outcome| {
                                outcome.expect("failed handoff crossing its deadline must settle")
                            })
                    } else {
                        service
                            .run_cleanup_to_completion_with_node_dispatch_and_admission(
                                SynchronousCleanupRequest {
                                    sandbox_id: &subject,
                                    uuid8: row.uuid8.as_str(),
                                    keep_filesystem: true,
                                    context: "suspend handoff retry",
                                    completion: CleanupCompletion::MarkSuspended,
                                    published_artifact: None,
                                    immediate_kill: true,
                                    guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                                },
                                Some(admission),
                                None,
                                || async { Ok(()) },
                                |_| async {
                                    dispatched.store(true, std::sync::atomic::Ordering::SeqCst);
                                    Ok(())
                                },
                            )
                            .await
                    };
                    assert_eq!(
                        dispatched.load(std::sync::atomic::Ordering::SeqCst),
                        handed_off || restore_retirement,
                        "{case}"
                    );
                    service
                        .record_cleanup_attempt(&cleanup_job, &result)
                        .await
                        .unwrap();
                    if terminal || crosses_deadline || (expired && !handed_off) {
                        assert!(matches!(result.unwrap(), CleanupOutcome::Quarantined(_)));
                        let row = service.lookup_sandbox(&subject).unwrap();
                        assert_eq!(row.state, SandboxState::Quarantined.into());
                        assert_eq!(row.current_local_artifact_id, Some(artifact));
                        assert_eq!(row.cleanup_completion, None);
                        for blocking in [false, true] {
                            let refused = service
                                .wake_with_start_config(
                                    subject.clone(),
                                    Some(Duration::from_millis(20)),
                                    Default::default(),
                                    blocking,
                                    None,
                                )
                                .await
                                .expect_err(
                                    "terminal handoff must refuse wake instead of waiting forever",
                                );
                            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
                        }
                    } else if handed_off || restore_retirement {
                        assert_eq!(result.unwrap(), CleanupOutcome::Applied);
                    } else {
                        result.expect_err("unpersisted handoff must retain the cleanup obligation");
                        assert_eq!(
                            service
                                .lookup_sandbox(&subject)
                                .unwrap()
                                .current_local_artifact_id,
                            Some(artifact)
                        );
                    }
                    assert!(path.exists());
                }
                drain(&service).await;
            }
        },
    )
    .await;
}

/// Re-requesting a refused capture's backup by its artifact id, as node-drain
/// promotion does, starts a fresh attempt under the generation of the
/// execution that captured it, so the control plane refuses it again rather
/// than registering it unfenced. The capture recorded that generation in its
/// record, so it holds after the job store prunes the refused upload and
/// the teardown that staged it is no longer running; a capture staged before
/// the record existed takes it from that upload.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backup_rerequested_by_artifact_keeps_its_execution_generation() {
    with_cluster_api(
        RetiringClusterApi {
            placed: true,
            ..RETIRING
        },
        async || {
            for (recorded, upload_retained) in [(true, false), (false, true)] {
                let refused = refused_teardown_with(|staged| {
                    serde_json::to_string(&bound_upload_payload(staged)).unwrap()
                })
                .await;
                let service = &refused.service;
                let sandbox_id = refused.sandbox_id.to_string();
                let snapshot_root = tempfile::tempdir().unwrap();
                stage_refused_capture(
                    &refused,
                    &snapshot_root.path().join("suspend"),
                    recorded,
                    upload_retained,
                );
                {
                    let db = service.db.lock().unwrap();
                    // The teardown failed and waits for its next drive, so the
                    // running-teardown fallback can't supply the generation.
                    let teardown_job = crate::db::read::sandbox_view(&db, &sandbox_id)
                        .teardown()
                        .latest()
                        .unwrap()
                        .unwrap()
                        .job_id;
                        pplx_space_common_jobs::db::fail_job_permanent(
                            db.raw(),
                            &teardown_job,
                            "teardown backup refused",
                            None,
                        )
                        .unwrap();
                }

                let error = service
                    .enqueue_artifact_backup(internal_request(
                        crate::proto::EnqueueArtifactBackupRequest {
                            sandbox_id: sandbox_id.clone(),
                            expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                            source: Some(
                                crate::proto::enqueue_artifact_backup_request::Source::LocalArtifactId(
                                    refused.staged.to_string(),
                                ),
                            ),
                        },
                    ))
                    .await
                    .expect_err("the cluster refuses the retired execution's capture again");
                assert_eq!(
                    pplx_space_node_api_client::cluster::backup_execution_superseded_generation(
                        &error
                    ),
                    Some(generation(GENERATION)),
                    "recorded {recorded}, upload retained {upload_retained}: the caller must see \
                     the superseded verdict: {error}"
                );
                let latest = service
                    .snapshot_upload_worker
                    .find_job_by_dedup_key(
                        crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                        &refused.staged.to_string(),
                    )
                    .unwrap()
                    .unwrap();
                let payload = latest
                    .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                    .unwrap();
                assert_ne!(
                    payload.snapshot_id,
                    bound_upload_payload(refused.staged).snapshot_id,
                    "the re-request must start a fresh attempt: {error}"
                );
                assert_eq!(payload.execution_generation, Some(generation(GENERATION)));
                drain(service).await;
            }
        },
    )
    .await;
}

/// Eviction's re-upload of a suspended row's unproven artifact registers a
/// refused teardown capture under the generation that captured it. A restart
/// can mark the row `suspended` with that capture still pinned, and a
/// re-upload naming no generation would register it unfenced. The generation
/// comes from the capture's record or, before the record existed, from the
/// refused upload; an unrecorded artifact with no earlier upload belongs to a
/// node-local suspend and still re-uploads unfenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_reupload_of_a_refused_capture_keeps_its_execution_generation() {
    with_cluster_api(
        RetiringClusterApi {
            placed: true,
            ..RETIRING
        },
        async || {
            // The re-upload orders captures by its generation only when the
            // capture's record names it or the earlier upload did.
            for (recorded, upload_retained, upload_names_capture, carried, names_capture) in [
                (true, false, false, Some(generation(GENERATION)), true),
                (false, true, false, Some(generation(GENERATION)), false),
                (false, true, true, Some(generation(GENERATION)), true),
                (false, false, false, None, false),
            ] {
                let refused = refused_teardown_with(|staged| {
                    let mut payload = bound_upload_payload(staged);
                    payload.execution_generation_names_capture = upload_names_capture;
                    serde_json::to_string(&payload).unwrap()
                })
                .await;
                let service = &refused.service;
                let sandbox_id = refused.sandbox_id.to_string();
                stage_refused_capture(
                    &refused,
                    &crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
                        &service.cache_root().join(&sandbox_id),
                    ),
                    recorded,
                    upload_retained,
                );
                // Startup recovery marked the row suspended with the capture
                // still pinned.
                mark_suspended_by_startup_recovery(&service.db.lock().unwrap(), &sandbox_id);

                let job_id = service
                    .reupload_legacy_sandbox_for_eviction(&sandbox_id)
                    .await
                    .unwrap_or_else(|error| {
                        panic!(
                            "recorded {recorded}, upload retained {upload_retained}: the \
                             re-upload must be queued: {error}"
                        )
                    });
                let payload = service
                    .snapshot_upload_worker
                    .get_job(&job_id)
                    .unwrap()
                    .unwrap()
                    .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                    .unwrap();
                assert_eq!(
                    payload.meta.local_artifact_id,
                    Some(refused.staged),
                    "the re-upload must back up the pinned capture"
                );
                assert_eq!(
                    payload.execution_generation, carried,
                    "recorded {recorded}, upload retained {upload_retained}"
                );
                assert_eq!(
                    payload.execution_generation_names_capture, names_capture,
                    "recorded {recorded}, upload retained {upload_retained}, earlier upload \
                     names its capture {upload_names_capture}"
                );
                drain(service).await;
            }
        },
    )
    .await;
}

/// A teardown's own capture on a row startup recovery marked `suspended`
/// never registers unfenced. Every new attempt the drive starts registers
/// under the teardown's generation whenever the capture's record or its
/// earlier upload names that generation: after a retriable failure, and after
/// the refused upload is pruned. The control plane, which superseded the
/// generation, refuses it each time. A capture with no such evidence, as an
/// earlier node-local suspend's has, still registers unfenced. The attempt
/// marks the generation as the capture's own only when the record names it or
/// the earlier upload marked it so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_suspended_teardown_capture_never_registers_unfenced() {
    with_cluster_api(RETIRING, async || {
        for (recorded, upload_retained, upload_names_capture, fenced, names_capture) in [
            (true, false, false, true, true),
            (false, true, false, true, false),
            (false, true, true, true, true),
            (false, false, false, false, false),
        ] {
            let refused = refused_teardown_with(|staged| {
                let mut payload = bound_upload_payload(staged);
                payload.execution_generation_names_capture = upload_names_capture;
                serde_json::to_string(&payload).unwrap()
            })
            .await;
            let service = &refused.service;
            let sandbox_id = refused.sandbox_id.to_string();
            let snapshot_dir =
                crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
                    &service.cache_root().join(&sandbox_id),
                );
            stage_refused_capture(&refused, &snapshot_dir, recorded, upload_retained);
            {
                let db = service.db.lock().unwrap();
                // Startup recovery marked the row suspended with the capture
                // still pinned, and its teardown still running.
                mark_suspended_by_startup_recovery(&db, &sandbox_id);
                // A retained upload that failed retriably gets a new attempt.
                if let Some(upload) =
                    crate::db::read::local_artifact_upload(&db, refused.staged).unwrap()
                {
                    pplx_space_common_jobs::db::fail_job_retriable_exhausted(
                        db.raw(),
                        &upload.job_id,
                        upload.error.as_deref().unwrap_or_default(),
                    )
                    .unwrap();
                }
            }
            let row = crate::db::get_sandbox(&service.db.lock().unwrap(), &sandbox_id)
                .unwrap()
                .unwrap();
            let artifact = crate::db::LocalArtifactRow {
                local_artifact_id: refused.staged,
                sandbox_id: sandbox_id.clone(),
                artifact_kind: ArtifactKind::Full,
                artifact_origin: ArtifactOrigin::Suspend,
                snapshot_name: None,
                local_path: snapshot_dir.to_str().unwrap().to_string(),
            };
            let result = tokio::time::timeout(
                Duration::from_secs(3),
                answered_or_admitted(
                    refused.staged,
                    service.ensure_teardown_suspend_backup(
                        &row,
                        TeardownSuspendBackup {
                            execution_generation: generation(GENERATION),
                            artifact: &artifact,
                            format: SuspendSnapshotFormat::Full,
                            origin: super::super::TeardownBackupOrigin::PreviouslySuspended,
                        },
                    ),
                ),
            )
            .await;
            let staged = refused.staged.to_string();
            let admitted = admitted_registrations()
                .iter()
                .any(|line| line.contains(&staged));
            let case = format!("recorded {recorded}, upload retained {upload_retained}");
            assert_eq!(admitted, !fenced, "{case}");
            if fenced {
                let Drive::Answered(result) =
                    result.expect("a refused registration answers at once")
                else {
                    panic!("{case}: a refused registration was admitted");
                };
                result.expect_err("a refused registration can't make the suspend durable");
            }
            let attempt = service
                .snapshot_upload_worker
                .find_job_by_dedup_key(
                    crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                    &staged,
                )
                .unwrap()
                .expect("the drive persists an attempt")
                .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                .unwrap();
            assert_ne!(
                attempt.snapshot_id,
                bound_upload_payload(refused.staged).snapshot_id,
                "{case}: the drive must start a new attempt"
            );
            assert_eq!(
                attempt.execution_generation_names_capture, names_capture,
                "{case}, earlier upload names its capture {upload_names_capture}"
            );
            drain(service).await;
        }
    })
    .await;
}

/// The earlier upload vouches for a generation only when it marked that same
/// generation as the capture's own.
#[test]
fn an_earlier_upload_vouches_only_for_the_generation_it_marked() {
    let artifact = LocalArtifactId::new();
    let job = |names_capture| {
        let mut payload = bound_upload_payload(artifact);
        payload.execution_generation_names_capture = names_capture;
        crate::snapshot_upload_jobs::tests::job_fixture(
            crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
            serde_json::to_string(&payload).unwrap(),
        )
    };
    let vouches = super::super::artifact_backup::earlier_upload_vouches;
    let marked = job(true);
    assert!(vouches(Some(&marked), Some(generation(GENERATION))));
    assert!(!vouches(Some(&marked), Some(generation(GENERATION + 1))));
    assert!(!vouches(Some(&marked), None));
    assert!(!vouches(Some(&job(false)), Some(generation(GENERATION))));
    assert!(!vouches(None, Some(generation(GENERATION))));
}

/// A legacy plaintext teardown without an admission identity crashed before
/// publishing its capture and leaves the
/// canonical directory holding the previous capture, A, which an earlier
/// execution took. Startup recovery adopts A as the teardown's capture and
/// records the teardown's generation for it, so its backup stays fenced under
/// that generation, as before. That record doesn't make A the capture of the
/// later execution: the drive's upload doesn't mark the generation as A's
/// own, so cluster-api records no capture generation for it and A can't order
/// as newer than a capture taken between the two executions. If A carries
/// a refusal, it keeps its original fence and the successor must hold.
#[rstest::rstest]
#[case::unmarked(false)]
#[case::refused(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_capture_recovery_adopts_without_inventing_capture_order(#[case] refused: bool) {
    with_cluster_api(
        RetiringClusterApi {
            supersession_lapsed: true,
            ..RETIRING
        },
        async || {
            use crate::service::tests::service_tests::{insert_test_sandbox, runtime_fields};
            let conn = crate::db::test_conn();
            let sandbox_id = SandboxId::new().to_string();
            insert_test_sandbox(&conn, &sandbox_id, SandboxState::Paused);
            let mut fields = runtime_fields(generation(GENERATION), 7);
            fields.space_api_route_identity.substrate_kind =
                Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
            crate::db::update_runtime_fields(&conn, sandbox_id.parse().unwrap(), fields).unwrap();
            // A, captured and published by the previous execution's teardown.
            let cache_dir = tempfile::tempdir().unwrap();
            let snapshot_dir =
                crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
                    &cache_dir.path().join(&sandbox_id),
                );
            let earlier = LocalArtifactId::new();
            crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
                &snapshot_dir,
                &sandbox_id,
                earlier,
                b"earlier-capture",
            );
            crate::capture_record::write(
                &snapshot_dir,
                earlier,
                generation(GENERATION - 1),
                crate::capture_record::RecordWriter::CapturingTeardown,
            )
            .unwrap();
            if refused {
                crate::capture_record::mark_superseded(
                    &snapshot_dir,
                    earlier,
                    generation(GENERATION - 1),
                )
                .unwrap();
            }
            // This execution's teardown began, then the node went down before
            // its capture was published.
            crate::db::begin_teardown_suspend(
                &conn,
                &sandbox_id,
                generation(GENERATION),
                pplx_space_snapshot_model::LocalArtifactId::new(),
            )
            .unwrap();
            // Only legacy plaintext recovery may adopt an unrelated capture.
            // New admissions bind an exact artifact; the classifier matrix
            // covers their refusal to choose the old canonical directory.
            crate::db::test_fixtures::other_release::teardown_suspend_without_attempt_identity(
                &conn,
                &sandbox_id,
            );
            let (service, _dispatched) = service_recording_cleanup(conn);
            service
                .recover_prelaunch_startup_states_in(cache_dir.path(), &Default::default())
                .unwrap();

            let row = service.lookup_sandbox(&sandbox_id).unwrap();
            assert_eq!(row.current_local_artifact_id, Some(earlier));
            if refused {
                assert!(row.state.is_unowned(SandboxState::Suspending));
                let artifact = service.local_artifacts.get(earlier).unwrap().unwrap();
                use super::super::TeardownBackupOrigin::{Captured, PreviouslySuspended};
                for origin in [Captured, PreviouslySuspended] {
                    if origin == PreviouslySuspended {
                        // On a subsequent startup, a gone runtime lets
                        // cleanup finish the row before the drive resumes.
                        let targets = SandboxManagerService::recover_required_cleanup_targets_with(
                            &service.db,
                            crate::service::recovery::CleanupRecoveryAuthority::Startup,
                            &|_| false,
                        )
                        .unwrap();
                        assert!(
                            targets
                                .iter()
                                .any(|t| t.sandbox_id.to_string() == sandbox_id
                                    && t.completion == crate::db::CleanupCompletion::MarkSuspended)
                        );
                        mark_suspended_by_startup_recovery(
                            &service.db.lock().unwrap(),
                            &sandbox_id,
                        );
                    }
                    let row = service.lookup_sandbox(&sandbox_id).unwrap();
                    let result = answered_or_admitted(
                        earlier,
                        service.ensure_teardown_suspend_backup(
                            &row,
                            TeardownSuspendBackup {
                                execution_generation: generation(GENERATION),
                                artifact: &artifact,
                                format: SuspendSnapshotFormat::Full,
                                origin,
                            },
                        ),
                    )
                    .await;
                    assert!(
                        begun_attempts().is_empty(),
                        "{origin:?}: successor registered the refused capture"
                    );
                    assert!(matches!(result, Drive::Answered(Err(_))));
                }
                assert_eq!(
                    crate::capture_record::read_capture_order(&snapshot_dir, earlier).unwrap(),
                    Some(generation(GENERATION - 1))
                );
                drain(&service).await;
                return;
            }
            assert_eq!(
                crate::capture_record::read(&snapshot_dir, earlier).unwrap(),
                Some(generation(GENERATION)),
                "recovery's record fences A under the active teardown, as before"
            );
            assert_eq!(
                crate::capture_record::read_capture_order(&snapshot_dir, earlier).unwrap(),
                None,
                "recovery's record must not order A"
            );

            let artifact = crate::db::LocalArtifactRow {
                local_artifact_id: earlier,
                sandbox_id: sandbox_id.clone(),
                artifact_kind: ArtifactKind::Full,
                artifact_origin: ArtifactOrigin::Suspend,
                snapshot_name: None,
                local_path: snapshot_dir.to_str().unwrap().to_string(),
            };
            let drive = tokio::time::timeout(
                Duration::from_secs(3),
                answered_or_admitted(
                    earlier,
                    service.ensure_teardown_suspend_backup(
                        &row,
                        TeardownSuspendBackup {
                            execution_generation: generation(GENERATION),
                            artifact: &artifact,
                            format: SuspendSnapshotFormat::Full,
                            origin: super::super::TeardownBackupOrigin::Captured,
                        },
                    ),
                ),
            )
            .await
            .expect("the drive registers or answers");
            if let Drive::Answered(result) = &drive {
                assert!(result.is_ok(), "the lapsed fence admits A: {result:?}");
            }
            let payload = service
                .snapshot_upload_worker
                .find_job_by_dedup_key(
                    crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                    &earlier.to_string(),
                )
                .unwrap()
                .expect("the drive persists A's upload")
                .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                .unwrap();
            assert_eq!(payload.execution_generation, Some(generation(GENERATION)));
            assert!(
                !payload.execution_generation_names_capture,
                "the later execution's generation must not be recorded as A's capture"
            );
            drain(&service).await;
        },
    )
    .await;
}

/// Evidence that can't be read can't vouch for a previously-suspended
/// capture's generation. A drive that would start a new attempt for it fails
/// rather than register it unfenced, and the stub admits nothing. A drive
/// that joins an upload already registered still joins it: joining registers
/// nothing new.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_capture_record_registers_nothing_but_an_upload_still_joins() {
    with_cluster_api(RETIRING, async || {
        for joins_completed_upload in [false, true] {
            let refused = refused_teardown_with(|staged| {
                serde_json::to_string(&bound_upload_payload(staged)).unwrap()
            })
            .await;
            let service = &refused.service;
            let sandbox_id = refused.sandbox_id.to_string();
            let snapshot_dir =
                crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
                    &service.cache_root().join(&sandbox_id),
                );
            stage_refused_capture(&refused, &snapshot_dir, false, joins_completed_upload);
            {
                let db = service.db.lock().unwrap();
                mark_suspended_by_startup_recovery(&db, &sandbox_id);
                if joins_completed_upload {
                    // A later upload of the capture that completed, whose
                    // payload this build can't decode, as a newer release's
                    // can be after an image-only rollback: it can't vouch for
                    // the generation, but the drive still joins it.
                    let upload =
                        insert_upload_job(&db, &sandbox_id, refused.staged, "not a payload");
                    pplx_space_common_jobs::db::mark_job_running(db.raw(), &upload)
                        .unwrap()
                        .then_some(())
                        .expect("the worker claims the upload");
                    pplx_space_common_jobs::db::complete_job(db.raw(), &upload, 0)
                        .unwrap()
                        .then_some(())
                        .expect("the worker completes the upload");
                }
            }
            if !joins_completed_upload {
                std::fs::write(
                    snapshot_dir.join(crate::capture_record::CAPTURE_RECORD_FILENAME),
                    b"not a record",
                )
                .unwrap();
            }
            let row = crate::db::get_sandbox(&service.db.lock().unwrap(), &sandbox_id)
                .unwrap()
                .unwrap();
            let artifact = crate::db::LocalArtifactRow {
                local_artifact_id: refused.staged,
                sandbox_id: sandbox_id.clone(),
                artifact_kind: ArtifactKind::Full,
                artifact_origin: ArtifactOrigin::Suspend,
                snapshot_name: None,
                local_path: snapshot_dir.to_str().unwrap().to_string(),
            };
            let result = tokio::time::timeout(
                Duration::from_secs(3),
                service.ensure_teardown_suspend_backup(
                    &row,
                    TeardownSuspendBackup {
                        execution_generation: generation(GENERATION),
                        artifact: &artifact,
                        format: SuspendSnapshotFormat::Full,
                        origin: super::super::TeardownBackupOrigin::PreviouslySuspended,
                    },
                ),
            )
            .await
            .expect("the drive answers at once");
            let staged = refused.staged.to_string();
            assert!(
                !admitted_registrations()
                    .iter()
                    .any(|line| line.contains(&staged)),
                "joins a completed upload {joins_completed_upload}: {result:?}"
            );
            if joins_completed_upload {
                result.expect("the drive joins the completed upload");
            } else {
                let error = result.expect_err("an unvouched capture starts no attempt");
                assert_eq!(error.code(), tonic::Code::Internal, "{error:?}");
            }
            drain(service).await;
        }
    })
    .await;
}

/// A capture whose earlier upload was admitted stays bound to the execution
/// that took it: the re-request carries that generation, and the node passes
/// on whatever the control plane answers. (The control plane admits it, since
/// an earlier attempt registered these bytes; this stub refuses every
/// generation-bound registration.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rerequested_admitted_backup_keeps_its_execution_generation() {
    with_cluster_api(
        RetiringClusterApi {
            placed: true,
            ..RETIRING
        },
        async || {
            let refused = refused_teardown_with(|staged| {
                let mut admitted = bound_upload_payload(staged);
                admitted.job_ids = vec![JobId::new()];
                serde_json::to_string(&admitted).unwrap()
            })
            .await;
            let service = &refused.service;
            let sandbox_id = refused.sandbox_id.to_string();
            let snapshot_root = tempfile::tempdir().unwrap();
            let snapshot_dir = snapshot_root.path().join("suspend");
            crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
                &snapshot_dir,
                &sandbox_id,
                refused.staged,
                b"admitted-capture",
            );
            crate::db::stage_teardown_suspend_artifact(
                &service.db.lock().unwrap(),
                &sandbox_id,
                generation(GENERATION),
                refused.staged,
                snapshot_dir.to_str().unwrap(),
            )
            .unwrap();

            let error = service
                .enqueue_artifact_backup(internal_request(
                    crate::proto::EnqueueArtifactBackupRequest {
                        sandbox_id: sandbox_id.clone(),
                        expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                        source: Some(
                            crate::proto::enqueue_artifact_backup_request::Source::LocalArtifactId(
                                refused.staged.to_string(),
                            ),
                        ),
                    },
                ))
                .await
                .expect_err("the cluster refuses the superseded execution's capture");
            assert_eq!(
                pplx_space_node_api_client::cluster::backup_execution_superseded_generation(&error),
                Some(generation(GENERATION)),
                "the caller must see the superseded verdict: {error}"
            );
            let latest = service
                .snapshot_upload_worker
                .find_job_by_dedup_key(
                    crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                    &refused.staged.to_string(),
                )
                .unwrap()
                .unwrap();
            let payload = latest
                .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                .unwrap();
            assert_ne!(
                payload.snapshot_id,
                bound_upload_payload(refused.staged).snapshot_id,
                "the re-request must start a fresh attempt"
            );
            assert_eq!(payload.execution_generation, Some(generation(GENERATION)));
            drain(service).await;
        },
    )
    .await;
}

/// A teardown capture requested by artifact id before its own upload job
/// exists registers under the teardown's generation, not the route's: the one
/// the capture recorded, or, for a capture from before the
/// record existed, the running teardown's while the row still pins it,
/// including after a restart left it in cleanup. A recorded capture carries
/// its generation whatever the row's state. A suspended row's unrecorded
/// artifact belongs to an earlier node-local suspend, so its request names no
/// generation and isn't refused as superseded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_request_of_a_staged_capture_carries_the_teardown_generation() {
    with_cluster_api(
        RetiringClusterApi {
            placed: true,
            ..RETIRING
        },
        async || {
            for (state, recorded, carried) in [
                ("suspending", true, Some(generation(GENERATION))),
                ("suspending", false, Some(generation(GENERATION))),
                ("cleanup_required", false, Some(generation(GENERATION))),
                ("suspended", true, Some(generation(GENERATION))),
                ("suspended", false, None),
            ] {
                let conn = crate::db::test_conn();
                let sandbox_id = SandboxId::new();
                let sandbox_id_string = sandbox_id.to_string();
                let snapshot_root = tempfile::tempdir().unwrap();
                let snapshot_dir = snapshot_root.path().join("suspend");
                // The route names another generation, so only the teardown's
                // own can be what the request carries.
                let staged = insert_teardown_staged_under_route(
                    &conn,
                    sandbox_id,
                    generation(GENERATION - 2),
                    snapshot_dir.to_str().unwrap(),
                );
                crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
                    &snapshot_dir,
                    &sandbox_id_string,
                    staged,
                    b"staged-capture",
                );
                if recorded {
                    record_capture_generation(&snapshot_dir, staged);
                }
                match state {
                    "suspending" => {}
                    // Startup recovery hands a row no teardown owns to cleanup.
                    "cleanup_required" => {
                        crate::db::recover_interrupted_startup_states(&conn).unwrap();
                    }
                    "suspended" => mark_suspended_by_startup_recovery(&conn, &sandbox_id_string),
                    other => panic!("no case moves the row to {other}"),
                }
                let status = crate::db::get_sandbox(&conn, &sandbox_id_string)
                    .unwrap()
                    .unwrap()
                    .state;
                if status.legacy_label() != state {
                    panic!("the {state} case left the row {status:?}");
                }
                let (service, _dispatched) = service_recording_cleanup(conn);

                let drive = answered_or_admitted(
                    staged,
                    service.enqueue_artifact_backup(internal_request(
                        crate::proto::EnqueueArtifactBackupRequest {
                            sandbox_id: sandbox_id_string.clone(),
                            expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                            source: Some(
                                crate::proto::enqueue_artifact_backup_request::Source::LocalArtifactId(
                                    staged.to_string(),
                                ),
                            ),
                        },
                    )),
                )
                .await;
                // The stub admits only a registration that names no
                // generation, so an admitted one carried none.
                let (verdict, result) = match drive {
                    Drive::Answered(result) => (
                        result.as_ref().err().and_then(|error| {
                            pplx_space_node_api_client::cluster::backup_execution_superseded_generation(error)
                        }),
                        format!("{result:?}"),
                    ),
                    Drive::Admitted => (None, "admitted".to_string()),
                };
                assert_eq!(verdict, carried, "{state}, recorded {recorded}: {result}");
                drain(&service).await;
            }
        },
    )
    .await;
}

/// A worker can finish refusing the registration before its submitting
/// caller reads the job. The handoff must still return the typed fence
/// verdict, while an unrelated terminal failure stays failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_refusal_before_handoff_keeps_the_superseded_verdict() {
    with_cluster_api(RETIRING, async || {
        for carried in [Some(generation(GENERATION)), None] {
            let conn = crate::db::test_conn();
            let sandbox_id = SandboxId::new();
            let staged =
                insert_stranded_teardown_suspend_sandbox(&conn, sandbox_id, generation(GENERATION));
            let mut payload = bound_upload_payload(staged);
            payload.execution_generation = carried;
            let job_id = insert_upload_job(
                &conn,
                &sandbox_id.to_string(),
                staged,
                &serde_json::to_string(&payload).unwrap(),
            );
            pplx_space_common_jobs::db::fail_job_permanent(
                conn.raw(),
                &job_id,
                "registration failed before handoff",
                None,
            )
            .unwrap();
            let (service, _) = service_recording_cleanup(conn);
            let error = service
                .establish_restore_visible_artifact_backup(&job_id)
                .await
                .expect_err("a failed upload cannot establish a handoff");
            let verdict = match &error {
                super::super::ArtifactBackupSubmissionError::Begin {
                    superseded_generation,
                    ..
                } => *superseded_generation,
                _ => None,
            };
            assert_eq!(
                verdict, carried,
                "the handoff must retain the control plane's verdict: {error}"
            );
            drain(&service).await;
        }
    })
    .await;
}

/// Write `refused`'s capture into `snapshot_dir` and point its local artifact
/// row there. The capture records [`GENERATION`] when `recorded`, and its
/// refused upload is pruned unless `upload_retained`.
fn stage_refused_capture(
    refused: &RefusedTeardown,
    snapshot_dir: &std::path::Path,
    recorded: bool,
    upload_retained: bool,
) {
    crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
        snapshot_dir,
        &refused.sandbox_id.to_string(),
        refused.staged,
        b"refused-capture",
    );
    if recorded {
        record_capture_generation(snapshot_dir, refused.staged);
    }
    let db = refused.service.db.lock().unwrap();
    crate::db::stage_teardown_suspend_artifact(
        &db,
        &refused.sandbox_id.to_string(),
        generation(GENERATION),
        refused.staged,
        snapshot_dir.to_str().unwrap(),
    )
    .unwrap();
    if !upload_retained {
        // The jobs retention pruner removes the refused upload once it is
        // past its retention.
        let upload = pplx_space_common_jobs::db::find_job_by_dedup_key(
            db.raw(),
            crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
            &refused.staged.to_string(),
        )
        .unwrap()
        .expect("the refused upload is retained until pruned");
        crate::db::test_fixtures::aged::job_completed_in_2000(&db, &upload.job_id.to_string());
        let day = std::time::Duration::from_secs(24 * 60 * 60);
        assert_eq!(
            pplx_space_common_jobs::db::prune_terminal_jobs(db.raw(), day, day).unwrap(),
            1,
            "only the refused upload is past its retention"
        );
    }
}

/// Record [`GENERATION`] as the capture's execution generation in the
/// capture's record at `snapshot_dir`, as a teardown suspend's capture does.
fn record_capture_generation(snapshot_dir: &std::path::Path, artifact: LocalArtifactId) {
    crate::capture_record::write(
        snapshot_dir,
        artifact,
        generation(GENERATION),
        crate::capture_record::RecordWriter::CapturingTeardown,
    )
    .unwrap();
}

/// The MarkSuspended completion startup cleanup recovery runs for a
/// `suspending` row whose runtime is gone: `suspended`, pinning the staged
/// capture, while its teardown job keeps running.
pub(super) fn mark_suspended_by_startup_recovery(conn: &crate::db::Connection, sandbox_id: &str) {
    crate::db::complete_row_intent_cleanup(
        conn,
        sandbox_id,
        crate::db::CleanupCompletion::MarkSuspended,
        None,
    )
    .unwrap();
    let status = crate::db::get_sandbox(conn, sandbox_id)
        .unwrap()
        .unwrap()
        .state;
    if status != crate::state::SandboxStatus::from(SandboxState::Suspended) {
        panic!("the completion must mark {sandbox_id} suspended, found {status:?}");
    }
}

/// [`insert_stranded_teardown_suspend_sandbox`]'s row, except that the
/// teardown of [`GENERATION`] began on a paused row whose route still names
/// `route_generation`, an earlier execution, and staged its capture at
/// `local_path`.
pub(super) fn insert_teardown_staged_under_route(
    conn: &crate::db::Connection,
    sandbox_id: SandboxId,
    route_generation: ExecutionGeneration,
    local_path: &str,
) -> LocalArtifactId {
    let id = sandbox_id.to_string();
    crate::service::tests::service_tests::insert_platform_owned_sandbox(
        conn,
        &id,
        SandboxState::Paused,
        None,
    );
    crate::db::update_space_api_route_identity(
        conn,
        sandbox_id,
        &pplx_space_sandbox_model::SpaceApiRouteIdentity {
            route_generation: Some(
                pplx_space_sandbox_model::RouteGeneration::new(
                    route_generation.get().unsigned_abs(),
                )
                .unwrap(),
            ),
            current_node_id: Some(pplx_space_accounts::NodeId::new()),
            execution_generation: Some(route_generation),
            activation_attempt_id: Some(pplx_space_sandbox_model::SandboxActivationAttemptId::new()),
            substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
            pod_uid: Some(pplx_space_k8s_ids::PodUid::parse("pod-uid-stranded").unwrap()),
            ..Default::default()
        },
        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
    )
    .unwrap();
    let staged = LocalArtifactId::new();
    crate::db::begin_teardown_suspend(conn, &id, generation(GENERATION), staged).unwrap();
    crate::db::stage_teardown_suspend_artifact(
        conn,
        &id,
        generation(GENERATION),
        staged,
        local_path,
    )
    .unwrap();
    staged
}
