use super::*;

#[tokio::test]
async fn copy_jobs_deduplicate_live_work_without_claiming_a_pull_writer_barrier() {
    let temp = tempfile::tempdir().unwrap();
    let service = test_service(&temp).await;
    let request = crate::proto::CopyObjectRequest {
        subject_id: format!("sandbox:{}", pplx_space_sandbox_model::SandboxId::new()),
        source_s3_uri: "s3://example-artifacts/source?region=us-east-1".into(),
        destination_s3_uri: "s3://example-artifacts/destination?region=us-east-1".into(),
    };
    let denied = service
        .submit_copy_object(service_request(request.clone(), users::SPACE_TMPLMGR))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    let mut different_store = request.clone();
    different_store.source_s3_uri = "s3://example-artifacts/source?region=us-west-2".into();
    assert_eq!(
        service
            .submit_copy_object(root_request(different_store))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let first = service
        .submit_copy_object(root_request(request.clone()))
        .await
        .unwrap()
        .into_inner()
        .job_id;
    let mut same_source = request.clone();
    same_source.source_s3_uri.push_str("&path_style=false");
    let second = service
        .submit_copy_object(root_request(same_source))
        .await
        .unwrap()
        .into_inner()
        .job_id;
    assert_eq!(
        first, second,
        "equivalent object-store identities must join live work"
    );
    let job_id: JobId = first.parse().unwrap();
    let job = service.worker.get_job(&job_id).unwrap().unwrap();
    assert_eq!(
        job_to_proto(job).unwrap().s3_uri,
        request.destination_s3_uri
    );
    let error = service
        .cancel_transfer(root_request(CancelTransferRequest {
            selector: Some(CancelTransferSelector::JobId(first)),
        }))
        .await
        .expect_err("S3 copies cannot promise the pull cancellation writer barrier");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(service.worker.list_jobs(None, None, 100).unwrap().len(), 1);
}

#[test]
fn completed_push_reuse_is_limited_to_immutable_snapshot_artifacts() {
    let generic = PushFileRequest::default();
    assert_eq!(
        push_duplicate_policy(&generic),
        pplx_space_common_jobs::DuplicatePolicy::ReuseExisting
    );

    let snapshot = PushFileRequest {
        subject_id: "sandbox:019ff811-2061-7240-b337-3fefb9f82b64".into(),
        s3_uri: "s3://bucket/prefix/suspend_snapshots/05/019ff811-2061-7240-b337-3fefb9f82b64/019ff84a-67b2-7aa3-b52e-45015b02e12d/memfile?region=us-east-1".into(),
        ..Default::default()
    };
    assert_eq!(
        push_duplicate_policy(&snapshot),
        pplx_space_common_jobs::DuplicatePolicy::ReuseExistingOrCompleted
    );

    for artifact in [
        SnapshotArtifact::Rootfs,
        SnapshotArtifact::RootfsBtrfsSend,
        SnapshotArtifact::Memory,
        SnapshotArtifact::VmState,
        SnapshotArtifact::EncryptedSnapshotVolume,
        SnapshotArtifact::EncryptedRootfsCow,
        SnapshotArtifact::Metadata,
    ] {
        let artifact_snapshot = PushFileRequest {
            s3_uri: snapshot
                .s3_uri
                .replace("/memfile?", &format!("/{}?", artifact.file_name())),
            ..snapshot.clone()
        };
        assert_eq!(
            push_duplicate_policy(&artifact_snapshot),
            pplx_space_common_jobs::DuplicatePolicy::ReuseExistingOrCompleted,
            "{} should use completed-transfer reuse",
            artifact.file_name()
        );
    }

    let changed_generic_path = PushFileRequest {
        subject_id: snapshot.subject_id,
        s3_uri: "s3://bucket/arbitrary/output".into(),
        ..Default::default()
    };
    assert_eq!(
        push_duplicate_policy(&changed_generic_path),
        pplx_space_common_jobs::DuplicatePolicy::ReuseExisting
    );
}

#[derive(Clone)]
struct BlockingExecutor;

#[async_trait::async_trait]
impl JobExecutor for BlockingExecutor {
    async fn execute(
        &self,
        _job: &pplx_space_common_jobs::Job,
        _cancellation: tokio_util::sync::CancellationToken,
    ) -> Result<i64, pplx_space_common_jobs::JobError> {
        std::future::pending().await
    }
}

fn request_from_peer<T>(message: T, uid: u32, gid: u32) -> Request<T> {
    let mut request = Request::new(message);
    request
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(
            uid,
            gid,
            Some(42),
        ));
    request
}

fn root_request<T>(message: T) -> Request<T> {
    request_from_peer(message, 0, 0)
}

fn service_request<T>(
    message: T,
    user: pplx_space_host_layout::identities::LinuxUser,
) -> Request<T> {
    request_from_peer(message, user.uid, user.primary_group.gid)
}

const TEST_DB: &str = "volume-manager.db";

async fn test_service(temp: &tempfile::TempDir) -> VolumeManagerService {
    pplx_space_volmgr_store::database::migrate(&temp.path().join(TEST_DB))
        .await
        .unwrap();
    service_over_migrated_db(temp)
}

/// The service over `temp`'s database, which the caller has already migrated.
fn service_over_migrated_db(temp: &tempfile::TempDir) -> VolumeManagerService {
    let db_path = temp.path().join(TEST_DB);
    VolumeManagerService::new(
        db_path.to_str().expect("utf8 db path"),
        temp.path().join("staging"),
        VolumeManagerServiceConfig {
            push_concurrency: 1,
            push_priority_bands: Vec::new(),
            pull_concurrency: 1,
            pull_priority_bands: Vec::new(),
            transfer_timeout: Duration::from_secs(1),
            max_attempts: 1,
            executor: TransferExecutorConfig::default(),
        },
    )
    .expect("create volume-manager service")
}

#[tokio::test]
async fn btrfs_resubmission_reuses_live_or_completed_jobs_but_restages_terminal_failures() {
    use pplx_space_common_jobs::{JobStatus, db as jobs};

    // Each status starts from a copy of one migrated database, and its
    // connection skips fsync. A migration per status and an fsync per commit
    // were most of this test's time on a busy disk, and no assertion here
    // depends on a commit surviving a crash.
    let template = tempfile::tempdir().unwrap();
    pplx_space_volmgr_store::database::migrate(&template.path().join(TEST_DB))
        .await
        .unwrap();
    for status in [
        JobStatus::Pending,
        JobStatus::Running,
        JobStatus::Cancelling,
        JobStatus::Completed,
        JobStatus::Failed,
        JobStatus::Cancelled,
    ] {
        let temp = tempfile::tempdir().unwrap();
        std::fs::copy(template.path().join(TEST_DB), temp.path().join(TEST_DB)).unwrap();
        let service = service_over_migrated_db(&temp);
        service
            .lock_db()
            .unwrap()
            .raw()
            .pragma_update(None, "synchronous", "OFF")
            .unwrap();
        let request = crate::proto::PushBtrfsSendRequest {
            sandbox_id: uuid::Uuid::now_v7().to_string(),
            source_id: uuid::Uuid::now_v7().to_string(),
            artifact_dir: temp.path().join("artifact").to_string_lossy().into_owned(),
            s3_uri: "s3://bucket/snapshot/rootfs.btrfs-send".into(),
            priority: 0,
        };
        let mut staged = Vec::new();
        // Exercise real submission and SQLite ownership, replacing only the
        // privileged COW operation. The worker is not polled between these
        // ready submissions and the explicit durable state transitions.
        let mut stage =
            |request: pplx_space_node_mgr_client::proto::BtrfsStageSendSourceRequest| {
                staged.push(request.lease_id.parse::<uuid::Uuid>().unwrap());
                std::future::ready(Ok(()))
            };
        let first = service
            .submit_btrfs_push_with_stager(request.clone(), &mut stage)
            .await
            .unwrap();
        let first_id: JobId = first.job_id.parse().unwrap();
        let should_reuse = {
            let conn = service.lock_db().unwrap();
            match status {
                JobStatus::Pending => true,
                JobStatus::Running => {
                    assert!(jobs::mark_job_running(conn.raw(), &first_id).unwrap());
                    true
                }
                JobStatus::Cancelling | JobStatus::Cancelled => {
                    jobs::request_job_cancellation(conn.raw(), &first_id).unwrap();
                    if status == JobStatus::Cancelled {
                        assert!(jobs::mark_job_cancelled(conn.raw(), &first_id).unwrap());
                    }
                    status == JobStatus::Cancelling
                }
                JobStatus::Completed => {
                    assert!(jobs::mark_job_running(conn.raw(), &first_id).unwrap());
                    assert!(jobs::complete_job(conn.raw(), &first_id, 42).unwrap());
                    true
                }
                JobStatus::Failed => {
                    jobs::fail_job_permanent(conn.raw(), &first_id, "upload failed", None).unwrap();
                    false
                }
            }
        };
        let retry = service
            .submit_btrfs_push_with_stager(request, &mut stage)
            .await
            .unwrap();
        assert_eq!(first.job_id == retry.job_id, should_reuse, "{status:?}");
        assert_eq!(staged.len(), if should_reuse { 1 } else { 2 }, "{status:?}");
        let retry_id: JobId = retry.job_id.parse().unwrap();
        let job = service.worker.get_job(&retry_id).unwrap().unwrap();
        let payload: crate::btrfs_push::Payload = serde_json::from_str(&job.payload).unwrap();
        assert_eq!(payload.send_lease, *staged.last().unwrap());
        if !should_reuse {
            assert_ne!(staged[0], staged[1]);
            assert_eq!(job.status, "pending");
        }
    }
}

fn plaintext_pull_artifact_request(subject_id: &str, artifact_id: &str) -> PullFilesAsyncRequest {
    PullFilesAsyncRequest {
        subject_id: subject_id.to_string(),
        artifact_id: artifact_id.to_string(),
        files: vec![PullFileBatchEntry {
            s3_uri: "s3://bucket/snap/payload?region=us-east-2".to_string(),
            local_path: "/space/snap/payload".to_string(),
            role: "payload".to_string(),
            ..Default::default()
        }],
        encryption: None,
    }
}

async fn pull_artifact_as(
    service: &VolumeManagerService,
    subject_id: &str,
    artifact_id: &str,
    user: pplx_space_host_layout::identities::LinuxUser,
) -> Result<String, Status> {
    VolumeManager::pull_files_async(
        service,
        service_request(
            plaintext_pull_artifact_request(subject_id, artifact_id),
            user,
        ),
    )
    .await
    .map(|response| response.into_inner().job_id)
}

fn plaintext_artifact_payload(subject_id: &str, artifact_id: &str) -> ArtifactPayload {
    ArtifactPayload {
        subject_id: subject_id.to_string(),
        artifact_id: artifact_id.to_string(),
        entries: vec![entry(
            "payload",
            "s3://bucket/snap/payload?region=us-east-2",
        )],
        materialization_mode: MaterializationMode::Disabled,
        rootfs_materialization_mode: None,
        encryption: None,
    }
}

#[tokio::test]
async fn closing_transfer_admission_rejects_new_work_and_bounds_inflight_wait() {
    let admission = TransferAdmission::open();
    let lease = admission.enter().expect("admit predecessor submission");

    admission.close();

    let rejected = match admission.enter() {
        Ok(_) => panic!("handoff must reject new work"),
        Err(status) => status,
    };
    assert_eq!(rejected.code(), tonic::Code::Unavailable);
    assert!(
        !admission.wait_for_idle(Duration::from_millis(20)).await,
        "an admitted submission must hold the handoff drain open"
    );

    drop(lease);
    assert!(
        admission.wait_for_idle(Duration::from_secs(1)).await,
        "handoff drain must finish after the admitted submission exits"
    );
}

#[tokio::test]
async fn closing_admission_rejects_mutations() {
    let temp = tempfile::tempdir().expect("tempdir");
    let service = test_service(&temp).await;
    service.transfer_admission().close();

    let attach = VolumeManager::attach_volume(
        &service,
        root_request(AttachVolumeRequest {
            sandbox_id: "sandbox-test".to_string(),
            user_email: "test@example.com".to_string(),
            volume: Some(VolumeSpec {
                name: "data".to_string(),
                s3_bucket: "bucket".to_string(),
                s3_prefix: String::new(),
                s3_region: "us-east-1".to_string(),
                read_only: true,
                byok_key_id: None,
            }),
        }),
    )
    .await
    .expect_err("handoff must reject attach");
    assert_eq!(attach.code(), tonic::Code::Unavailable);

    let detach = VolumeManager::detach_volume(
        &service,
        root_request(DetachVolumeRequest {
            sandbox_id: "sandbox-test".to_string(),
            volume_name: "data".to_string(),
        }),
    )
    .await
    .expect_err("handoff must reject detach");
    assert_eq!(detach.code(), tonic::Code::Unavailable);

    let cancel = VolumeManager::cancel_transfer(
        &service,
        root_request(CancelTransferRequest {
            selector: Some(CancelTransferSelector::JobId("job-test".to_string())),
        }),
    )
    .await
    .expect_err("handoff must reject cancellation before reading its selector");
    assert_eq!(cancel.code(), tonic::Code::Unavailable);
}

#[tokio::test]
async fn promote_push_raises_only_existing_pending_pushes() {
    let temp = tempfile::tempdir().unwrap();
    let service = test_service(&temp).await;
    let worker = service.worker();
    worker.stop_starting_jobs();
    for kind in [PUSH_KIND, crate::btrfs_push::KIND, PULL_KIND] {
        let id = worker
            .submit_with_priority_and_duplicate_policy(
                kind,
                "{}",
                Some("sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2"),
                Some(kind),
                JobPriority::default(),
                pplx_space_volmgr_store::jobs::DuplicatePolicy::ReuseExistingOrCompleted,
            )
            .unwrap();
        for _ in 0..2 {
            let result = VolumeManager::promote_push(
                &service,
                service_request(
                    GetTransferJobRequest {
                        job_id: id.to_string(),
                    },
                    users::SPACE_SBXMGR,
                ),
            )
            .await;
            let job = worker.get_job(&id).unwrap().unwrap();
            assert_eq!(job.status, "pending");
            if kind == PULL_KIND {
                assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
                assert_eq!(job.priority.get(), 0);
            } else {
                result.unwrap();
                assert_eq!(
                    job.priority.get(),
                    pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY
                );
            }
        }
    }
}

#[tokio::test]
async fn handing_off_persists_queued_submissions_for_the_successor() {
    let temp = tempfile::tempdir().expect("tempdir");
    let service = test_service(&temp).await;
    let pull = || PullFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        s3_uri: "s3://bucket/snapshots/a/memfile?region=us-east-2".to_string(),
        local_path: "/space/cache/replacements/download-7b47".to_string(),
        ..Default::default()
    };
    service.transfer_admission().hand_off();
    service.worker().stop_starting_jobs();

    let job_id =
        VolumeManager::submit_pull_file(&service, service_request(pull(), users::SPACE_SBXMGR))
            .await
            .expect("a queued submission is persisted while handing off")
            .into_inner()
            .job_id;
    let job = service
        .worker()
        .get_job(&job_id.parse().unwrap())
        .unwrap()
        .expect("persisted job");
    assert_eq!(job.status, "pending");

    let blocking = VolumeManager::pull_file(&service, service_request(pull(), users::SPACE_SBXMGR))
        .await
        .expect_err("a transfer the caller waits for is refused while handing off");
    assert_eq!(blocking.code(), tonic::Code::Unavailable);

    let wait = tokio::spawn({
        let service = service.clone();
        let job_id = job_id.clone();
        async move {
            VolumeManager::wait_transfer_job(
                &service,
                service_request(GetTransferJobRequest { job_id }, users::SPACE_SBXMGR),
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!wait.is_finished(), "the job is still pending");
    service.transfer_admission().end_waits();
    let ended = tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .expect("ending waits answers a wait for a job left to the successor")
        .unwrap()
        .expect_err("the successor finishes the job");
    assert_eq!(ended.code(), tonic::Code::Unavailable);
}

#[tokio::test]
async fn staging_orphan_sweep_keeps_inputs_of_artifact_pushes_left_to_the_successor() {
    let temp = tempfile::tempdir().expect("tempdir");
    let service = test_service(&temp).await;
    service.worker().stop_starting_jobs();
    let staged = temp.path().join("staging").join("artifact-entry");
    let orphan = temp.path().join("staging").join("orphan");
    std::fs::write(&staged, b"entry").unwrap();
    std::fs::write(&orphan, b"orphan").unwrap();
    let mut artifact = sample_artifact();
    artifact.entries[0].staged_path = Some(staged.to_string_lossy().into_owned());
    service
        .worker()
        .submit(
            PUSH_ARTIFACT_KIND,
            &artifact.to_json(),
            Some(&artifact.subject_id),
            None,
        )
        .unwrap();

    assert_eq!(service.cleanup_staging_orphans().unwrap(), 1);

    assert!(
        staged.exists(),
        "a pending artifact push keeps its staged input"
    );
    assert!(!orphan.exists());
}

#[tokio::test]
async fn rpc_authorization_rejects_group_members_and_separates_subject_kinds() {
    use pplx_space_host_layout::{identities::groups, identities::users};

    let temp = tempfile::tempdir().expect("tempdir");
    let service = test_service(&temp).await;
    let sandbox_subject = "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2";
    let template_subject = "template:seed";

    let rejected = VolumeManager::submit_pull_file(
        &service,
        request_from_peer(
            PullFileRequest {
                subject_id: sandbox_subject.to_string(),
                s3_uri: "s3://other-tenant/snapshot?region=us-east-1".to_string(),
                local_path: "/tmp/caller-chosen".to_string(),
                ..Default::default()
            },
            42_424,
            groups::SPACE_SBXCLIENTS.gid,
        ),
    )
    .await
    .expect_err("socket-group membership alone must not authorize transfers");
    assert_eq!(rejected.code(), tonic::Code::PermissionDenied);
    assert_eq!(service.active_transfer_count().expect("active jobs"), 0);

    let missing_identity = VolumeManager::list_transfer_jobs(
        &service,
        Request::new(ListTransferJobsRequest {
            subject_id: Some(sandbox_subject.to_string()),
            ..Default::default()
        }),
    )
    .await
    .expect_err("requests without UDS peer credentials must fail closed");
    assert_eq!(missing_identity.code(), tonic::Code::Unauthenticated);

    VolumeManager::list_transfer_jobs(
        &service,
        service_request(
            ListTransferJobsRequest {
                subject_id: Some(sandbox_subject.to_string()),
                ..Default::default()
            },
            users::SPACE_SBXMGR,
        ),
    )
    .await
    .expect("sandbox-manager may list sandbox transfers");

    let sandbox_cross_kind = VolumeManager::list_transfer_jobs(
        &service,
        service_request(
            ListTransferJobsRequest {
                subject_id: Some(template_subject.to_string()),
                ..Default::default()
            },
            users::SPACE_SBXMGR,
        ),
    )
    .await
    .expect_err("sandbox-manager must not list template transfers");
    assert_eq!(sandbox_cross_kind.code(), tonic::Code::PermissionDenied);

    VolumeManager::list_transfer_jobs(
        &service,
        service_request(
            ListTransferJobsRequest {
                subject_id: Some(template_subject.to_string()),
                ..Default::default()
            },
            users::SPACE_TMPLMGR,
        ),
    )
    .await
    .expect("template-manager may list template transfers");

    let template_cross_kind = VolumeManager::list_transfer_jobs(
        &service,
        service_request(
            ListTransferJobsRequest {
                subject_id: Some(sandbox_subject.to_string()),
                ..Default::default()
            },
            users::SPACE_TMPLMGR,
        ),
    )
    .await
    .expect_err("template-manager must not list sandbox transfers");
    assert_eq!(template_cross_kind.code(), tonic::Code::PermissionDenied);

    let unscoped = VolumeManager::list_transfer_jobs(
        &service,
        service_request(ListTransferJobsRequest::default(), users::SPACE_SBXMGR),
    )
    .await
    .expect_err("service callers must scope job listings");
    assert_eq!(unscoped.code(), tonic::Code::PermissionDenied);

    VolumeManager::list_transfer_jobs(&service, root_request(ListTransferJobsRequest::default()))
        .await
        .expect("root retains unscoped diagnostic access");
}

#[tokio::test]
async fn pull_artifact_dedup_never_returns_the_other_manager_class_job() {
    use pplx_space_host_layout::identities::users;

    const SANDBOX_SUBJECT: &str = "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2";
    const TEMPLATE_SUBJECT: &str = "template:seed";
    let temp = tempfile::tempdir().expect("tempdir");
    let service = test_service(&temp).await;

    // A new server must recover a same-class job written with the old
    // subject-agnostic key, while letting the other class submit its own job.
    let legacy_artifact_id = "019e9000-0000-7000-8000-000000000002";
    let legacy_payload = plaintext_artifact_payload(SANDBOX_SUBJECT, legacy_artifact_id);
    let legacy_key = pull_artifact_dedup_key(legacy_artifact_id, MaterializationMode::Disabled);
    let legacy_job = service
        .worker
        .submit(
            PULL_ARTIFACT_KIND,
            &legacy_payload.to_json(),
            Some(SANDBOX_SUBJECT),
            Some(&legacy_key),
        )
        .expect("seed pre-upgrade job");

    let template_job = pull_artifact_as(
        &service,
        TEMPLATE_SUBJECT,
        legacy_artifact_id,
        users::SPACE_TMPLMGR,
    )
    .await
    .expect("template-manager must make progress beside a sandbox legacy job");
    assert_ne!(template_job, legacy_job.to_string());

    let sandbox_job = pull_artifact_as(
        &service,
        SANDBOX_SUBJECT,
        legacy_artifact_id,
        users::SPACE_SBXMGR,
    )
    .await
    .expect("sandbox-manager must recover its legacy job");
    assert_eq!(sandbox_job, legacy_job.to_string());

    let template_retry = pull_artifact_as(
        &service,
        TEMPLATE_SUBJECT,
        legacy_artifact_id,
        users::SPACE_TMPLMGR,
    )
    .await
    .expect("template retry must recover its class-scoped job");
    assert_eq!(template_retry, template_job);

    // Concurrent first submissions from the two manager classes must never
    // converge on one winner.
    let concurrent_artifact_id = "019e9000-0000-7000-8000-000000000003";
    let (sandbox_first, template_first) = tokio::join!(
        pull_artifact_as(
            &service,
            SANDBOX_SUBJECT,
            concurrent_artifact_id,
            users::SPACE_SBXMGR,
        ),
        pull_artifact_as(
            &service,
            TEMPLATE_SUBJECT,
            concurrent_artifact_id,
            users::SPACE_TMPLMGR,
        ),
    );
    let sandbox_first = sandbox_first.expect("sandbox submission");
    let template_first = template_first.expect("template submission");
    assert_ne!(sandbox_first, template_first);

    // Simulate an unauthorized active job remaining the submit winner after
    // recovery rejects it. The post-submit load and authorization must reject
    // it rather than returning its id.
    let winner_artifact_id = "019e9000-0000-7000-8000-000000000004";
    let template_subject = parse_subject(TEMPLATE_SUBJECT).expect("template subject");
    let typed_artifact = parse_artifact_id(winner_artifact_id).expect("artifact id");
    let winner_key = pull_artifact_dedup_key(
        &subject_class_artifact_dedup_key(&template_subject, &typed_artifact),
        MaterializationMode::Disabled,
    );
    let wrong_class_payload = plaintext_artifact_payload(SANDBOX_SUBJECT, winner_artifact_id);
    service
        .worker
        .submit(
            PULL_ARTIFACT_KIND,
            &wrong_class_payload.to_json(),
            Some(SANDBOX_SUBJECT),
            Some(&winner_key),
        )
        .expect("seed concurrent wrong-class winner");

    let error = pull_artifact_as(
        &service,
        TEMPLATE_SUBJECT,
        winner_artifact_id,
        users::SPACE_TMPLMGR,
    )
    .await
    .expect_err("post-submit winner must be re-authorized");
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn timed_out_admission_wait_can_continue_until_the_submission_is_durable() {
    let admission = TransferAdmission::open();
    let lease = admission.enter().expect("admit predecessor submission");
    admission.close();

    assert!(
        !admission.wait_for_idle(Duration::from_millis(20)).await,
        "the warning deadline must not manufacture an idle admission"
    );

    let continued_wait = tokio::spawn({
        let admission = admission.clone();
        async move { admission.wait_for_idle(Duration::from_secs(1)).await }
    });
    assert!(
        !continued_wait.is_finished(),
        "ownership must remain blocked after the warning deadline"
    );

    drop(lease);
    assert!(
        continued_wait.await.expect("continued admission waiter"),
        "a later durable-registration boundary must release the waiter"
    );
}

#[tokio::test]
async fn transfer_admission_does_not_lose_final_idle_notification() {
    for _ in 0..1_000 {
        let admission = TransferAdmission::open();
        let lease = admission.enter().expect("admit predecessor submission");
        admission.close();

        let waiter = tokio::spawn({
            let admission = admission.clone();
            async move { admission.wait_for_idle(Duration::from_secs(1)).await }
        });
        tokio::task::yield_now().await;
        drop(lease);

        assert!(waiter.await.expect("idle waiter task"));
    }
}

#[test]
fn parse_subject_accepts_new_kinded_form() {
    let s = parse_subject("template:seed").expect("new kinded form must parse");
    assert!(matches!(s, SubjectId::Template(_)));
    let s = parse_subject("sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2")
        .expect("new kinded form must parse");
    assert!(matches!(s, SubjectId::Sandbox(_)));
}

#[test]
fn parse_subject_accepts_bare_sandbox_uuid() {
    // Sandbox-manager sends a bare sandbox UUID in `subject_id` (same
    // wire bytes the previous vol-mgr image decoded as `sandbox_id`).
    // The RPC boundary MUST accept the bare-UUID form so:
    //  - In-flight transfers from a same-node sbx-mgr pod — old or new
    //    image — succeed.
    //  - A future release that flips sandbox-manager over to the
    //    explicit `"sandbox:<uuid>"` form lands without coordination.
    // Mirrors the executor's `parse_subject_id_with_legacy_fallback`
    // so the gRPC boundary and the SQLite-recovery boundary share the
    // same acceptance rule.
    let s = parse_subject("019d84bd-280d-7331-99c6-b63377f3a3a2")
        .expect("bare sandbox UUID must parse");
    assert!(matches!(s, SubjectId::Sandbox(_)));
}

#[test]
fn parse_subject_rejects_malformed_input() {
    assert!(parse_subject("").is_err(), "empty must fail");
    assert!(
        parse_subject("not-a-uuid-or-prefix").is_err(),
        "non-UUID without prefix must fail"
    );
    assert!(
        parse_subject("unknown:value").is_err(),
        "unknown kind prefix must fail"
    );
    assert!(
        parse_subject("template:..").is_err(),
        "invalid template name must fail"
    );
}

#[test]
fn artifact_mode_graduates_memory_and_reserves_assignment_for_rootfs() {
    let sandbox = parse_subject("sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2").expect("sandbox");
    for rootfs_assignment in [
        MaterializationMode::Disabled,
        MaterializationMode::Shadow,
        MaterializationMode::Enabled,
    ] {
        assert_eq!(
            artifact_materialization_mode(&sandbox, true, false, rootfs_assignment),
            MaterializationMode::Enabled,
            "memory must ignore the rootfs assignment"
        );
        assert_eq!(
            artifact_materialization_mode(&sandbox, false, true, rootfs_assignment),
            rootfs_assignment,
            "rootfs must use its assignment"
        );
        assert_eq!(
            artifact_materialization_mode(&sandbox, true, true, rootfs_assignment),
            MaterializationMode::Enabled,
            "a mixed artifact must keep memory enabled independently of rootfs"
        );
    }
    let template = parse_subject("template:seed").expect("template");
    assert_eq!(
        artifact_materialization_mode(&template, true, false, MaterializationMode::Enabled),
        MaterializationMode::Disabled
    );
}

#[test]
fn rootfs_mode_is_enabled_only_for_sandboxes() {
    let sandbox = parse_subject("sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2").expect("sandbox");
    let template = parse_subject("template:seed").expect("template");

    assert_eq!(
        rootfs_materialization_mode(&sandbox),
        MaterializationMode::Enabled
    );
    assert_eq!(
        rootfs_materialization_mode(&template),
        MaterializationMode::Disabled
    );
}

fn valid_dec_cfg() -> BatchDecryptionConfig {
    BatchDecryptionConfig {
        organization_id: "019e31d9-79a6-7132-b90f-007f1c62ddea".to_string(),
        provider: "in-memory".to_string(),
        master_key_identifier: "test/key-1".to_string(),
        wrapped_dek: vec![1, 2, 3, 4],
    }
}

#[test]
fn parse_batch_decryption_config_accepts_well_formed() {
    let enc = parse_batch_decryption_config(valid_dec_cfg()).expect("valid cfg");
    assert_eq!(
        enc.organization_id.to_string(),
        "019e31d9-79a6-7132-b90f-007f1c62ddea"
    );
    assert_eq!(enc.provider, KekProvider::InMemory);
    assert_eq!(enc.master_key_identifier.as_str(), "test/key-1");
    assert_eq!(enc.wrapped_dek, vec![1, 2, 3, 4]);
}

#[test]
fn parse_batch_decryption_config_rejects_malformed_org_id() {
    let mut cfg = valid_dec_cfg();
    cfg.organization_id = "not-a-uuid".to_string();
    let err = parse_batch_decryption_config(cfg).unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[test]
fn parse_batch_decryption_config_rejects_unknown_provider() {
    let mut cfg = valid_dec_cfg();
    cfg.provider = "ms-azure-kv".to_string();
    let err = parse_batch_decryption_config(cfg).unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[test]
fn parse_batch_decryption_config_rejects_empty_wrapped_dek() {
    // A zero-length wrapped DEK would unwrap to an empty plaintext and
    // produce a deterministic encrypt result, defeating envelope
    // encryption. Fail loudly at the boundary rather than queueing a job
    // that surfaces as an obscure auth failure on the next dequeue.
    let mut cfg = valid_dec_cfg();
    cfg.wrapped_dek = Vec::new();
    let err = parse_batch_decryption_config(cfg).unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[test]
fn parse_artifact_id_round_trips_and_rejects_garbage() {
    let id = ArtifactId::new();
    assert_eq!(parse_artifact_id(&format!("  {id}  ")).unwrap(), id);
    assert_eq!(
        parse_artifact_id("not-a-uuid").unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn pull_batch_entry_uses_explicit_artifact_instead_of_opaque_role() {
    let payload = pull_batch_entry_payload(
        PullFileBatchEntry {
            s3_uri: "s3://bucket/snapshot?region=us-east-2".to_string(),
            local_path: "/space/cache/opaque-output".to_string(),
            file_mode: None,
            role: "caller-chosen-aad-role".to_string(),
            snapshot_artifact: ProtoSnapshotArtifact::Memory as i32,
        },
        0,
    )
    .unwrap();

    assert_eq!(payload.snapshot_artifact, Some(SnapshotArtifact::Memory));
    assert_eq!(payload.role, "caller-chosen-aad-role");
}

#[test]
fn push_batch_entry_uses_explicit_artifact_instead_of_opaque_role() {
    let payload = push_batch_entry_payload(
        PushFileBatchEntry {
            local_path: "/space/cache/opaque-input".to_string(),
            s3_uri: "s3://bucket/snapshot?region=us-east-2".to_string(),
            role: "caller-chosen-aad-role".to_string(),
            snapshot_artifact: ProtoSnapshotArtifact::Memory as i32,
        },
        2,
    )
    .unwrap();

    assert_eq!(payload.snapshot_artifact, Some(SnapshotArtifact::Memory));
    assert_eq!(payload.role, "caller-chosen-aad-role");
}

#[test]
fn batch_entry_rejects_unknown_explicit_artifact() {
    let error = match pull_batch_entry_payload(
        PullFileBatchEntry {
            snapshot_artifact: i32::MAX,
            ..Default::default()
        },
        3,
    ) {
        Ok(_) => panic!("unknown snapshot artifact must be rejected"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("files[3].snapshot_artifact"));
    assert!(error.message().contains(&i32::MAX.to_string()));
}

#[test]
fn batch_entry_without_explicit_artifact_keeps_legacy_role_fallback() {
    let payload = pull_batch_entry_payload(
        PullFileBatchEntry {
            role: "memfile".to_string(),
            snapshot_artifact: ProtoSnapshotArtifact::Unspecified as i32,
            ..Default::default()
        },
        0,
    )
    .unwrap();

    assert_eq!(payload.snapshot_artifact, Some(SnapshotArtifact::Memory));
}

#[test]
fn validate_entry_roles_accepts_distinct_and_rejects_duplicate_or_empty() {
    validate_entry_roles(["memfile", "rootfs", "metadata.json"].into_iter())
        .expect("distinct well-formed roles must pass");

    // Duplicate roles would share a per-chunk AAD under the one artifact
    // DEK, making the two entries cryptographically interchangeable.
    let dup = validate_entry_roles(["memfile", "memfile"].into_iter()).unwrap_err();
    assert_eq!(dup.code(), tonic::Code::InvalidArgument);

    let empty = validate_entry_roles(["memfile", ""].into_iter()).unwrap_err();
    assert_eq!(empty.code(), tonic::Code::InvalidArgument);
}

fn enc(wrapped_dek: Vec<u8>) -> TransferEncryption {
    TransferEncryption {
        organization_id: "019e31d9-79a6-7132-b90f-007f1c62ddea".parse().unwrap(),
        provider: KekProvider::InMemory,
        master_key_identifier: "test/key-1".parse().unwrap(),
        wrapped_dek,
    }
}

fn entry(role: &str, s3_uri: &str) -> ArtifactEntryPayload {
    ArtifactEntryPayload {
        snapshot_artifact: snapshot_artifact_from_entry_role(role),
        role: role.to_string(),
        local_path: format!("/space/snap/{role}"),
        s3_uri: s3_uri.to_string(),
        staged_path: None,
        file_mode: None,
    }
}

fn persisted_job(status: &str, payload: &ArtifactPayload) -> pplx_space_common_jobs::Job {
    pplx_space_common_jobs::Job {
        job_id: "019d84bd-280d-7331-99c6-b63377f3a3a3".parse().unwrap(),
        kind: PUSH_ARTIFACT_KIND.to_string(),
        status: status.to_string(),
        payload: payload.to_json(),
        subject_id: Some(payload.subject_id.clone()),
        dedup_key: Some(payload.artifact_id.clone()),
        failure: None,
        attempts: 1,
        max_attempts: 5,
        bytes_processed: 0,
        error: None,
        created_at: String::new(),
        started_at: None,
        completed_at: None,
        traceparent: None,
        lease_owner: None,
        priority: JobPriority::default(),
    }
}

fn sample_artifact() -> ArtifactPayload {
    ArtifactPayload {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        artifact_id: "019e9000-0000-7000-8000-000000000001".to_string(),
        entries: vec![entry("memfile", "s3://b/snap/memfile?region=us-east-2")],
        materialization_mode: MaterializationMode::Disabled,
        rootfs_materialization_mode: None,
        encryption: Some(enc(vec![1, 2, 3, 4])),
    }
}

#[test]
fn a_completed_retry_keeps_its_attempt_count_after_the_error_is_cleared() {
    let mut job = persisted_job("completed", &sample_artifact());
    job.attempts = 2;
    let reported = job_to_proto(job).unwrap();
    assert_eq!(reported.status, TransferJobStatus::Completed as i32);
    assert_eq!(reported.error, None);
    assert_eq!(reported.attempts, 2);
}

#[test]
fn pull_job_failure_status_preserves_typed_reason_and_retry_semantics() {
    let mut job = persisted_job("failed", &sample_artifact());
    job.error = Some("object not found".to_string());

    job.failure = Some(JobFailure::Permanent {
        reason: Some(JobFailureReason::NotFound),
    });
    assert_eq!(pull_job_failure_status(&job).code(), tonic::Code::NotFound);

    job.failure = Some(JobFailure::Permanent {
        reason: Some(JobFailureReason::PermissionDenied),
    });
    assert_eq!(
        pull_job_failure_status(&job).code(),
        tonic::Code::PermissionDenied
    );

    job.failure = Some(JobFailure::Permanent { reason: None });
    assert_eq!(
        pull_job_failure_status(&job).code(),
        tonic::Code::FailedPrecondition
    );

    job.failure = Some(JobFailure::Retriable);
    assert_eq!(
        pull_job_failure_status(&job).code(),
        tonic::Code::Unavailable
    );
}

fn test_worker() -> (SharedConnection, JobWorker<BlockingExecutor>) {
    test_worker_with_active_limit(1)
}

fn test_worker_with_active_limit(
    active_job_limit: usize,
) -> (SharedConnection, JobWorker<BlockingExecutor>) {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for migration in pplx_space_volmgr_store::database::COMMON_MIGRATOR
        .iter()
        .filter(|migration| migration.migration_type.is_up_migration())
    {
        conn.execute_batch(migration.sql.as_ref()).unwrap();
    }
    let db = SharedConnection::new(pplx_space_volmgr_store::Connection::from_raw(conn));
    let worker = db.background_worker(
        BlockingExecutor,
        WorkerConfig::new(1, Duration::from_secs(60), 3)
            .with_kind_concurrency(PULL_KIND, 2)
            .with_kind_active_job_limit(PULL_KIND, active_job_limit)
            .with_kind_priority_bands(PULL_KIND, [PriorityBand::new(JobPriority::new(100), 1, 1)]),
    );
    (db, worker)
}

#[test]
fn transfer_scope_lookup_is_not_hidden_by_newer_terminal_jobs() {
    let (db, _worker) = test_worker();
    let scope = TransferScopeId::new();
    let payload = TransferPayload {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        local_path: "/space/cache/snapshot.luks".to_string(),
        s3_uri: "s3://bucket/snapshot.luks?region=us-east-2".to_string(),
        transfer_scope_id: Some(scope),
        snapshot_artifact: Some(SnapshotArtifact::Rootfs),
        staged_path: None,
        raw: true,
        file_mode: None,
        existing_file_policy: PullExistingPolicy::VerifiedReplica,
        materialization_mode: MaterializationMode::Disabled,
        rootfs_materialization_mode: None,
        encryption: None,
        artifact_id: None,
        entry_role: None,
    };
    let conn = db.lock().unwrap();
    pplx_space_common_jobs::db::insert_job(
        conn.raw(),
        pplx_space_common_jobs::db::InsertJob {
            job_id: &"019d84bd-280d-7331-99c6-b63377f3a3a5".parse().unwrap(),
            kind: PULL_KIND,
            payload: &payload.to_json(),
            subject_id: Some(&payload.subject_id),
            dedup_key: None,
            max_attempts: 3,
            traceparent: None,
            priority: JobPriority::default(),
        },
    )
    .unwrap();
    // Submitted long before the newer jobs below.
    conn.raw().execute(
        "UPDATE jobs SET created_at = '2000-01-01 00:00:00' WHERE job_id = '019d84bd-280d-7331-99c6-b63377f3a3a5'",
        [],
    )
    .unwrap();
    // 10,000 newer terminal jobs put the scoped job beyond a scan of the
    // newest 10,000 rows.
    // Writing them one by one through the job queue overruns the test time
    // budget, so one statement writes them.
    conn.raw()
        .execute_batch(
            "WITH RECURSIVE seq(value) AS (
             VALUES(1)
             UNION ALL
             SELECT value + 1 FROM seq WHERE value < 10000
         )
         INSERT INTO jobs (job_id, kind, status, payload, created_at)
         SELECT printf('terminal-%05d', value), 'pull', 'completed', '{}',
                printf('2026-01-01 00:00:%05d', value)
           FROM seq;",
        )
        .unwrap();

    assert_eq!(
        transfer_scope_job_ids(&conn, scope).unwrap(),
        vec![
            "019d84bd-280d-7331-99c6-b63377f3a3a5"
                .parse::<pplx_space_common_jobs::JobId>()
                .unwrap()
        ]
    );
}

#[tokio::test]
async fn submit_pull_does_not_reuse_job_with_different_materialization() {
    let (db, worker) = test_worker_with_active_limit(2);
    let req = PullFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        s3_uri: "s3://bucket/snapshots/a/snapshot.luks?region=us-east-2".to_string(),
        local_path: "/space/cache/sandboxes/sbx/snapshot/snapshot.luks".to_string(),
        raw: true,
        file_mode: Some(0o600),
        existing_file_policy: ExistingFilePolicy::VerifiedReplica as i32,
        priority: 0,
        snapshot_artifact: ProtoSnapshotArtifact::Unspecified as i32,
        transfer_scope_id: None,
    };
    let file_mode = Some(FileMode::new(0o600).unwrap());
    let payload = TransferPayload {
        subject_id: req.subject_id.clone(),
        local_path: req.local_path.clone(),
        s3_uri: req.s3_uri.clone(),
        transfer_scope_id: None,
        snapshot_artifact: snapshot_artifact_from_local_path(Path::new(&req.local_path)),
        staged_path: None,
        raw: req.raw,
        file_mode,
        existing_file_policy: PullExistingPolicy::VerifiedReplica,
        materialization_mode: MaterializationMode::Disabled,
        rootfs_materialization_mode: None,
        encryption: None,
        artifact_id: None,
        entry_role: None,
    }
    .to_json();
    let dk = dedup_key(
        "pull",
        &req.subject_id,
        &req.local_path,
        &req.s3_uri,
        req.raw,
        TransferDedupOptions {
            file_mode,
            existing_file_policy: PullExistingPolicy::VerifiedReplica,
            snapshot_artifact: None,
            materialization_mode: MaterializationMode::Disabled,
            encryption: None,
        },
    );
    {
        let conn = db.lock().unwrap();
        pplx_space_common_jobs::db::insert_job(
            conn.raw(),
            pplx_space_common_jobs::db::InsertJob {
                job_id: &"019d84bd-280d-7331-99c6-b63377f3a3a6".parse().unwrap(),
                kind: "pull",
                payload: &payload,
                subject_id: Some(&req.subject_id),
                dedup_key: Some(&dk),
                max_attempts: 3,
                traceparent: None,
                priority: JobPriority::default(),
            },
        )
        .unwrap();
    }

    let returned = submit_pull(&worker, &req, MaterializationMode::Enabled).unwrap();

    assert_ne!(
        returned.to_string(),
        "019d84bd-280d-7331-99c6-b63377f3a3a6",
        "an enabled pull must not reuse an in-flight disabled pull"
    );
    let count = worker.list_jobs(None, None, u32::MAX).unwrap().len();
    assert_eq!(
        count, 2,
        "different materialization postconditions need distinct jobs"
    );
    let persisted = worker
        .get_job(&"019d84bd-280d-7331-99c6-b63377f3a3a6".parse().unwrap())
        .unwrap()
        .unwrap();
    let persisted = TransferPayload::from_json(&persisted.payload).unwrap();
    assert_eq!(
        persisted.materialization_mode,
        MaterializationMode::Disabled,
        "a later assignment must not mutate a queued job"
    );
}

#[tokio::test]
async fn pull_artifact_does_not_reuse_job_with_different_materialization() {
    let (_db, worker) = test_worker_with_active_limit(2);
    let mut disabled = sample_artifact();
    disabled.encryption = None;
    let disabled_key =
        pull_artifact_dedup_key(&disabled.artifact_id, MaterializationMode::Disabled);
    let disabled_job = worker
        .submit(
            PULL_ARTIFACT_KIND,
            &disabled.to_json(),
            Some(&disabled.subject_id),
            Some(&disabled_key),
        )
        .unwrap();

    let mut shadow = disabled.clone();
    shadow.materialization_mode = MaterializationMode::Shadow;
    let shadow_key = pull_artifact_dedup_key(&shadow.artifact_id, MaterializationMode::Shadow);
    let shadow_job = worker
        .submit(
            PULL_ARTIFACT_KIND,
            &shadow.to_json(),
            Some(&shadow.subject_id),
            Some(&shadow_key),
        )
        .unwrap();

    let mut enabled = disabled.clone();
    enabled.materialization_mode = MaterializationMode::Enabled;
    let enabled_key = pull_artifact_dedup_key(&enabled.artifact_id, MaterializationMode::Enabled);
    let enabled_job = worker
        .submit(
            PULL_ARTIFACT_KIND,
            &enabled.to_json(),
            Some(&enabled.subject_id),
            Some(&enabled_key),
        )
        .unwrap();

    assert_eq!(
        disabled_key, disabled.artifact_id,
        "disabled artifact pulls must preserve the legacy dedup key"
    );
    assert_ne!(
        shadow_job, disabled_job,
        "a shadow artifact pull must not reuse an in-flight disabled pull"
    );
    assert_ne!(
        enabled_job, disabled_job,
        "an enabled artifact pull must not reuse an in-flight disabled pull"
    );
    assert_ne!(
        enabled_job, shadow_job,
        "enabled and shadow artifact pulls have different postconditions"
    );
    let count = worker.list_jobs(None, None, u32::MAX).unwrap().len();
    assert_eq!(
        count, 3,
        "different artifact materialization postconditions need distinct jobs"
    );
}

#[tokio::test]
async fn pull_artifact_mode_change_still_rejects_divergent_retry() {
    let (_db, worker) = test_worker();
    let mut disabled = sample_artifact();
    disabled.encryption = None;
    let disabled_key =
        pull_artifact_dedup_key(&disabled.artifact_id, MaterializationMode::Disabled);
    worker
        .submit(
            PULL_ARTIFACT_KIND,
            &disabled.to_json(),
            Some(&disabled.subject_id),
            Some(&disabled_key),
        )
        .unwrap();

    let divergent = vec![entry("memfile", "s3://b/snap/OTHER?region=us-east-2")];
    let error = classify_pull_artifact_retry(
        &worker,
        ArtifactRetryIdentity::legacy(&disabled.artifact_id),
        MaterializationMode::Shadow,
        &divergent,
        None,
        None,
        |_| true,
    )
    .expect_err("mode changes must not bypass artifact-id retry validation");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

#[tokio::test]
async fn pull_artifact_retry_validates_other_modes_before_reusing_current_mode() {
    let (_db, worker) = test_worker_with_active_limit(2);
    let mut disabled = sample_artifact();
    disabled.encryption = None;
    let disabled_key =
        pull_artifact_dedup_key(&disabled.artifact_id, MaterializationMode::Disabled);
    worker
        .submit(
            PULL_ARTIFACT_KIND,
            &disabled.to_json(),
            Some(&disabled.subject_id),
            Some(&disabled_key),
        )
        .unwrap();

    let mut divergent_shadow = disabled.clone();
    divergent_shadow.materialization_mode = MaterializationMode::Shadow;
    divergent_shadow.entries = vec![entry("memfile", "s3://b/snap/OTHER?region=us-east-2")];
    let shadow_key =
        pull_artifact_dedup_key(&divergent_shadow.artifact_id, MaterializationMode::Shadow);
    worker
        .submit(
            PULL_ARTIFACT_KIND,
            &divergent_shadow.to_json(),
            Some(&divergent_shadow.subject_id),
            Some(&shadow_key),
        )
        .unwrap();

    let error = classify_pull_artifact_retry(
        &worker,
        ArtifactRetryIdentity::legacy(&disabled.artifact_id),
        MaterializationMode::Disabled,
        &disabled.entries,
        None,
        None,
        |_| true,
    )
    .expect_err("a current-mode hit must not hide a divergent artifact mode");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

#[tokio::test]
async fn pull_artifact_retry_only_reuses_the_requested_materialization_mode() {
    let (_db, worker) = test_worker();
    let mut disabled = sample_artifact();
    disabled.encryption = None;
    let disabled_key =
        pull_artifact_dedup_key(&disabled.artifact_id, MaterializationMode::Disabled);
    let disabled_job = worker
        .submit(
            PULL_ARTIFACT_KIND,
            &disabled.to_json(),
            Some(&disabled.subject_id),
            Some(&disabled_key),
        )
        .unwrap();

    assert!(
        classify_pull_artifact_retry(
            &worker,
            ArtifactRetryIdentity::legacy(&disabled.artifact_id),
            MaterializationMode::Shadow,
            &disabled.entries,
            None,
            None,
            |_| true,
        )
        .unwrap()
        .is_none(),
        "an equivalent artifact with a different layout contract must not be reused"
    );
    assert_eq!(
        classify_pull_artifact_retry(
            &worker,
            ArtifactRetryIdentity::legacy(&disabled.artifact_id),
            MaterializationMode::Disabled,
            &disabled.entries,
            None,
            None,
            |_| true,
        )
        .unwrap()
        .map(|job| job.job_id),
        Some(disabled_job),
        "an equivalent artifact with the requested layout contract remains idempotent"
    );
}

#[tokio::test]
async fn pull_artifact_retry_blocks_incompatible_legacy_live_job() {
    let (_db, worker) = test_worker();
    let mut legacy = sample_artifact();
    legacy.encryption = None;
    legacy.entries = vec![entry("rootfs", "s3://b/snap/rootfs?region=us-east-2")];
    legacy.materialization_mode = MaterializationMode::Enabled;
    let legacy_key = pull_artifact_dedup_key(&legacy.artifact_id, MaterializationMode::Enabled);
    worker
        .submit(
            PULL_ARTIFACT_KIND,
            &legacy.to_json(),
            Some(&legacy.subject_id),
            Some(&legacy_key),
        )
        .unwrap();
    let scoped_assignment = MaterializationAssignment {
        mode: MaterializationMode::Enabled,
        rootfs_mode: Some(MaterializationMode::Enabled),
    };

    let error = classify_pull_artifact_retry(
        &worker,
        ArtifactRetryIdentity::legacy(&legacy.artifact_id),
        scoped_assignment,
        &legacy.entries,
        None,
        None,
        |_| true,
    )
    .expect_err("a scoped retry must not enqueue beside an incompatible legacy live job");

    assert_eq!(error.code(), tonic::Code::Unavailable);
    let count = worker.list_jobs(None, None, u32::MAX).unwrap().len();
    assert_eq!(count, 1, "the retry must not enqueue duplicate work");
}

#[tokio::test]
async fn pull_artifact_retry_reuses_compatible_legacy_dense_job() {
    let (_db, worker) = test_worker();
    let mut legacy = sample_artifact();
    legacy.encryption = None;
    legacy.entries = vec![entry("rootfs", "s3://b/snap/rootfs?region=us-east-2")];
    let legacy_key = pull_artifact_dedup_key(&legacy.artifact_id, MaterializationMode::Disabled);
    let legacy_job = worker
        .submit(
            PULL_ARTIFACT_KIND,
            &legacy.to_json(),
            Some(&legacy.subject_id),
            Some(&legacy_key),
        )
        .unwrap();
    let scoped_assignment = MaterializationAssignment {
        mode: MaterializationMode::Disabled,
        rootfs_mode: Some(MaterializationMode::Disabled),
    };

    let reused = classify_pull_artifact_retry(
        &worker,
        ArtifactRetryIdentity::legacy(&legacy.artifact_id),
        scoped_assignment,
        &legacy.entries,
        None,
        None,
        |_| true,
    )
    .unwrap()
    .expect("a dense scoped retry is compatible with the legacy dense job");

    assert_eq!(reused.job_id, legacy_job);
}

#[tokio::test]
async fn pull_artifact_retry_allows_scoped_job_after_incompatible_legacy_completes() {
    let (db, worker) = test_worker();
    let mut legacy = sample_artifact();
    legacy.encryption = None;
    legacy.entries = vec![entry("rootfs", "s3://b/snap/rootfs?region=us-east-2")];
    legacy.materialization_mode = MaterializationMode::Enabled;
    let legacy_key = pull_artifact_dedup_key(&legacy.artifact_id, MaterializationMode::Enabled);
    let legacy_job = worker
        .submit(
            PULL_ARTIFACT_KIND,
            &legacy.to_json(),
            Some(&legacy.subject_id),
            Some(&legacy_key),
        )
        .unwrap();
    {
        let conn = db.lock().unwrap();
        assert!(pplx_space_common_jobs::db::mark_job_running(conn.raw(), &legacy_job).unwrap());
        assert!(pplx_space_common_jobs::db::complete_job(conn.raw(), &legacy_job, 0).unwrap());
    }
    let scoped_assignment = MaterializationAssignment {
        mode: MaterializationMode::Enabled,
        rootfs_mode: Some(MaterializationMode::Enabled),
    };

    assert!(
        classify_pull_artifact_retry(
            &worker,
            ArtifactRetryIdentity::legacy(&legacy.artifact_id),
            scoped_assignment,
            &legacy.entries,
            None,
            None,
            |_| true,
        )
        .unwrap()
        .is_none(),
        "an incompatible legacy job must stop blocking once it is terminal"
    );
}

#[tokio::test]
async fn submit_pull_persists_explicit_snapshot_artifact_for_opaque_path() {
    let (_db, worker) = test_worker();
    let req = PullFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        s3_uri: "s3://bucket/snapshots/a/memfile?region=us-east-2".to_string(),
        local_path: "/space/cache/replacements/download-7b47".to_string(),
        snapshot_artifact: ProtoSnapshotArtifact::Memory as i32,
        ..Default::default()
    };

    let job_id = submit_pull(&worker, &req, MaterializationMode::Disabled).unwrap();
    let job = worker.get_job(&job_id).unwrap().unwrap();
    let payload = TransferPayload::from_json(&job.payload).unwrap();

    assert_eq!(payload.snapshot_artifact, Some(SnapshotArtifact::Memory));
}

#[tokio::test]
async fn submit_pull_persists_and_versions_rootfs_assignment() {
    let (_db, worker) = test_worker();
    let req = PullFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        s3_uri: "s3://bucket/snapshots/a/rootfs?region=us-east-2".to_string(),
        local_path: "/space/cache/sandboxes/sbx/snapshot/rootfs".to_string(),
        snapshot_artifact: ProtoSnapshotArtifact::Unspecified as i32,
        ..Default::default()
    };
    let assignment = MaterializationAssignment {
        mode: MaterializationMode::Enabled,
        rootfs_mode: Some(MaterializationMode::Enabled),
    };

    let job_id = submit_pull(&worker, &req, assignment).unwrap();
    let job = worker.get_job(&job_id).unwrap().unwrap();
    let payload = TransferPayload::from_json(&job.payload).unwrap();
    assert_eq!(
        payload.rootfs_materialization_mode,
        Some(MaterializationMode::Enabled)
    );

    let legacy_key = dedup_key(
        PULL_KIND,
        &req.subject_id,
        &req.local_path,
        &req.s3_uri,
        req.raw,
        TransferDedupOptions {
            materialization_mode: MaterializationMode::Enabled,
            ..Default::default()
        },
    );
    assert!(
        worker
            .find_job_by_dedup_key(PULL_KIND, &legacy_key)
            .unwrap()
            .is_none(),
        "a rootfs request must not reuse a job keyed before scoped assignments existed"
    );
}

#[tokio::test]
async fn submit_pull_preserves_unspecified_artifact_for_canonical_path() {
    let (_db, worker) = test_worker();
    let req = PullFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        s3_uri: "s3://bucket/snapshots/a/snapshot.luks?region=us-east-2".to_string(),
        local_path: "/space/cache/sandboxes/sbx/snapshot/snapshot.luks".to_string(),
        snapshot_artifact: ProtoSnapshotArtifact::Unspecified as i32,
        ..Default::default()
    };

    let job_id = submit_pull(&worker, &req, MaterializationMode::Disabled).unwrap();
    let job = worker.get_job(&job_id).unwrap().unwrap();
    let payload = TransferPayload::from_json(&job.payload).unwrap();

    assert_eq!(payload.snapshot_artifact, None);
}

#[tokio::test]
async fn protected_priority_pull_is_admitted_when_default_band_is_full() {
    let (_db, worker) = test_worker();
    let request = |name: &str, priority: i32| PullFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        s3_uri: format!("s3://bucket/snapshots/a/{name}?region=us-east-2"),
        local_path: format!("/space/cache/sandboxes/sbx/snapshot/{name}"),
        priority,
        ..Default::default()
    };

    let first_normal = submit_pull(
        &worker,
        &request("memory", 0),
        MaterializationMode::Disabled,
    );
    let second_normal = submit_pull(
        &worker,
        &request("rootfs", 0),
        MaterializationMode::Disabled,
    );
    let reserved = submit_pull(
        &worker,
        &request("control.json", 100),
        MaterializationMode::Disabled,
    );

    first_normal.unwrap();
    assert_eq!(
        second_normal.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    let reserved = reserved.unwrap();
    assert_eq!(
        worker.get_job(&reserved).unwrap().unwrap().priority.get(),
        100
    );
}

#[tokio::test]
async fn foreground_push_and_btrfs_push_jump_ahead_of_queued_background_pushes() {
    use pplx_space_volmgr_store::jobs::{JobError, JobExecutor, JobPriority};
    use tokio::sync::{Notify, mpsc};

    #[derive(Clone)]
    struct BlockingPushExecutor {
        started: mpsc::UnboundedSender<String>,
        release: Arc<Notify>,
    }

    #[tonic::async_trait]
    impl JobExecutor for BlockingPushExecutor {
        async fn execute(
            &self,
            job: &pplx_space_volmgr_store::jobs::Job,
            _cancellation: tokio_util::sync::CancellationToken,
        ) -> Result<i64, JobError> {
            let _ = self.started.send(format!("{}:{}", job.kind, job.job_id));
            self.release.notified().await;
            Ok(0)
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join(TEST_DB);
    pplx_space_volmgr_store::database::migrate(&db_path)
        .await
        .unwrap();
    let conn = crate::db::open(db_path.to_str().unwrap()).unwrap();
    let db = SharedConnection::new(conn);
    let staging = StagingDir::ensure(temp.path().join("staging")).unwrap();
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let worker = db.background_worker(
        BlockingPushExecutor {
            started: started_tx,
            release: Arc::clone(&release),
        },
        WorkerConfig::new(1, Duration::from_secs(60), 1)
            .with_kind_concurrency(PUSH_KIND, 1)
            .with_kind_priority_bands(PUSH_KIND, [PriorityBand::new(JobPriority::new(100), 1, 1)])
            .with_kind_concurrency(crate::btrfs_push::KIND, 1)
            .with_kind_priority_bands(
                crate::btrfs_push::KIND,
                [PriorityBand::new(JobPriority::new(100), 1, 1)],
            ),
    );

    let src1 = temp.path().join("bg1.bin");
    let src2 = temp.path().join("bg2.bin");
    let src3 = temp.path().join("fg.bin");
    std::fs::write(&src1, b"bg1").unwrap();
    std::fs::write(&src2, b"bg2").unwrap();
    std::fs::write(&src3, b"fg").unwrap();

    let push_req = |path: &Path, key: &str, priority: i32| PushFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        local_path: path.to_string_lossy().into_owned(),
        s3_uri: format!("s3://bucket/{key}?region=us-east-2"),
        priority,
    };

    // Saturate the single default push slot with a background upload, then queue a second.
    let bg1 = super::transfers::submit_push(&worker, &staging, &push_req(&src1, "bg1", 0))
        .await
        .unwrap();
    assert_eq!(started_rx.recv().await.unwrap(), format!("push:{bg1}"));
    let bg2 = super::transfers::submit_push(&worker, &staging, &push_req(&src2, "bg2", 0))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), started_rx.recv())
            .await
            .is_err(),
        "second background push must wait while default push slot is saturated"
    );

    // Foreground push starts immediately on the reserved band slot.
    let fg = super::transfers::submit_push(
        &worker,
        &staging,
        &push_req(
            &src3,
            "fg",
            pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
            .await
            .expect("foreground push must jump ahead of queued background pushes")
            .unwrap(),
        format!("push:{fg}")
    );
    assert_eq!(worker.get_job(&bg2).unwrap().unwrap().priority.get(), 0);
    assert_eq!(
        worker.get_job(&fg).unwrap().unwrap().priority.get(),
        pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY
    );

    // Same proof for `push_btrfs_send`: saturate default slot, queue background,
    // verify foreground btrfs push runs immediately.
    let btrfs_bg1 = worker
        .submit_with_priority_and_duplicate_policy(
            crate::btrfs_push::KIND,
            "{}",
            Some("sandbox:bg1"),
            Some("btrfs-bg1"),
            JobPriority::new(0),
            pplx_space_volmgr_store::jobs::DuplicatePolicy::ReuseExistingOrCompleted,
        )
        .unwrap();
    assert_eq!(
        started_rx.recv().await.unwrap(),
        format!("push_btrfs_send:{btrfs_bg1}")
    );
    let _btrfs_bg2 = worker
        .submit_with_priority_and_duplicate_policy(
            crate::btrfs_push::KIND,
            "{}",
            Some("sandbox:bg2"),
            Some("btrfs-bg2"),
            JobPriority::new(0),
            pplx_space_volmgr_store::jobs::DuplicatePolicy::ReuseExistingOrCompleted,
        )
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), started_rx.recv())
            .await
            .is_err(),
        "second background btrfs push must wait"
    );
    let btrfs_fg = worker
        .submit_with_priority_and_duplicate_policy(
            crate::btrfs_push::KIND,
            "{}",
            Some("sandbox:fg"),
            Some("btrfs-fg"),
            JobPriority::new(pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY),
            pplx_space_volmgr_store::jobs::DuplicatePolicy::ReuseExistingOrCompleted,
        )
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
            .await
            .expect("foreground btrfs push must jump ahead of queued background pushes")
            .unwrap(),
        format!("push_btrfs_send:{btrfs_fg}")
    );

    release.notify_waiters();
}

#[test]
fn classify_artifact_retry_reuses_equivalent_live_job() {
    let art = sample_artifact();
    let kek = art.encryption.as_ref().unwrap();
    let kek_id = Some((
        &kek.organization_id,
        &kek.provider,
        &kek.master_key_identifier,
    ));
    // Same entries + KEK identity, push side (no wrap supplied) → reuse.
    let out = classify_artifact_retry(
        persisted_job("running", &art),
        &art.artifact_id,
        &art.entries,
        kek_id,
        None,
    )
    .expect("equivalent retry must not error")
    .expect("equivalent retry must reuse the existing job");
    assert_eq!(
        out.0.job_id.to_string(),
        "019d84bd-280d-7331-99c6-b63377f3a3a3"
    );
}

#[test]
fn classify_artifact_retry_mints_fresh_when_prior_attempt_failed() {
    let art = sample_artifact();
    // A terminally-failed prior attempt must NOT be returned as success.
    let out = classify_artifact_retry(
        persisted_job("failed", &art),
        &art.artifact_id,
        &art.entries,
        None,
        None,
    )
    .expect("failed prior attempt is not an error");
    assert!(out.is_none(), "failed prior attempt must mint a fresh job");
}

#[test]
fn classify_artifact_retry_rejects_divergent_entries() {
    let art = sample_artifact();
    let kek = art.encryption.as_ref().unwrap();
    let kek_id = Some((
        &kek.organization_id,
        &kek.provider,
        &kek.master_key_identifier,
    ));
    // Same artifact_id, different S3 destination for the entry → reject.
    let diverged = vec![entry("memfile", "s3://b/snap/OTHER?region=us-east-2")];
    match classify_artifact_retry(
        persisted_job("running", &art),
        &art.artifact_id,
        &diverged,
        kek_id,
        None,
    ) {
        Err(e) => assert_eq!(e.code(), tonic::Code::FailedPrecondition),
        Ok(_) => panic!("divergent entries must be rejected, not reused"),
    }
}

#[test]
fn artifact_retry_rejects_divergent_semantic_artifact() {
    let art = sample_artifact();
    let mut diverged = art.entries.clone();
    diverged[0].snapshot_artifact = Some(SnapshotArtifact::VmState);
    let encryption = art.encryption.as_ref().unwrap();

    assert!(!artifact_request_matches(
        &art,
        &diverged,
        Some((
            &encryption.organization_id,
            &encryption.provider,
            &encryption.master_key_identifier,
        )),
        None,
    ));
}

#[test]
fn artifact_retry_accepts_legacy_missing_identity_when_role_is_canonical() {
    let mut persisted = sample_artifact();
    persisted.entries[0].snapshot_artifact = None;
    let requested = sample_artifact();
    let encryption = persisted.encryption.as_ref().unwrap();

    assert!(artifact_request_matches(
        &persisted,
        &requested.entries,
        Some((
            &encryption.organization_id,
            &encryption.provider,
            &encryption.master_key_identifier,
        )),
        None,
    ));
}

#[test]
fn artifact_retry_rejects_missing_identity_for_opaque_role() {
    let mut persisted = sample_artifact();
    persisted.entries[0].role = "opaque-aad-role".to_string();
    persisted.entries[0].snapshot_artifact = None;
    let mut requested = persisted.entries.clone();
    requested[0].snapshot_artifact = Some(SnapshotArtifact::Memory);
    let encryption = persisted.encryption.as_ref().unwrap();

    assert!(!artifact_request_matches(
        &persisted,
        &requested,
        Some((
            &encryption.organization_id,
            &encryption.provider,
            &encryption.master_key_identifier,
        )),
        None,
    ));
}

#[test]
fn classify_artifact_retry_rejects_divergent_wrap_on_pull() {
    let art = sample_artifact();
    let kek = art.encryption.as_ref().unwrap();
    let kek_id = Some((
        &kek.organization_id,
        &kek.provider,
        &kek.master_key_identifier,
    ));
    // Pull supplies the wrap; a mismatch against the persisted wrap (e.g. a
    // stale id reused with a different DEK) must surface, not silently
    // execute the persisted wrap.
    match classify_artifact_retry(
        persisted_job("completed", &art),
        &art.artifact_id,
        &art.entries,
        kek_id,
        Some(&[9, 9, 9, 9]),
    ) {
        Err(e) => assert_eq!(e.code(), tonic::Code::FailedPrecondition),
        Ok(_) => panic!("wrap mismatch must be rejected, not reused"),
    }

    // Matching wrap → reuse.
    assert!(
        classify_artifact_retry(
            persisted_job("completed", &art),
            &art.artifact_id,
            &art.entries,
            kek_id,
            Some(&[1, 2, 3, 4]),
        )
        .unwrap()
        .is_some()
    );
}

/// A node-manager on a socket in `dir` that answers only
/// `GetBtrfsSendCapabilities`, with `supported`, until the test ends.
fn btrfs_send_node_manager(
    dir: &tempfile::TempDir,
    supported: bool,
) -> pplx_space_node_mgr_client::NodeManagerGrpcClient {
    use pplx_space_node_mgr_client::proto::{
        GetBtrfsSendCapabilitiesRequest, GetBtrfsSendCapabilitiesResponse,
    };
    let socket = dir.path().join("node-manager.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let rpc = tower::service_fn(
        move |request: http::Request<tonic::body::Body>| async move {
            Ok::<_, std::convert::Infallible>(
                if request.uri().path() == "/space.node.v1.NodeManager/GetBtrfsSendCapabilities" {
                    let answer = tower::service_fn(
                        move |_: Request<GetBtrfsSendCapabilitiesRequest>| async move {
                            Ok::<_, Status>(Response::new(GetBtrfsSendCapabilitiesResponse {
                                supported,
                                ..Default::default()
                            }))
                        },
                    );
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        GetBtrfsSendCapabilitiesResponse,
                        GetBtrfsSendCapabilitiesRequest,
                    >::default())
                    .unary(answer, request)
                    .await
                } else {
                    Status::unimplemented(request.uri().path().to_owned()).into_http()
                },
            )
        },
    );
    tokio::spawn(tonic::transport::Server::builder().serve_with_incoming(
        rpc,
        tokio_stream::wrappers::UnixListenerStream::new(listener),
    ));
    pplx_space_node_mgr_client::lazy_at(&socket)
}

/// Whether `get_push_capabilities` advertises btrfs-send pushes when the
/// service is configured for them and asks `node_manager`.
async fn advertises_btrfs_send(
    node_manager: pplx_space_node_mgr_client::NodeManagerGrpcClient,
) -> bool {
    let temp = tempfile::tempdir().unwrap();
    let mut service = test_service(&temp).await;
    service.btrfs_push_enabled = true;
    service.node_manager = Some(node_manager);
    service
        .get_push_capabilities(service_request(
            crate::proto::GetPushCapabilitiesRequest {},
            users::SPACE_SBXMGR,
        ))
        .await
        .unwrap()
        .into_inner()
        .btrfs_send
}

/// Sandbox-manager defers a capture's send only on this answer, so an
/// unreachable node-manager must read as no btrfs-send support. The socket
/// does not exist, so the call fails at once rather than at the 1 s bound.
#[tokio::test]
async fn push_capabilities_refuse_btrfs_send_when_node_manager_is_unreachable() {
    let sockets = tempfile::tempdir().unwrap();
    let absent = pplx_space_node_mgr_client::lazy_at(&sockets.path().join("absent.sock"));
    assert!(!advertises_btrfs_send(absent).await);
}

#[tokio::test]
async fn push_capabilities_refuse_btrfs_send_when_node_manager_does_not_support_it() {
    let sockets = tempfile::tempdir().unwrap();
    assert!(!advertises_btrfs_send(btrfs_send_node_manager(&sockets, false)).await);
}

#[tokio::test]
async fn push_capabilities_advertise_btrfs_send_when_node_manager_supports_it() {
    let sockets = tempfile::tempdir().unwrap();
    assert!(advertises_btrfs_send(btrfs_send_node_manager(&sockets, true)).await);
}

#[tokio::test]
async fn pull_btrfs_receive_rejects_template_manager_peer() {
    let temp = tempfile::tempdir().unwrap();
    let service = test_service(&temp).await;
    let scope = TransferScopeId::new();
    let req = crate::proto::PullBtrfsReceiveRequest {
        subject_id: "template:default".to_string(),
        s3_uri: "s3://bucket/rootfs.btrfs-send".to_string(),
        sandbox_id: "019e9000-0000-7000-8000-000000000099".to_string(),
        template_name: "default".to_string(),
        content_hash: "sha256:abcd".to_string(),
        restore_scope_id: scope.to_string(),
        environment: String::new(),
        priority: 1,
    };

    let err = service
        .pull_btrfs_receive(service_request(req, users::SPACE_TMPLMGR))
        .await
        .expect_err("space-tmplmgr must not be allowed to target sandbox btrfs receive");
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn cancel_transfer_by_scope_cancels_active_stream_receive_and_waits_for_teardown() {
    let temp = tempfile::tempdir().unwrap();
    let service = test_service(&temp).await;
    let scope = TransferScopeId::new();
    let subject =
        parse_subject("sandbox:019e9000-0000-7000-8000-000000000099").expect("sandbox subject");
    let (cancel, guard) = service
        .stream_receive_scopes
        .register(scope, subject.clone())
        .expect("register active stream receive");

    let service_for_cancel = service.clone();
    let cancel_task = tokio::spawn(async move {
        service_for_cancel
            .cancel_transfer(service_request(
                CancelTransferRequest {
                    selector: Some(CancelTransferSelector::TransferScopeId(scope.to_string())),
                },
                users::SPACE_SBXMGR,
            ))
            .await
    });

    cancel.cancelled().await;
    tokio::task::yield_now().await;
    assert!(
        !cancel_task.is_finished(),
        "cancel_transfer must not return before active stream receive teardown finishes"
    );

    drop(guard);
    cancel_task
        .await
        .expect("cancel task join")
        .expect("cancel_transfer ok");

    let late = service.stream_receive_scopes.register(scope, subject);
    assert!(
        matches!(late, Err(status) if status.code() == tonic::Code::Cancelled),
        "scope must stay retired against late streamed receives"
    );
}

#[tokio::test]
async fn cancel_transfer_empty_scope_from_template_manager_does_not_retire_sandbox_scope() {
    let temp = tempfile::tempdir().unwrap();
    let service = test_service(&temp).await;
    let scope = TransferScopeId::new();
    let subject =
        parse_subject("sandbox:019e9000-0000-7000-8000-000000000099").expect("sandbox subject");

    service
        .cancel_transfer(service_request(
            CancelTransferRequest {
                selector: Some(CancelTransferSelector::TransferScopeId(scope.to_string())),
            },
            users::SPACE_TMPLMGR,
        ))
        .await
        .expect("template-manager empty scope cancel is a no-op");

    let (_cancel, _guard) = service
        .stream_receive_scopes
        .register(scope, subject)
        .expect("template-manager must not pre-retire unused sandbox restore scopes");
}

#[tokio::test]
async fn dropped_pull_btrfs_receive_handler_keeps_scope_guard_until_node_stub_finishes() {
    use pplx_space_node_mgr_client::proto::{
        BtrfsReceiveInstanceResponse, BtrfsReceiveStreamRequest,
    };

    let temp = tempfile::tempdir().unwrap();
    pplx_space_volmgr_store::database::migrate(&temp.path().join(TEST_DB))
        .await
        .unwrap();

    // Local mock S3 serving a small uncompressed object.
    let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let payload = bytes::Bytes::from_static(b"btrfs-stream-mock-payload");
    let app = axum::Router::new().fallback({
        let payload = payload.clone();
        move |req: http::Request<axum::body::Body>| {
            let payload = payload.clone();
            async move {
                if req.method() == http::Method::HEAD {
                    http::Response::builder()
                        .status(http::StatusCode::OK)
                        .header(http::header::CONTENT_LENGTH, payload.len().to_string())
                        .header(http::header::ETAG, "\"etag-1\"")
                        .body(axum::body::Body::empty())
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(http::StatusCode::OK)
                        .header(http::header::CONTENT_LENGTH, payload.len().to_string())
                        .header(http::header::ETAG, "\"etag-1\"")
                        .body(axum::body::Body::from(payload))
                        .unwrap()
                }
            }
        }
    });
    tokio::spawn(async move {
        let _ = axum::serve(s3_listener, app).await;
    });

    // Downstream UDS node-manager stub whose BtrfsReceiveStream holds
    // completion on `release` even after client stream EOF / handler drop.
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let sockets = tempfile::tempdir().unwrap();
    let socket = sockets.path().join("node-manager-stub.sock");
    let uds_listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let rpc = tower::service_fn({
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        move |request: http::Request<tonic::body::Body>| {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                Ok::<_, std::convert::Infallible>(
                    if request.uri().path() == "/space.node.v1.NodeManager/BtrfsReceiveStream" {
                        let handler = tower::service_fn(
                            move |mut req: Request<tonic::Streaming<BtrfsReceiveStreamRequest>>| {
                                let entered = Arc::clone(&entered);
                                let release = Arc::clone(&release);
                                async move {
                                    // Consume the header message so the receive is active.
                                    let _ = req.get_mut().message().await;
                                    entered.notify_one();
                                    release.notified().await;
                                    Ok::<_, Status>(Response::new(BtrfsReceiveInstanceResponse {}))
                                }
                            },
                        );
                        tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                            BtrfsReceiveInstanceResponse,
                            BtrfsReceiveStreamRequest,
                        >::default())
                        .client_streaming(handler, request)
                        .await
                    } else {
                        http::Response::builder()
                            .status(http::StatusCode::NOT_FOUND)
                            .body(tonic::body::Body::empty())
                            .unwrap()
                    },
                )
            }
        }
    });
    tokio::spawn(tonic::transport::Server::builder().serve_with_incoming(
        rpc,
        tokio_stream::wrappers::UnixListenerStream::new(uds_listener),
    ));

    let executor_config = TransferExecutorConfig {
        static_credentials: Some(pplx_space_object_store::ObjectCredentials {
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            session_token: None,
        }),
        ..TransferExecutorConfig::default()
    };
    let db_path = temp.path().join(TEST_DB);
    let mut service = VolumeManagerService::new(
        db_path.to_str().expect("utf8 db path"),
        temp.path().join("staging"),
        VolumeManagerServiceConfig {
            push_concurrency: 1,
            push_priority_bands: Vec::new(),
            pull_concurrency: 1,
            pull_priority_bands: Vec::new(),
            transfer_timeout: Duration::from_secs(5),
            max_attempts: 1,
            executor: executor_config,
        },
    )
    .expect("create service");
    service.node_manager = Some(pplx_space_node_mgr_client::lazy_at(&socket));

    let scope = TransferScopeId::new();
    let req = crate::proto::PullBtrfsReceiveRequest {
        subject_id: "sandbox:019e9000-0000-7000-8000-000000000099".to_string(),
        s3_uri: format!(
            "s3://bucket/rootfs.btrfs-send?region=us-east-1&endpoint=http://{s3_addr}&path_style=true"
        ),
        sandbox_id: "019e9000-0000-7000-8000-000000000099".to_string(),
        template_name: "default".to_string(),
        content_hash: "sha256:abcd".to_string(),
        restore_scope_id: scope.to_string(),
        environment: String::new(),
        priority: 1,
    };

    // Start the RPC handler and abort/drop it while the downstream stub is
    // still holding completion.
    let service_for_pull = service.clone();
    let handler_task = tokio::spawn(async move {
        service_for_pull
            .pull_btrfs_receive(service_request(req, users::SPACE_SBXMGR))
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("stub node-manager should receive stream header");
    handler_task.abort();
    let _ = handler_task.await;

    // Both transfer admission and the stream-receive registry must remain
    // non-idle after handler drop until the supervised teardown completes, so
    // handoff never releases ownership prematurely.
    assert!(
        !service
            .transfer_admission()
            .wait_for_idle(Duration::from_millis(30))
            .await,
        "transfer admission lease must stay held by the supervised task until teardown completes"
    );
    assert!(
        !service
            .stream_receive_scopes()
            .wait_for_idle(Duration::from_millis(30))
            .await,
        "stream receive registry must remain non-idle until teardown completes"
    );

    // CancelTransfer for the scope must wait until the downstream stub finishes.
    let service_for_cancel = service.clone();
    let cancel_task = tokio::spawn(async move {
        service_for_cancel
            .cancel_transfer(service_request(
                CancelTransferRequest {
                    selector: Some(CancelTransferSelector::TransferScopeId(scope.to_string())),
                },
                users::SPACE_SBXMGR,
            ))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !cancel_task.is_finished(),
        "cancel_transfer must remain blocked while supervised node-manager receive is still running"
    );

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), cancel_task)
        .await
        .expect("cancel_transfer should complete once downstream stub finishes")
        .expect("cancel task join")
        .expect("cancel_transfer ok");
    assert!(
        service
            .transfer_admission()
            .wait_for_idle(Duration::from_secs(1))
            .await,
        "transfer admission must become idle once supervised teardown completes"
    );
    assert!(
        service
            .stream_receive_scopes()
            .wait_for_idle(Duration::from_secs(1))
            .await,
        "stream receive registry must become idle once supervised teardown completes"
    );
}

#[tokio::test]
async fn slow_node_teardown_fails_concurrent_and_subsequent_cancel_transfer() {
    use pplx_space_node_mgr_client::proto::{
        BtrfsReceiveInstanceResponse, BtrfsReceiveStreamRequest,
    };

    let temp = tempfile::tempdir().unwrap();
    pplx_space_volmgr_store::database::migrate(&temp.path().join(TEST_DB))
        .await
        .unwrap();

    let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let payload = bytes::Bytes::from_static(b"btrfs-stream-mock-payload");
    let app = axum::Router::new().fallback({
        let payload = payload.clone();
        move |req: http::Request<axum::body::Body>| {
            let payload = payload.clone();
            async move {
                if req.method() == http::Method::HEAD {
                    http::Response::builder()
                        .status(http::StatusCode::OK)
                        .header(http::header::CONTENT_LENGTH, payload.len().to_string())
                        .header(http::header::ETAG, "\"etag-1\"")
                        .body(axum::body::Body::empty())
                        .unwrap()
                } else {
                    http::Response::builder()
                        .status(http::StatusCode::OK)
                        .header(http::header::CONTENT_LENGTH, payload.len().to_string())
                        .header(http::header::ETAG, "\"etag-1\"")
                        .body(axum::body::Body::from(payload))
                        .unwrap()
                }
            }
        }
    });
    tokio::spawn(async move {
        let _ = axum::serve(s3_listener, app).await;
    });

    // Downstream UDS node-manager stub that never releases within
    // `stream_teardown_timeout`, simulating a hung btrfs receive teardown.
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let sockets = tempfile::tempdir().unwrap();
    let socket = sockets.path().join("node-manager-slow-stub.sock");
    let uds_listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let rpc = tower::service_fn({
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        move |request: http::Request<tonic::body::Body>| {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                Ok::<_, std::convert::Infallible>(
                    if request.uri().path() == "/space.node.v1.NodeManager/BtrfsReceiveStream" {
                        let handler = tower::service_fn(
                            move |mut req: Request<tonic::Streaming<BtrfsReceiveStreamRequest>>| {
                                let entered = Arc::clone(&entered);
                                let release = Arc::clone(&release);
                                async move {
                                    let _ = req.get_mut().message().await;
                                    entered.notify_one();
                                    release.notified().await;
                                    Ok::<_, Status>(Response::new(BtrfsReceiveInstanceResponse {}))
                                }
                            },
                        );
                        tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                            BtrfsReceiveInstanceResponse,
                            BtrfsReceiveStreamRequest,
                        >::default())
                        .client_streaming(handler, request)
                        .await
                    } else {
                        http::Response::builder()
                            .status(http::StatusCode::NOT_FOUND)
                            .body(tonic::body::Body::empty())
                            .unwrap()
                    },
                )
            }
        }
    });
    tokio::spawn(tonic::transport::Server::builder().serve_with_incoming(
        rpc,
        tokio_stream::wrappers::UnixListenerStream::new(uds_listener),
    ));

    let executor_config = TransferExecutorConfig {
        static_credentials: Some(pplx_space_object_store::ObjectCredentials {
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            session_token: None,
        }),
        ..TransferExecutorConfig::default()
    };
    let db_path = temp.path().join(TEST_DB);
    let mut service = VolumeManagerService::new(
        db_path.to_str().expect("utf8 db path"),
        temp.path().join("staging"),
        VolumeManagerServiceConfig {
            push_concurrency: 1,
            push_priority_bands: Vec::new(),
            pull_concurrency: 1,
            pull_priority_bands: Vec::new(),
            transfer_timeout: Duration::from_secs(5),
            max_attempts: 1,
            executor: executor_config,
        },
    )
    .expect("create service");
    service.node_manager = Some(pplx_space_node_mgr_client::lazy_at(&socket));
    service.stream_teardown_timeout = Duration::from_millis(80);

    let scope = TransferScopeId::new();
    let req = crate::proto::PullBtrfsReceiveRequest {
        subject_id: "sandbox:019e9000-0000-7000-8000-000000000099".to_string(),
        s3_uri: format!(
            "s3://bucket/rootfs.btrfs-send?region=us-east-1&endpoint=http://{s3_addr}&path_style=true"
        ),
        sandbox_id: "019e9000-0000-7000-8000-000000000099".to_string(),
        template_name: "default".to_string(),
        content_hash: "sha256:abcd".to_string(),
        restore_scope_id: scope.to_string(),
        environment: String::new(),
        priority: 1,
    };

    let service_for_pull = service.clone();
    let req_clone = req.clone();
    let handler_task = tokio::spawn(async move {
        service_for_pull
            .pull_btrfs_receive(service_request(req_clone, users::SPACE_SBXMGR))
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("stub node-manager should receive stream header");
    handler_task.abort();
    let _ = handler_task.await;

    // Concurrent CancelTransfer must fail with Aborted once teardown times out.
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        service.cancel_transfer(service_request(
            CancelTransferRequest {
                selector: Some(CancelTransferSelector::TransferScopeId(scope.to_string())),
            },
            users::SPACE_SBXMGR,
        )),
    )
    .await
    .expect("cancel_transfer should not hang past teardown timeout")
    .expect_err("unconfirmed teardown must fail concurrent cancel_transfer");
    assert_eq!(err.code(), tonic::Code::Aborted);

    // Subsequent CancelTransfer calls for the same scope must also fail closed.
    let subsequent_err = service
        .cancel_transfer(service_request(
            CancelTransferRequest {
                selector: Some(CancelTransferSelector::TransferScopeId(scope.to_string())),
            },
            users::SPACE_SBXMGR,
        ))
        .await
        .expect_err("unconfirmed teardown must fail subsequent cancel_transfer calls");
    assert_eq!(subsequent_err.code(), tonic::Code::Aborted);

    // Template-manager must still be rejected by subject authorization on the
    // unconfirmed sandbox scope.
    let unauthorized_err = service
        .cancel_transfer(service_request(
            CancelTransferRequest {
                selector: Some(CancelTransferSelector::TransferScopeId(scope.to_string())),
            },
            users::SPACE_TMPLMGR,
        ))
        .await
        .expect_err("template-manager must not cancel sandbox unconfirmed scope");
    assert_eq!(unauthorized_err.code(), tonic::Code::PermissionDenied);

    // Late PullBtrfsReceive for the scope must be rejected as Cancelled.
    let late_err = service
        .pull_btrfs_receive(service_request(req, users::SPACE_SBXMGR))
        .await
        .expect_err("late pull_btrfs_receive must fail closed on unconfirmed scope");
    assert_eq!(late_err.code(), tonic::Code::Cancelled);

    release.notify_one();
}

#[tokio::test]
async fn pull_btrfs_receive_honors_pull_concurrency_and_priority_bands() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pplx_space_node_mgr_client::proto::{
        BtrfsReceiveInstanceResponse, BtrfsReceiveStreamRequest,
    };

    let temp = tempfile::tempdir().unwrap();
    pplx_space_volmgr_store::database::migrate(&temp.path().join(TEST_DB))
        .await
        .unwrap();
    let payload: Vec<u8> = b"btrfs-stream\n".to_vec();

    let low1_started = Arc::new(tokio::sync::Notify::new());
    let release_low1 = Arc::new(tokio::sync::Notify::new());
    let low2_started = Arc::new(AtomicUsize::new(0));
    let high1_started = Arc::new(AtomicUsize::new(0));

    let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let app = axum::Router::new().fallback({
        let payload = payload.clone();
        let low1_started = Arc::clone(&low1_started);
        let release_low1 = Arc::clone(&release_low1);
        let low2_started = Arc::clone(&low2_started);
        let high1_started = Arc::clone(&high1_started);
        move |req: axum::http::Request<axum::body::Body>| {
            let payload = payload.clone();
            let low1_started = Arc::clone(&low1_started);
            let release_low1 = Arc::clone(&release_low1);
            let low2_started = Arc::clone(&low2_started);
            let high1_started = Arc::clone(&high1_started);
            async move {
                let path = req.uri().path().to_string();
                let is_head = req.method() == axum::http::Method::HEAD;
                if !is_head {
                    if path.ends_with("/low-1") {
                        low1_started.notify_one();
                        release_low1.notified().await;
                    } else if path.ends_with("/low-2") {
                        low2_started.fetch_add(1, Ordering::SeqCst);
                    } else if path.ends_with("/high-1") {
                        high1_started.fetch_add(1, Ordering::SeqCst);
                    }
                }
                let body = if is_head {
                    axum::body::Body::empty()
                } else {
                    axum::body::Body::from(payload)
                };
                axum::http::Response::builder()
                    .status(axum::http::StatusCode::OK)
                    .header(axum::http::header::CONTENT_LENGTH, "13")
                    .body(body)
                    .unwrap()
            }
        }
    });
    tokio::spawn(async move {
        let _ = axum::serve(s3_listener, app).await;
    });

    // Fast UDS node-manager stub that drains each incoming stream and returns Ok.
    let sockets = tempfile::tempdir().unwrap();
    let socket = sockets.path().join("node-manager-fast-stub.sock");
    let uds_listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let rpc = tower::service_fn(
        move |request: http::Request<tonic::body::Body>| async move {
            Ok::<_, std::convert::Infallible>(
                if request.uri().path() == "/space.node.v1.NodeManager/BtrfsReceiveStream" {
                    let handler = tower::service_fn(
                        move |mut req: Request<tonic::Streaming<BtrfsReceiveStreamRequest>>| async move {
                            while let Ok(Some(_)) = req.get_mut().message().await {}
                            Ok::<_, Status>(Response::new(BtrfsReceiveInstanceResponse {}))
                        },
                    );
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        BtrfsReceiveInstanceResponse,
                        BtrfsReceiveStreamRequest,
                    >::default())
                    .client_streaming(handler, request)
                    .await
                } else {
                    http::Response::builder()
                        .status(http::StatusCode::NOT_FOUND)
                        .body(tonic::body::Body::empty())
                        .unwrap()
                },
            )
        },
    );
    tokio::spawn(tonic::transport::Server::builder().serve_with_incoming(
        rpc,
        tokio_stream::wrappers::UnixListenerStream::new(uds_listener),
    ));

    let executor_config = TransferExecutorConfig {
        codec_concurrency: 2,
        static_credentials: Some(pplx_space_object_store::ObjectCredentials {
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            session_token: None,
        }),
        ..TransferExecutorConfig::default()
    };
    let db_path = temp.path().join(TEST_DB);
    let mut service = VolumeManagerService::new(
        db_path.to_str().expect("utf8 db path"),
        temp.path().join("staging"),
        VolumeManagerServiceConfig {
            push_concurrency: 1,
            push_priority_bands: Vec::new(),
            pull_concurrency: 1,
            pull_priority_bands: vec![PriorityBand::new(JobPriority::new(100), 1, 1)],
            transfer_timeout: Duration::from_secs(5),
            max_attempts: 1,
            executor: executor_config,
        },
    )
    .expect("create service");
    service.node_manager = Some(pplx_space_node_mgr_client::lazy_at(&socket));

    let make_req = move |key: &str, priority: i32| crate::proto::PullBtrfsReceiveRequest {
        subject_id: "sandbox:019e9000-0000-7000-8000-000000000099".to_string(),
        s3_uri: format!(
            "s3://bucket/{key}?region=us-east-1&endpoint=http://{s3_addr}&path_style=true"
        ),
        sandbox_id: "019e9000-0000-7000-8000-000000000099".to_string(),
        template_name: "default".to_string(),
        content_hash: "sha256:abcd".to_string(),
        restore_scope_id: TransferScopeId::new().to_string(),
        environment: String::new(),
        priority,
    };

    // Start low-1 and wait until it is actively downloading inside the default pull slot.
    let svc1 = service.clone();
    let low1_task = tokio::spawn(async move {
        svc1.pull_btrfs_receive(service_request(make_req("low-1", 0), users::SPACE_SBXMGR))
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), low1_started.notified())
        .await
        .expect("low-1 should acquire default pull slot and start download");

    // Start low-2 at the same priority; with pull_concurrency = 1 it must wait
    // even though codec_concurrency = 2.
    let svc2 = service.clone();
    let low2_task = tokio::spawn(async move {
        svc2.pull_btrfs_receive(service_request(make_req("low-2", 0), users::SPACE_SBXMGR))
            .await
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        low2_started.load(Ordering::SeqCst),
        0,
        "second low-priority streamed receive must wait behind pull_concurrency = 1"
    );

    // High-priority receive enters the reserved priority band immediately while
    // low-1 still holds the default slot.
    let high_resp = tokio::time::timeout(
        Duration::from_secs(5),
        service.pull_btrfs_receive(service_request(
            make_req("high-1", 100),
            users::SPACE_SBXMGR,
        )),
    )
    .await
    .expect("high-priority streamed receive should not block behind low-1")
    .expect("high-priority streamed receive should succeed");
    assert_eq!(high_resp.into_inner().stream_bytes, 13);
    assert_eq!(high1_started.load(Ordering::SeqCst), 1);
    assert_eq!(
        low2_started.load(Ordering::SeqCst),
        0,
        "low-2 must still be queued until low-1 releases the default pull slot"
    );

    // Releasing low-1 frees the default pull slot so low-2 completes.
    release_low1.notify_one();
    let low1_resp = tokio::time::timeout(Duration::from_secs(5), low1_task)
        .await
        .expect("low-1 join timeout")
        .expect("low-1 join")
        .expect("low-1 ok");
    assert_eq!(low1_resp.into_inner().stream_bytes, 13);

    let low2_resp = tokio::time::timeout(Duration::from_secs(5), low2_task)
        .await
        .expect("low-2 join timeout")
        .expect("low-2 join")
        .expect("low-2 ok");
    assert_eq!(low2_resp.into_inner().stream_bytes, 13);
    assert_eq!(low2_started.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn pull_btrfs_receive_treats_node_deadline_exceeded_as_unconfirmed_teardown() {
    use pplx_space_node_mgr_client::proto::{
        BtrfsReceiveInstanceResponse, BtrfsReceiveStreamRequest,
    };

    let temp = tempfile::tempdir().unwrap();
    pplx_space_volmgr_store::database::migrate(&temp.path().join(TEST_DB))
        .await
        .unwrap();
    let payload: Vec<u8> = b"btrfs-stream\n".to_vec();

    let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = s3_listener.local_addr().unwrap();
    let app = axum::Router::new().fallback({
        let payload = payload.clone();
        move |req: axum::http::Request<axum::body::Body>| {
            let payload = payload.clone();
            async move {
                let body = if req.method() == axum::http::Method::HEAD {
                    axum::body::Body::empty()
                } else {
                    axum::body::Body::from(payload)
                };
                axum::http::Response::builder()
                    .status(axum::http::StatusCode::OK)
                    .header(axum::http::header::CONTENT_LENGTH, "13")
                    .body(body)
                    .unwrap()
            }
        }
    });
    tokio::spawn(async move {
        let _ = axum::serve(s3_listener, app).await;
    });

    // UDS node-manager stub returning DeadlineExceeded as MethodTimeoutLayer
    // does when dropping the handler at the RPC timeout boundary.
    let sockets = tempfile::tempdir().unwrap();
    let socket = sockets.path().join("node-manager-deadline-stub.sock");
    let uds_listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let rpc = tower::service_fn(
        move |request: http::Request<tonic::body::Body>| async move {
            Ok::<_, std::convert::Infallible>(
                if request.uri().path() == "/space.node.v1.NodeManager/BtrfsReceiveStream" {
                    let handler = tower::service_fn(
                        move |mut req: Request<tonic::Streaming<BtrfsReceiveStreamRequest>>| async move {
                            while let Ok(Some(_)) = req.get_mut().message().await {}
                            Err::<Response<BtrfsReceiveInstanceResponse>, Status>(
                                Status::deadline_exceeded("node-manager RPC timeout"),
                            )
                        },
                    );
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        BtrfsReceiveInstanceResponse,
                        BtrfsReceiveStreamRequest,
                    >::default())
                    .client_streaming(handler, request)
                    .await
                } else {
                    http::Response::builder()
                        .status(http::StatusCode::NOT_FOUND)
                        .body(tonic::body::Body::empty())
                        .unwrap()
                },
            )
        },
    );
    tokio::spawn(tonic::transport::Server::builder().serve_with_incoming(
        rpc,
        tokio_stream::wrappers::UnixListenerStream::new(uds_listener),
    ));

    let executor_config = TransferExecutorConfig {
        static_credentials: Some(pplx_space_object_store::ObjectCredentials {
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            session_token: None,
        }),
        ..TransferExecutorConfig::default()
    };
    let db_path = temp.path().join(TEST_DB);
    let mut service = VolumeManagerService::new(
        db_path.to_str().expect("utf8 db path"),
        temp.path().join("staging"),
        VolumeManagerServiceConfig {
            push_concurrency: 1,
            push_priority_bands: Vec::new(),
            pull_concurrency: 1,
            pull_priority_bands: Vec::new(),
            transfer_timeout: Duration::from_secs(5),
            max_attempts: 1,
            executor: executor_config,
        },
    )
    .expect("create service");
    service.node_manager = Some(pplx_space_node_mgr_client::lazy_at(&socket));

    let scope = TransferScopeId::new();
    let req = crate::proto::PullBtrfsReceiveRequest {
        subject_id: "sandbox:019e9000-0000-7000-8000-000000000099".to_string(),
        s3_uri: format!(
            "s3://bucket/rootfs.btrfs-send?region=us-east-1&endpoint=http://{s3_addr}&path_style=true"
        ),
        sandbox_id: "019e9000-0000-7000-8000-000000000099".to_string(),
        template_name: "default".to_string(),
        content_hash: "sha256:abcd".to_string(),
        restore_scope_id: scope.to_string(),
        environment: String::new(),
        priority: 1,
    };

    let err = service
        .pull_btrfs_receive(service_request(req, users::SPACE_SBXMGR))
        .await
        .expect_err("node-manager DeadlineExceeded must fail closed");
    assert_eq!(
        err.code(),
        tonic::Code::Aborted,
        "node-manager DeadlineExceeded must downgrade to non-fallback Aborted"
    );

    let cancel_err = service
        .cancel_transfer(service_request(
            CancelTransferRequest {
                selector: Some(CancelTransferSelector::TransferScopeId(scope.to_string())),
            },
            users::SPACE_SBXMGR,
        ))
        .await
        .expect_err("unconfirmed DeadlineExceeded teardown must fail subsequent cancel_transfer");
    assert_eq!(cancel_err.code(), tonic::Code::Aborted);
}

#[tokio::test]
async fn attach_is_refused_where_byok_is_required() {
    let temp = tempfile::tempdir().expect("tempdir");
    let mut service = test_service(&temp).await;
    let sandbox = "00000000-0000-4000-8000-000000000001";
    for (byok_key_id, switch) in [(Some("key-1".to_string()), false), (None, true)] {
        service.byok_volume_encryption = switch;
        let refused = VolumeManager::attach_volume(
            &service,
            root_request(AttachVolumeRequest {
                sandbox_id: sandbox.to_string(),
                user_email: "test@example.com".to_string(),
                volume: Some(VolumeSpec {
                    name: "data".to_string(),
                    s3_bucket: "bucket".to_string(),
                    s3_prefix: String::new(),
                    s3_region: "us-east-1".to_string(),
                    read_only: true,
                    byok_key_id,
                }),
            }),
        )
        .await
        .expect_err("attach must be refused");
        assert_eq!(refused.code(), tonic::Code::Unimplemented);
        let attached = VolumeManager::list_volumes(
            &service,
            root_request(crate::proto::ListVolumesRequest {
                sandbox_id: sandbox.to_string(),
            }),
        )
        .await
        .expect("list");
        assert_eq!(attached.into_inner().volumes, Vec::new());
    }
}
