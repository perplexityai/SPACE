//! Characterization of the artifact-backup admission, network-policy, and
//! `Kill` handler contracts that are reachable without host runtime state.
//!
//! Fixtures fail closed: no case reaches the host's node-manager, vol-mgr, the
//! template-manager socket, or a real cluster-api endpoint; a test that
//! scripts node-manager serves its own. Under regression, `Kill` is the
//! exception: if the restart drain stops refusing at cleanup
//! admission, a fatal signal to a started or paused row attempts its
//! node-manager dispatch before the refusal bound fails the test.

use super::{ArtifactBackupHandoff, ArtifactBackupSubmission, SubmitSuspendSnapshotOutcome};
use crate::db::PolicyAuthority;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::proto::enqueue_artifact_backup_request::Source;
use crate::service::activation_support::internal_request;
use crate::service::network_policy::EffectiveNetworkPolicy;
use crate::service::tests::service_tests::insert_test_sandbox;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_net_common::proto as policy_proto;
use pplx_space_rpc_contracts::node_drain_signals::{
    REUPLOAD_ARTIFACT_MISSING_MARKER, REUPLOAD_SANDBOX_UNKNOWN_MARKER,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::SuspendSnapshotFormat;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, BackupAttemptId, LocalArtifactId, SnapshotName,
};
use std::ffi::OsStr;
use std::sync::Arc;

/// Environment of a node wired to a cluster API through the given endpoint and
/// static token, with the token file pointing at a missing test-owned path.
/// Every cluster-api connect therefore fails at the token probe, before it
/// dials the (unused) loopback endpoint.
fn cluster_api_env<'a>(
    endpoint: &'a str,
    token: &'a str,
    token_path: &'a std::path::Path,
) -> Vec<(&'static str, Option<&'a OsStr>)> {
    vec![
        (
            pplx_space_node_api_client::cluster::CLUSTER_API_ENDPOINT_ENV,
            Some(OsStr::new(endpoint)),
        ),
        (
            pplx_space_node_api_client::cluster::CLUSTER_API_ENDPOINT_ENV_LEGACY,
            None,
        ),
        (
            pplx_space_bearer_token::SPACE_INTERNAL_TOKEN_ENV,
            Some(OsStr::new(token)),
        ),
        (
            pplx_space_bearer_token::SPACE_CLUSTER_API_TOKEN_PATH_ENV,
            Some(token_path.as_os_str()),
        ),
        ("SPACE_SNAPSHOT_BUCKET", None),
        ("SPACE_SNAPSHOT_REGION", None),
    ]
}

const LOOPBACK_ENDPOINT: &str = "http://127.0.0.1:9";
const STATIC_TOKEN: &str = "characterization-token";

fn snapshot_upload_jobs(service: &SandboxManagerService, sandbox_id: &str) -> usize {
    let db = service.db_conn().unwrap();
    pplx_space_common_jobs::db::list_jobs(db.raw(), Some(sandbox_id), None, 0)
        .unwrap()
        .into_iter()
        .filter(|job| job.kind == crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND)
        .count()
}

fn artifact_backup_request(
    sandbox_id: &str,
    kind: crate::proto::ArtifactKind,
    source: Option<Source>,
) -> tonic::Request<crate::proto::EnqueueArtifactBackupRequest> {
    internal_request(crate::proto::EnqueueArtifactBackupRequest {
        sandbox_id: sandbox_id.to_string(),
        expected_artifact_kind: kind as i32,
        source,
    })
}

#[tokio::test]
async fn artifact_backup_refuses_a_runtime_upgrade_and_its_internal_copy() {
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env(
        LOOPBACK_ENDPOINT,
        STATIC_TOKEN,
        &token_path,
    )) {
        return;
    }
    let execution = pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap()
    .first()
    .unwrap()
    .definition()
    .execution_requirements()
    .unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    crate::db::upsert_sandbox_execution_metadata(&conn, &id, &execution).unwrap();
    let operation_id = crate::db::test_fixtures::fence_runtime_upgrade(
        &conn,
        &id,
        execution.environment().unwrap(),
        crate::db::RuntimeUpgradeTargetState::Started,
        None,
    )
    .operation_id;
    let service = SandboxManagerService::for_test(conn);

    // The instance may hold a failed boot's disk until the rollback restores
    // the preserved copy.
    let fenced = service
        .enqueue_artifact_backup(artifact_backup_request(
            &id,
            crate::proto::ArtifactKind::Disk,
            Some(Source::CurrentInstance(
                crate::proto::CurrentInstanceSource {},
            )),
        ))
        .await
        .unwrap_err();
    assert_eq!(fenced.code(), tonic::Code::Unavailable, "{fenced}");
    assert!(
        fenced.message().contains(&operation_id.to_string()),
        "{fenced}"
    );

    // The rollback restores the preserved copy and releases the fence; once
    // its disk is discarded the operation's row goes.
    {
        let conn = service.db_conn().unwrap();
        let rolled_back = crate::db::roll_back_runtime_upgrade_for_sandbox(
            &conn,
            operation_id,
            &id,
            "boot failed",
            true,
        )
        .unwrap();
        if !(rolled_back
            && crate::db::finish_runtime_upgrade_rollback_for_sandbox(&conn, operation_id, &id)
                .unwrap())
        {
            panic!("the runtime upgrade {operation_id} did not finish rolling back");
        }
    }
    let internal = service
        .enqueue_artifact_backup(artifact_backup_request(
            &id,
            crate::proto::ArtifactKind::Disk,
            Some(Source::SnapshotName(format!(
                "d-operation-runtime-upgrade-{operation_id}"
            ))),
        ))
        .await
        .unwrap_err();
    assert_eq!(
        internal.code(),
        tonic::Code::FailedPrecondition,
        "{internal}"
    );
    assert!(internal.message().contains("internal"), "{internal}");
    assert_eq!(snapshot_upload_jobs(&service, &id), 0);
}

#[tokio::test]
async fn artifact_backup_admission_refuses_sources_it_cannot_back_up() {
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env(
        LOOPBACK_ENDPOINT,
        STATIC_TOKEN,
        &token_path,
    )) {
        return;
    }
    use crate::proto::ArtifactKind::{Disk, Full, Unspecified};

    enum Fixture {
        /// The requested sandbox has no row.
        Absent,
        /// A stopped sandbox with no published artifacts.
        Bare,
        /// A published disk artifact, owned by this sandbox or another one.
        DiskArtifact { owned: bool },
        /// A named full snapshot (no `d-`/`f-` kind prefix) of this sandbox.
        NamedFull,
        /// A suspended sandbox whose current instance is pinned.
        PinnedSuspend,
    }
    // Sources the handler resolves to a published artifact of the requested
    // kind must prove remote readiness before any enqueue. The cluster-api
    // credential is unreadable, so that proof is unavailable (retryable).
    let cases: [(
        &str,
        Fixture,
        crate::proto::ArtifactKind,
        Option<Source>,
        tonic::Code,
    ); 11] = [
        (
            "blank id",
            Fixture::Bare,
            Disk,
            None,
            tonic::Code::InvalidArgument,
        ),
        (
            "unspecified kind",
            Fixture::Bare,
            Unspecified,
            None,
            tonic::Code::InvalidArgument,
        ),
        (
            "unknown sandbox",
            Fixture::Absent,
            Disk,
            None,
            tonic::Code::NotFound,
        ),
        (
            "unparseable artifact id",
            Fixture::Bare,
            Disk,
            Some(Source::LocalArtifactId("not-an-artifact".into())),
            tonic::Code::InvalidArgument,
        ),
        (
            "unpublished artifact id",
            Fixture::Bare,
            Disk,
            Some(Source::LocalArtifactId(LocalArtifactId::new().to_string())),
            tonic::Code::FailedPrecondition,
        ),
        (
            "another sandbox's artifact",
            Fixture::DiskArtifact { owned: false },
            Disk,
            None,
            tonic::Code::FailedPrecondition,
        ),
        (
            "artifact of the other kind",
            Fixture::DiskArtifact { owned: true },
            Full,
            None,
            tonic::Code::FailedPrecondition,
        ),
        (
            "unparseable snapshot name",
            Fixture::Bare,
            Disk,
            Some(Source::SnapshotName("nested/name".into())),
            tonic::Code::InvalidArgument,
        ),
        (
            "named artifact of the other kind",
            Fixture::NamedFull,
            Disk,
            Some(Source::SnapshotName("base".into())),
            tonic::Code::FailedPrecondition,
        ),
        (
            "named artifact awaiting readiness proof",
            Fixture::NamedFull,
            Full,
            Some(Source::SnapshotName("base".into())),
            tonic::Code::Unavailable,
        ),
        (
            "pinned current instance awaiting readiness proof",
            Fixture::PinnedSuspend,
            Full,
            Some(Source::CurrentInstance(
                crate::proto::CurrentInstanceSource {},
            )),
            tonic::Code::Unavailable,
        ),
    ];
    for (case, fixture, kind, source, expected) in cases {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        let artifact_dir = tempfile::tempdir().unwrap();
        let artifact_path = artifact_dir.path().to_str().unwrap();
        let mut source = source;
        match fixture {
            Fixture::Absent => {}
            Fixture::Bare => insert_test_sandbox(&conn, &id, SandboxState::Stopped),
            Fixture::DiskArtifact { owned } => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopped);
                let other = SandboxId::new().to_string();
                insert_test_sandbox(&conn, &other, SandboxState::Stopped);
                let artifact_id = LocalArtifactId::new();
                crate::db::publish_named_local_artifact(
                    &conn,
                    if owned { &id } else { &other },
                    artifact_id,
                    ArtifactKind::Disk,
                    &SnapshotName::parse("d-disk").unwrap(),
                    artifact_path,
                )
                .unwrap();
                source = Some(Source::LocalArtifactId(artifact_id.to_string()));
            }
            Fixture::NamedFull => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopped);
                crate::db::publish_named_local_artifact(
                    &conn,
                    &id,
                    LocalArtifactId::new(),
                    ArtifactKind::Full,
                    &SnapshotName::parse("base").unwrap(),
                    artifact_path,
                )
                .unwrap();
            }
            Fixture::PinnedSuspend => {
                insert_test_sandbox(&conn, &id, SandboxState::Suspended);
                assert!(
                    crate::db::adopt_suspended_local_artifact(
                        &conn,
                        &id,
                        LocalArtifactId::new(),
                        artifact_path,
                    )
                    .unwrap()
                );
            }
        }
        let service = SandboxManagerService::for_test(conn);
        let requested_id = if case == "blank id" { "  " } else { &id };

        let error = service
            .enqueue_artifact_backup(artifact_backup_request(requested_id, kind, source))
            .await
            .expect_err(case);

        assert_eq!(error.code(), expected, "{case}: {error}");
        // The drain promoter treats these markers as terminal; none of these
        // refusals may carry them.
        for marker in [
            REUPLOAD_SANDBOX_UNKNOWN_MARKER,
            REUPLOAD_ARTIFACT_MISSING_MARKER,
        ] {
            assert!(!error.message().contains(marker), "{case}: {error}");
        }
    }
}

/// A stopped sandbox's current-instance disk backup first snapshots its disk
/// through node-manager, which refuses while another host mutation, such as
/// the network-slot reset after its cleanup, holds the sandbox. That refusal,
/// which carries node-manager's busy marker, stays retryable through the
/// enqueue; any other failure is internal, an `Unavailable` without the
/// marker and a transport `Unavailable` included.
#[tokio::test]
async fn stopped_disk_adoption_keeps_a_node_manager_refusal_retryable() {
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env(
        LOOPBACK_ENDPOINT,
        STATIC_TOKEN,
        &token_path,
    )) {
        return;
    }
    let refused = format!(
        "sandbox host mutation or reset {}",
        pplx_space_rpc_contracts::artifact_backup_signals::NODE_MANAGER_SANDBOX_BUSY_MARKER
    );
    for (refusal, expected) in [
        (
            tonic::Status::unavailable(refused),
            tonic::Code::Unavailable,
        ),
        (
            tonic::Status::unavailable("quiesce encrypted disk capture: resume failed"),
            tonic::Code::Internal,
        ),
        (
            tonic::Status::internal("btrfs snapshot failed"),
            tonic::Code::Internal,
        ),
    ] {
        let node_manager = FakeNodeManager::default()
            .unary(
                "CreateBtrfsSnapshot",
                move |_: pplx_space_node_mgr_client::proto::CreateBtrfsSnapshotRequest| -> Result<
                    pplx_space_node_mgr_client::proto::CreateBtrfsSnapshotResponse,
                    tonic::Status,
                > { Err(refusal.clone()) },
            )
            .serve();
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                ..SandboxManagerServiceOptions::for_test()
            },
        );

        let error = service
            .enqueue_artifact_backup(artifact_backup_request(
                &id,
                crate::proto::ArtifactKind::Disk,
                Some(Source::CurrentInstance(
                    crate::proto::CurrentInstanceSource {},
                )),
            ))
            .await
            .unwrap_err();

        assert_eq!(error.code(), expected, "{error}");
        assert_eq!(node_manager.calls(), ["CreateBtrfsSnapshot"]);
        assert_eq!(snapshot_upload_jobs(&service, &id), 0);
    }

    // A transport failure reads `Unavailable` too, but carries no busy
    // marker, so it isn't passed through as node-manager's refusal.
    let sockets = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: crate::node_manager_transport::fake::unbound_on_call(
                &sockets.path().join("node-manager.sock"),
            ),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let error = service
        .enqueue_artifact_backup(artifact_backup_request(
            &id,
            crate::proto::ArtifactKind::Disk,
            Some(Source::CurrentInstance(
                crate::proto::CurrentInstanceSource {},
            )),
        ))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal, "{error}");
    assert!(
        error
            .message()
            .contains("The service is currently unavailable"),
        "{error}"
    );
    assert_eq!(snapshot_upload_jobs(&service, &id), 0);
}

/// Empty cluster-api wiring is retryable, operator-fixable configuration. It
/// is refused before sandbox lookup, so the drain promoter finds no terminal
/// marker in the backup refusal. Eviction's reading of the matching reupload
/// refusal is pinned against its classifier in `crate::sandbox_eviction`.
async fn assert_refused_as_missing_wiring() {
    let service = SandboxManagerService::for_test(crate::db::test_conn());
    let unknown = SandboxId::new().to_string();
    let enqueue = service
        .enqueue_artifact_backup(artifact_backup_request(
            &unknown,
            crate::proto::ArtifactKind::Disk,
            None,
        ))
        .await
        .unwrap_err();
    assert_eq!(enqueue.code(), tonic::Code::FailedPrecondition, "{enqueue}");
    assert!(
        !enqueue.message().contains(REUPLOAD_SANDBOX_UNKNOWN_MARKER),
        "{enqueue}"
    );
}

#[tokio::test]
async fn backup_admission_treats_an_empty_cluster_api_token_as_missing() {
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env(
        LOOPBACK_ENDPOINT,
        "",
        &token_path,
    )) {
        return;
    }
    assert_refused_as_missing_wiring().await;
}

#[tokio::test]
async fn backup_admission_treats_an_empty_cluster_api_endpoint_as_missing() {
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env("", STATIC_TOKEN, &token_path)) {
        return;
    }
    assert_refused_as_missing_wiring().await;
}

fn upload_config(bucket: &str) -> crate::snapshot_upload::SnapshotUploadConfig {
    crate::snapshot_upload::SnapshotUploadConfig::from_uri(&format!(
        "s3://{bucket}/prefix?region=us-east-1"
    ))
    .unwrap()
}

/// Write a published artifact directory whose metadata names no artifact
/// identity, so any identity in the durable intent came from the submission.
fn write_artifact(dir: &std::path::Path, sandbox_id: &str, files: &[&str]) {
    let execution = pplx_space_execution_spec::SnapshotExecutionMetadata::new(
        pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
            std::env::consts::ARCH.parse().unwrap(),
            vec![],
        ),
    )
    .unwrap();
    std::fs::create_dir_all(dir).unwrap();
    for file in files {
        std::fs::write(dir.join(file), b"artifact").unwrap();
    }
    std::fs::write(
        dir.join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME),
        serde_json::to_vec(&serde_json::json!({
            "version": crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
            "execution": execution.execution(),
            "sandbox_id": sandbox_id,
            "size_bytes": 0,
            "created_at": "2026-10-10T00:00:00Z",
            "source": {"runtime": "fc", "template_id": "seed"},
        }))
        .unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn durable_artifact_backup_persists_the_submitted_artifact_identity() {
    // A regressed handoff that began the backup remotely would stop at the
    // unreadable cluster-api token instead of using ambient host wiring.
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env(
        LOOPBACK_ENDPOINT,
        STATIC_TOKEN,
        &token_path,
    )) {
        return;
    }
    const FULL: &[&str] = &["vmstate", "memory", "rootfs.ext4"];
    struct Case {
        name: &'static str,
        kind: ArtifactKind,
        origin: ArtifactOrigin,
        committed: bool,
        snapshot_name: Option<&'static str>,
        files: &'static [&'static str],
        metadata: Option<&'static [u8]>,
        request_bucket: Option<&'static str>,
        default_bucket: Option<&'static str>,
        /// Bucket of the persisted intent; `None` expects no intent at all.
        persisted_bucket: Option<&'static str>,
    }
    let base = Case {
        name: "",
        kind: ArtifactKind::Full,
        origin: ArtifactOrigin::Suspend,
        committed: false,
        snapshot_name: None,
        files: FULL,
        metadata: None,
        request_bucket: Some("request-bucket"),
        default_bucket: Some("default-bucket"),
        persisted_bucket: Some("request-bucket"),
    };
    let cases = [
        Case {
            name: "request override wins over the node default",
            ..base
        },
        Case {
            name: "committed suspend",
            committed: true,
            ..base
        },
        Case {
            name: "named disk artifact on the node default",
            kind: ArtifactKind::Disk,
            origin: ArtifactOrigin::Snapshot,
            snapshot_name: Some("d-disk"),
            files: &["rootfs.ext4"],
            request_bucket: None,
            persisted_bucket: Some("default-bucket"),
            ..base
        },
        Case {
            name: "no destination configured",
            request_bucket: None,
            default_bucket: None,
            persisted_bucket: None,
            ..base
        },
        Case {
            name: "missing captured file",
            files: &["vmstate", "memory"],
            persisted_bucket: None,
            ..base
        },
        Case {
            name: "unparseable published metadata",
            metadata: Some(b"{truncated"),
            persisted_bucket: None,
            ..base
        },
    ];
    for case in cases {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(
            &conn,
            &id,
            if case.origin == ArtifactOrigin::Suspend && !case.committed {
                SandboxState::Paused
            } else {
                SandboxState::Suspended
            },
        );
        let mut service = SandboxManagerService::for_test(conn);
        service.snapshot_upload_config = case.default_bucket.map(|b| Arc::new(upload_config(b)));
        let sandbox = service.lookup_sandbox(&id).unwrap();
        let root = tempfile::tempdir().unwrap();
        let snapshot_dir = root.path().join("artifact");
        write_artifact(&snapshot_dir, &id, case.files);
        if let Some(metadata) = case.metadata {
            std::fs::write(
                snapshot_dir.join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME),
                metadata,
            )
            .unwrap();
        }
        let request_override = case.request_bucket.map(upload_config);
        let local_artifact_id = LocalArtifactId::new();
        let backup_attempt_id = BackupAttemptId::new();

        let outcome = service
            .submit_artifact_backup(
                &sandbox,
                ArtifactBackupSubmission {
                    local_artifact_id,
                    artifact_kind: case.kind,
                    artifact_origin: case.origin,
                    snapshot_name: case.snapshot_name,
                    backup_attempt_id,
                    snapshot_dir: snapshot_dir.to_str().unwrap(),
                    request_override: request_override.as_ref(),
                    format: SuspendSnapshotFormat::Full,
                    handoff: ArtifactBackupHandoff::DurableWorker,
                    execution_generation: None,
                    capture_vouched: false,
                    push_priority: 0,
                },
            )
            .await;

        let persisted = service
            .snapshot_upload_worker()
            .find_job_by_dedup_key(
                crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                &local_artifact_id.to_string(),
            )
            .unwrap();
        let Some(bucket) = case.persisted_bucket else {
            if case.default_bucket.is_none() && case.request_bucket.is_none() {
                assert!(
                    matches!(outcome, Ok(SubmitSuspendSnapshotOutcome::NoUploadConfig)),
                    "{}: {outcome:?}",
                    case.name
                );
            } else {
                assert!(outcome.is_err(), "{}: {outcome:?}", case.name);
            }
            assert!(persisted.is_none(), "{}", case.name);
            assert_eq!(snapshot_upload_jobs(&service, &id), 0, "{}", case.name);
            continue;
        };
        let Ok(SubmitSuspendSnapshotOutcome::Enqueued {
            job_id,
            backup_attempt_id: returned_attempt,
        }) = outcome
        else {
            panic!("{}: {outcome:?}", case.name);
        };
        let job = persisted.expect(case.name);
        assert_eq!(job.job_id, job_id, "{}", case.name);
        assert_eq!(
            job.subject_id.as_deref(),
            Some(id.as_str()),
            "{}",
            case.name
        );
        assert_eq!(
            returned_attempt,
            backup_attempt_id.to_string(),
            "{}",
            case.name
        );
        let payload = job
            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
            .unwrap();
        assert_eq!(
            payload.snapshot_id,
            backup_attempt_id.to_string(),
            "{}",
            case.name
        );
        assert_eq!(payload.config.bucket, bucket, "{}", case.name);
        assert!(
            payload.storage_uri.starts_with(&format!("s3://{bucket}/")),
            "{}: {}",
            case.name,
            payload.storage_uri
        );
        assert!(
            payload.job_ids.is_empty(),
            "{}: the durable worker owns every remote step",
            case.name
        );
        assert_eq!(
            payload.meta.local_artifact_id,
            Some(local_artifact_id),
            "{}",
            case.name
        );
        assert_eq!(payload.meta.artifact_kind, Some(case.kind), "{}", case.name);
        assert_eq!(
            payload.meta.artifact_origin,
            Some(case.origin),
            "{}",
            case.name
        );
        assert_eq!(
            payload
                .meta
                .artifact_snapshot_name
                .as_ref()
                .map(SnapshotName::as_str),
            case.snapshot_name,
            "{}",
            case.name
        );
        assert!(payload.meta.execution.is_some(), "{}", case.name);
        let promote = |attempt: String| {
            artifact_backup_request(
                &id,
                crate::proto::ArtifactKind::Unspecified,
                Some(Source::PromoteSuspendUpload(
                    crate::proto::PromoteSuspendUpload {
                        local_artifact_id: local_artifact_id.to_string(),
                        backup_attempt_id: attempt,
                    },
                )),
            )
        };
        let stale = service
            .enqueue_artifact_backup(promote(BackupAttemptId::new().to_string()))
            .await
            .unwrap_err();
        assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
        let worker = service.snapshot_upload_worker();
        let priority = || worker.get_job(&job_id).unwrap().unwrap().priority.get();
        assert_eq!(priority(), 0);
        let result = service
            .enqueue_artifact_backup(promote(returned_attempt.clone()))
            .await;
        if case.origin == ArtifactOrigin::Suspend {
            let response = result.unwrap().into_inner();
            assert_eq!(response.backup_attempt_id, returned_attempt);
            assert_eq!(
                priority(),
                pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY
            );
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
            assert_eq!(priority(), 0);
        }
        assert_eq!(snapshot_upload_jobs(&service, &id), 1);
    }
}

/// A durable backup intent marks its execution generation as the capture's
/// only on evidence: the caller's, or the capturing teardown's own record
/// naming that generation for this artifact. Recovery's record doesn't count. A generation without either fences the registration but
/// mustn't order captures.
#[tokio::test]
async fn an_upload_names_its_capture_generation_only_on_evidence() {
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env(
        LOOPBACK_ENDPOINT,
        STATIC_TOKEN,
        &token_path,
    )) {
        return;
    }
    let generation = |n| pplx_space_sandbox_model::ExecutionGeneration::new(n).unwrap();
    use crate::capture_record::RecordWriter::{CapturingTeardown as Teardown, Recovery};
    // (case, generation sent, caller vouches, record's generation and writer,
    // expected)
    let cases = [
        ("caller vouches", Some(7), true, None, true),
        (
            "record names the generation",
            Some(7),
            false,
            Some((7, Teardown)),
            true,
        ),
        (
            "record names another generation",
            Some(7),
            false,
            Some((6, Teardown)),
            false,
        ),
        (
            "recovery's record names the generation",
            Some(7),
            false,
            Some((7, Recovery)),
            false,
        ),
        ("no evidence", Some(7), false, None, false),
        (
            "no generation to name",
            None,
            true,
            Some((7, Teardown)),
            false,
        ),
    ];
    for (name, sent, vouched, recorded, expected) in cases {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Suspended);
        let mut service = SandboxManagerService::for_test(conn);
        service.snapshot_upload_config = Some(Arc::new(upload_config("default-bucket")));
        let sandbox = service.lookup_sandbox(&id).unwrap();
        let root = tempfile::tempdir().unwrap();
        let snapshot_dir = root.path().join("artifact");
        write_artifact(&snapshot_dir, &id, &["vmstate", "memory", "rootfs.ext4"]);
        let local_artifact_id = LocalArtifactId::new();
        if let Some((recorded, writer)) = recorded {
            crate::capture_record::write(
                &snapshot_dir,
                local_artifact_id,
                generation(recorded),
                writer,
            )
            .unwrap();
        }

        let outcome = service
            .submit_artifact_backup(
                &sandbox,
                ArtifactBackupSubmission {
                    local_artifact_id,
                    artifact_kind: ArtifactKind::Full,
                    artifact_origin: ArtifactOrigin::Suspend,
                    snapshot_name: None,
                    backup_attempt_id: BackupAttemptId::new(),
                    snapshot_dir: snapshot_dir.to_str().unwrap(),
                    request_override: None,
                    format: SuspendSnapshotFormat::Full,
                    handoff: ArtifactBackupHandoff::DurableWorker,
                    execution_generation: sent.map(generation),
                    capture_vouched: vouched,
                    push_priority: 0,
                },
            )
            .await;
        assert!(
            matches!(outcome, Ok(SubmitSuspendSnapshotOutcome::Enqueued { .. })),
            "{name}: {outcome:?}"
        );
        let payload = service
            .snapshot_upload_worker()
            .find_job_by_dedup_key(
                crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                &local_artifact_id.to_string(),
            )
            .unwrap()
            .expect(name)
            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
            .unwrap();
        assert_eq!(payload.execution_generation, sent.map(generation), "{name}");
        assert_eq!(
            payload.execution_generation_names_capture, expected,
            "{name}"
        );
    }
}

#[derive(Clone, Copy, Debug)]
enum Egress {
    Allow,
    Deny,
    /// Default deny with one allow rule, one deny rule, and one credential
    /// rule (which requires TLS interception).
    Ruled,
}

const RULED_ALLOW_DOMAIN: &str = "api.example.com";
const RULED_DENY_CIDR: &str = "203.0.113.0/24";
const RULED_CREDENTIAL_RULE: &str = "example-api";
const RULED_CREDENTIAL_PORT: u16 = 8443;
const RULED_CREDENTIAL_PATH: &str = "/v1";
const RULED_CREDENTIAL_HEADER: &str = "authorization";
const RULED_CREDENTIAL_REFERENCE: &str = "01920000-0000-7000-8000-000000000001";

/// The wire form of each policy, written out as the expected value.
fn wire_policy(egress: Egress) -> policy_proto::NetworkPolicyV1 {
    use policy_proto::egress_destination_v1::Destination;
    let version = policy_proto::NetworkPolicyVersion::V1 as i32;
    let rule_less = |action: policy_proto::EgressDefaultAction| policy_proto::NetworkPolicyV1 {
        version,
        egress_default_action: action as i32,
        ..Default::default()
    };
    match egress {
        Egress::Allow => rule_less(policy_proto::EgressDefaultAction::Allow),
        Egress::Deny => rule_less(policy_proto::EgressDefaultAction::Deny),
        Egress::Ruled => policy_proto::NetworkPolicyV1 {
            version,
            egress_default_action: policy_proto::EgressDefaultAction::Deny as i32,
            allow: vec![policy_proto::EgressDestinationV1 {
                destination: Some(Destination::Domain(RULED_ALLOW_DOMAIN.to_string())),
            }],
            deny: vec![policy_proto::EgressDestinationV1 {
                destination: Some(Destination::Cidr(RULED_DENY_CIDR.to_string())),
            }],
            tls_interception: policy_proto::TlsInterception::On as i32,
            network_credential_rules: vec![policy_proto::NetworkCredentialRuleV1 {
                rule_id: RULED_CREDENTIAL_RULE.to_string(),
                destination: Some(policy_proto::NetworkCredentialDestinationV1 {
                    exact_host: RULED_ALLOW_DOMAIN.to_string(),
                    port: Some(u32::from(RULED_CREDENTIAL_PORT)),
                    path_prefix: Some(RULED_CREDENTIAL_PATH.to_string()),
                }),
                credential_header_bindings: vec![policy_proto::CredentialHeaderBindingV1 {
                    header_name: RULED_CREDENTIAL_HEADER.to_string(),
                    credential_reference_id: RULED_CREDENTIAL_REFERENCE.to_string(),
                }],
                supported_http_methods: vec![
                    policy_proto::NetworkCredentialHttpMethodV1::Get as i32,
                ],
            }],
            tls_interception_exemptions: Vec::new(),
            egress_forward_rules: Vec::new(),
        },
    }
}

/// The desired-row form of each policy, written out as the expected value.
fn stored_policy(egress: Egress) -> NetworkPolicyV1 {
    use pplx_space_net_common::{
        CredentialHeaderBindingV1, EgressDefaultAction, EgressDestinationV1, EgressPolicyV1,
        NetworkCredentialDestinationV1, NetworkCredentialHttpMethodV1, NetworkCredentialRuleV1,
        NetworkPolicyVersion, TlsInterception,
    };
    match egress {
        Egress::Allow => NetworkPolicyV1::allow_all(),
        Egress::Deny => NetworkPolicyV1::deny_all(),
        Egress::Ruled => NetworkPolicyV1 {
            version: NetworkPolicyVersion::V1,
            egress: EgressPolicyV1 {
                default_action: EgressDefaultAction::Deny,
                allow: vec![EgressDestinationV1::Domain(
                    RULED_ALLOW_DOMAIN.parse().unwrap(),
                )],
                deny: vec![EgressDestinationV1::Cidr(RULED_DENY_CIDR.parse().unwrap())],
                forward_rules: Vec::new(),
            },
            tls_interception: TlsInterception::On,
            network_credential_rules: vec![NetworkCredentialRuleV1 {
                rule_id: RULED_CREDENTIAL_RULE.to_string(),
                destination: NetworkCredentialDestinationV1 {
                    exact_host: RULED_ALLOW_DOMAIN.parse().unwrap(),
                    port: RULED_CREDENTIAL_PORT,
                    path_prefix: Some(RULED_CREDENTIAL_PATH.to_string()),
                },
                credential_header_bindings: vec![CredentialHeaderBindingV1 {
                    header_name: RULED_CREDENTIAL_HEADER.to_string(),
                    credential_reference_id: RULED_CREDENTIAL_REFERENCE.parse().unwrap(),
                }],
                supported_http_methods: vec![NetworkCredentialHttpMethodV1::Get],
            }],
            tls_interception_exemptions: Vec::new(),
        },
    }
}

fn wire_authority(authority: PolicyAuthority) -> i32 {
    match authority {
        PolicyAuthority::Cluster => policy_proto::PolicyAuthority::Cluster as i32,
        PolicyAuthority::Local => policy_proto::PolicyAuthority::Local as i32,
    }
}

/// Seed the `seed` template's owner policy, so inherited lookups never fetch
/// from template-manager. Callers pause the clock so the entry cannot reach
/// its refresh deadline mid-test.
async fn service_with_template_policy(
    conn: crate::db::Connection,
    egress: Egress,
    generation: u64,
) -> SandboxManagerService {
    let service = SandboxManagerService::for_test(conn);
    let policy = EffectiveNetworkPolicy::new(
        stored_policy(egress),
        generation,
        PolicyAuthority::Cluster,
        true,
    );
    service
        .template_network_policies
        .get_or_fetch_with("seed", move |_| async move { Ok(policy) })
        .await
        .unwrap();
    service
}

async fn drain_service_tasks(service: &SandboxManagerService) {
    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

fn set_policy_request(
    sandbox_id: &str,
    policy: Option<Egress>,
    inherit_template: bool,
    policy_generation: u64,
    authority: i32,
) -> tonic::Request<crate::proto::SetNetworkPolicyRequest> {
    internal_request(crate::proto::SetNetworkPolicyRequest {
        sandbox_id: sandbox_id.to_string(),
        policy: policy.map(wire_policy),
        inherit_template,
        policy_generation,
        authority,
        sync_to_gateway: false,
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn set_network_policy_reports_the_committed_decision_and_effective_policy() {
    use pplx_space_net_common::proto::NetworkPolicyApplyDecision::{Apply, Skip};
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let local = policy_proto::PolicyAuthority::Local as i32;
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = service_with_template_policy(conn, Egress::Deny, 3).await;

    struct Step {
        name: &'static str,
        policy: Option<Egress>,
        inherit_template: bool,
        generation: u64,
        authority: i32,
        decision: pplx_space_net_common::proto::NetworkPolicyApplyDecision,
        /// Effective policy, its generation and authority, and whether it is
        /// inherited from the template; also the desired row afterwards.
        effective: (Egress, u64, PolicyAuthority, bool),
    }
    for step in [
        Step {
            name: "an unversioned override takes the next generation",
            policy: Some(Egress::Deny),
            inherit_template: false,
            generation: 0,
            authority: cluster,
            decision: Apply,
            effective: (Egress::Deny, 1, PolicyAuthority::Cluster, false),
        },
        Step {
            name: "repeating the override without a live gateway changes nothing",
            policy: Some(Egress::Deny),
            inherit_template: false,
            generation: 0,
            authority: cluster,
            decision: Skip,
            effective: (Egress::Deny, 1, PolicyAuthority::Cluster, false),
        },
        Step {
            name: "an override carries its allow, deny, and credential rules",
            policy: Some(Egress::Ruled),
            inherit_template: false,
            generation: 0,
            authority: cluster,
            decision: Apply,
            effective: (Egress::Ruled, 2, PolicyAuthority::Cluster, false),
        },
        Step {
            name: "a local override supersedes the cluster override",
            policy: Some(Egress::Allow),
            inherit_template: false,
            generation: 7,
            authority: local,
            decision: Apply,
            effective: (Egress::Allow, 0, PolicyAuthority::Local, false),
        },
        Step {
            name: "a cluster update cannot displace a local override",
            policy: Some(Egress::Deny),
            inherit_template: false,
            generation: 9,
            authority: cluster,
            decision: Skip,
            effective: (Egress::Allow, 0, PolicyAuthority::Local, false),
        },
        Step {
            name: "clearing the local override restores the template default",
            policy: None,
            inherit_template: true,
            generation: 0,
            authority: local,
            decision: Apply,
            effective: (Egress::Deny, 3, PolicyAuthority::Cluster, true),
        },
    ] {
        let response = service
            .set_network_policy(set_policy_request(
                &id,
                step.policy,
                step.inherit_template,
                step.generation,
                step.authority,
            ))
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", step.name))
            .into_inner();

        let (egress, generation, authority, inherited) = step.effective;
        assert_eq!(
            response.apply_decision, step.decision as i32,
            "{}",
            step.name
        );
        assert_eq!(
            response.effective_policy,
            Some(wire_policy(egress)),
            "{}",
            step.name
        );
        assert_eq!(response.effective_generation, generation, "{}", step.name);
        assert_eq!(
            response.authority,
            wire_authority(authority),
            "{}",
            step.name
        );
        assert_eq!(response.inherited, inherited, "{}", step.name);
        assert_eq!(
            response.source_template,
            if inherited { "seed" } else { "" },
            "{}",
            step.name
        );
        let row = service.lookup_sandbox(&id).unwrap();
        assert_eq!(
            row.network_policy_override,
            (!inherited).then(|| stored_policy(egress)),
            "{}",
            step.name
        );
        assert_eq!(
            row.network_policy_authority,
            if inherited {
                PolicyAuthority::Cluster
            } else {
                authority
            },
            "{}",
            step.name
        );
    }

    // An equal generation naming a different policy is a conflict, refused
    // without changing the desired row.
    service
        .set_network_policy(set_policy_request(
            &id,
            Some(Egress::Deny),
            false,
            4,
            cluster,
        ))
        .await
        .unwrap();
    let conflict = service
        .set_network_policy(set_policy_request(
            &id,
            Some(Egress::Allow),
            false,
            4,
            cluster,
        ))
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), tonic::Code::FailedPrecondition);
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    assert_eq!(row.network_policy_generation, 4);
    drain_service_tasks(&service).await;
}

#[tokio::test]
async fn set_network_policy_rejects_malformed_requests_without_mutation() {
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let allow = Some(Egress::Allow);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = SandboxManagerService::for_test(conn);
    for (name, request, expected) in [
        (
            "unknown sandbox",
            set_policy_request(&SandboxId::new().to_string(), allow, false, 1, cluster),
            tonic::Code::NotFound,
        ),
        (
            "both a policy and template inheritance",
            set_policy_request(&id, allow, true, 1, cluster),
            tonic::Code::InvalidArgument,
        ),
        (
            "neither a policy nor template inheritance",
            set_policy_request(&id, None, false, 1, cluster),
            tonic::Code::InvalidArgument,
        ),
        (
            "unknown authority",
            set_policy_request(&id, allow, false, 1, 99),
            tonic::Code::InvalidArgument,
        ),
    ] {
        let error = service.set_network_policy(request).await.unwrap_err();
        assert_eq!(error.code(), expected, "{name}: {error}");
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.network_policy_override.is_none(), "{name}");
        assert_eq!(row.network_policy_generation, 0, "{name}");
        assert_eq!(
            row.network_policy_authority,
            PolicyAuthority::Cluster,
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn get_network_policy_reports_each_sandbox_policy_source() {
    use pplx_space_net_common::proto::NetworkPolicySource;
    let conn = crate::db::test_conn();
    let [overridden, inherited, orphaned] =
        std::array::from_fn::<_, 3, _>(|_| SandboxId::new().to_string());
    for id in [&overridden, &inherited] {
        insert_test_sandbox(&conn, id, SandboxState::Stopped);
    }
    crate::service::reconcile::tests::insert_created_test_sandbox(
        &conn,
        &orphaned,
        SandboxState::Stopped,
        &crate::service::reconcile::tests::TestCreate {
            template: Some(pplx_space_template_model::ORPHANED_SANDBOX_TEMPLATE),
            ..Default::default()
        },
    );
    crate::db::set_network_policy_fields(
        &conn,
        &overridden,
        Some(&NetworkPolicyV1::deny_all()),
        0,
        PolicyAuthority::Local,
    )
    .unwrap();
    assert!(
        crate::db::mark_network_policy_applied(
            &conn,
            &inherited,
            crate::db::NetworkPolicyAppliedSource::Template,
            2,
            None,
        )
        .unwrap()
    );
    let service = service_with_template_policy(conn, Egress::Allow, 5).await;

    let response = service
        .get_network_policy(internal_request(crate::proto::GetNetworkPolicyRequest {
            sandbox_ids: vec![
                overridden.clone(),
                format!(" {inherited} "),
                String::new(),
                overridden.clone(),
                orphaned.clone(),
            ],
        }))
        .await
        .unwrap()
        .into_inner();

    let observed = response
        .policies
        .iter()
        .map(|detail| {
            (
                detail.sandbox_id.as_str(),
                detail.effective_policy.clone(),
                detail.inherited,
                detail.source_template.as_str(),
                detail.effective_generation,
                detail.authority,
                detail.applied_generation,
                detail.applied_source,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        observed,
        [
            (
                overridden.as_str(),
                Some(wire_policy(Egress::Deny)),
                false,
                "",
                0,
                policy_proto::PolicyAuthority::Local as i32,
                0,
                NetworkPolicySource::Unspecified as i32,
            ),
            (
                inherited.as_str(),
                Some(wire_policy(Egress::Allow)),
                true,
                "seed",
                5,
                policy_proto::PolicyAuthority::Cluster as i32,
                2,
                NetworkPolicySource::Template as i32,
            ),
            // An orphaned sandbox has no template owner to inherit from.
            (
                orphaned.as_str(),
                Some(wire_policy(Egress::Deny)),
                false,
                "",
                0,
                policy_proto::PolicyAuthority::Local as i32,
                0,
                NetworkPolicySource::Unspecified as i32,
            ),
        ]
    );

    let error = service
        .get_network_policy(internal_request(crate::proto::GetNetworkPolicyRequest {
            sandbox_ids: vec![overridden.clone(), SandboxId::new().to_string()],
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    drain_service_tasks(&service).await;
}

/// A gateway that replaces another at an unchanged generation hasn't applied
/// the policy yet. The detail node-controller reads says so until the new
/// gateway confirms it, rather than reporting the old gateway's confirmation.
#[tokio::test(start_paused = true)]
async fn a_replaced_gateway_reports_the_policy_unapplied_until_it_confirms() {
    use pplx_space_net_common::proto::NetworkPolicySource;
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Started);
    crate::db::set_network_policy_fields(
        &conn,
        &id,
        Some(&NetworkPolicyV1::deny_all()),
        3,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    crate::db::update_netgtw_pid(&conn, &id, 10_042, 4_242).unwrap();
    crate::db::mark_network_policy_applied(
        &conn,
        &id,
        crate::db::NetworkPolicyAppliedSource::Override,
        3,
        Some(4_242),
    )
    .unwrap();
    crate::db::replace_netgtw_pid(&conn, &id, 10_042, Some(4_242), 4_243).unwrap();
    let service = service_with_template_policy(conn, Egress::Allow, 5).await;
    let applied = async || {
        let detail = service
            .get_network_policy(internal_request(crate::proto::GetNetworkPolicyRequest {
                sandbox_ids: vec![id.clone()],
            }))
            .await
            .unwrap()
            .into_inner()
            .policies
            .remove(0);
        (
            detail.effective_generation,
            detail.applied_generation,
            detail.applied_source,
        )
    };

    assert_eq!(
        applied().await,
        (3, 0, NetworkPolicySource::Unspecified as i32)
    );
    service
        .mark_network_policy_applied(&id, false, 3, Some(4_243))
        .unwrap();
    assert_eq!(
        applied().await,
        (3, 3, NetworkPolicySource::Override as i32)
    );
}

/// A gateway replaced between its confirmation and the record hasn't confirmed
/// for its replacement: a synchronous caller gets a retryable error instead of
/// success. A repeated confirmation from the same gateway still succeeds.
#[tokio::test]
async fn a_confirmation_from_a_replaced_gateway_is_retried() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Started);
    crate::db::set_network_policy_fields(
        &conn,
        &id,
        Some(&NetworkPolicyV1::deny_all()),
        3,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    crate::db::update_netgtw_pid(&conn, &id, 10_042, 4_242).unwrap();
    let service = service_with_template_policy(conn, Egress::Allow, 5).await;

    service
        .mark_network_policy_applied(&id, false, 3, Some(4_242))
        .unwrap();
    service
        .mark_network_policy_applied(&id, false, 3, Some(4_242))
        .expect("a repeated confirmation from the same gateway succeeds");

    crate::db::replace_netgtw_pid(&service.db_conn().unwrap(), &id, 10_042, Some(4_242), 4_243)
        .unwrap();
    let refused = service
        .mark_network_policy_applied(&id, false, 4, Some(4_242))
        .expect_err("the gateway that confirmed was replaced before the record");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
}

/// A refusal returns promptly. A blocking kill that passes its barrier
/// dispatches to node-manager and then waits on lifecycle cleanup, which has no
/// test-scale deadline; the bound turns that regression into a failure naming
/// the barrier instead of a hang. It is generous so a loaded runner cannot
/// reach it.
const KILL_REFUSAL_BOUND: std::time::Duration = std::time::Duration::from_secs(30);

async fn kill(
    service: &SandboxManagerService,
    id: &str,
    signal: u32,
    case: &str,
    barrier: &str,
) -> tonic::Status {
    let request = internal_request(crate::proto::KillRequest {
        sandbox_id: id.to_string(),
        signal,
        blocking: true,
    });
    tokio::time::timeout(KILL_REFUSAL_BOUND, service.kill(request))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{case}: kill was not refused within {KILL_REFUSAL_BOUND:?}; \
                 regressed barrier: {barrier}"
            )
        })
        .expect_err("kill must be refused")
}

#[tokio::test]
async fn kill_refuses_signals_it_cannot_deliver_before_cleanup_admission() {
    // Every service drains for restart, so a fatal signal that passes the state
    // guard is refused at cleanup admission, before any node-manager dispatch.
    // Non-fatal signals skip admission and go straight to node-manager once
    // admitted, so each non-fatal case has a barrier besides the guard it pins:
    // "signal zero" uses a stopped row, refused by the signal check and again by
    // the state guard; the other non-fatal case names an unknown sandbox, which
    // lookup refuses before either guard.
    let cleanup_untouched = |service: &SandboxManagerService, id: &str, state, case: &str| {
        let db = service.db_conn().unwrap();
        let row = crate::db::get_sandbox(&db, id).unwrap();
        assert_eq!(row.map(|row| row.state), state, "{case}");
        assert!(
            pplx_space_common_jobs::db::find_active_job(
                db.raw(),
                crate::db::cleanup_jobs::KIND,
                id
            )
            .unwrap()
            .is_none(),
            "{case}"
        );
        assert!(
            crate::db::cleanup_episode(&db, id).unwrap().is_none(),
            "{case}"
        );
    };
    let service_with = |state: Option<SandboxStatus>| {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        if let Some(state) = state {
            insert_test_sandbox(&conn, &id, state);
        }
        let service = SandboxManagerService::for_test(conn);
        service.begin_draining_for_restart();
        (service, id)
    };

    for state in SandboxStatus::sweep() {
        let deliverable = matches!(
            state.unowned(),
            Some(SandboxState::Started | SandboxState::Paused)
        );
        for signal in [9, 15] {
            let (service, id) = service_with(Some(state));
            let case = format!("{state} signal {signal}");
            let barrier = if deliverable {
                "restart drain at cleanup admission"
            } else {
                "state guard"
            };
            let error = kill(&service, &id, signal, &case, barrier).await;
            if deliverable {
                // Only the restart drain stops these, asking the caller to
                // retry on the successor.
                assert!(
                    pplx_space_sbx_mgr_client::is_restart_retry_on_successor(&error),
                    "{case}: {error:?}"
                );
            } else {
                assert_eq!(
                    error.code(),
                    tonic::Code::FailedPrecondition,
                    "{case}: {error}"
                );
            }
            cleanup_untouched(&service, &id, Some(state), &case);
        }
    }

    for (case, state, signal, closed, barrier, expected) in [
        (
            "unknown sandbox",
            None,
            9,
            false,
            "sandbox lookup",
            tonic::Code::NotFound,
        ),
        (
            "signal zero",
            Some(SandboxState::Stopped),
            0,
            false,
            "signal check",
            tonic::Code::InvalidArgument,
        ),
        // Fatal signals need cleanup admission, so a closing service refuses
        // them as retryable before inspecting the sandbox.
        (
            "SIGKILL after shutdown",
            Some(SandboxState::Stopped),
            9,
            true,
            "closed cleanup request permit",
            tonic::Code::Unavailable,
        ),
        (
            "SIGTERM after shutdown",
            Some(SandboxState::Stopped),
            15,
            true,
            "closed cleanup request permit",
            tonic::Code::Unavailable,
        ),
        // Non-fatal signals are not gated by cleanup admission.
        (
            "non-fatal signal after shutdown",
            None,
            1,
            true,
            "sandbox lookup",
            tonic::Code::NotFound,
        ),
    ] {
        let (service, id) = service_with(state.map(SandboxStatus::from));
        if closed {
            service.shutdown_token.cancel();
        }
        let error = kill(&service, &id, signal, case, barrier).await;
        assert_eq!(error.code(), expected, "{case}: {error}");
        cleanup_untouched(&service, &id, state.map(SandboxStatus::from), case);
    }
}

/// GC staging is logically deleted bytes. Backing one up by name would adopt
/// it as a new `ready` row that the orphan sweep then deletes from under it, so
/// both staging shapes are refused as internal before any row is adopted.
#[tokio::test]
async fn artifact_backup_refuses_gc_staging() {
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("cluster-api.token");
    if !pplx_space_test_env::enter_test_process(&cluster_api_env(
        LOOPBACK_ENDPOINT,
        STATIC_TOKEN,
        &token_path,
    )) {
        return;
    }
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = SandboxManagerService::for_test(conn);
    let artifact = LocalArtifactId::new();
    for name in [
        format!(".gc-pending-{artifact}"),
        format!("d-manual-20260101T000000Z.gc-pending-{artifact}"),
    ] {
        let refused = service
            .enqueue_artifact_backup(artifact_backup_request(
                &id,
                crate::proto::ArtifactKind::Disk,
                Some(Source::SnapshotName(name.clone())),
            ))
            .await
            .unwrap_err();
        assert_eq!(
            refused.code(),
            tonic::Code::FailedPrecondition,
            "{name}: {refused}"
        );
        assert!(refused.message().contains("internal"), "{name}: {refused}");
        let name = SnapshotName::parse(name).unwrap();
        assert!(
            service
                .local_artifacts
                .get_named(&id, &name)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(snapshot_upload_jobs(&service, &id), 0);
}

/// A Template Manager that serves `egress` at `generation` as the template's
/// default, as it does once node-controller has stored it.
fn template_manager_serving(
    egress: Egress,
    generation: u64,
) -> Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    Arc::new(fake_template_manager_serving(egress, generation))
}

fn fake_template_manager_serving(
    egress: Egress,
    generation: u64,
) -> crate::template_resolver::fake::FakeTemplateResolver {
    crate::template_resolver::fake::FakeTemplateResolver::new(move || {
        Ok(template_manager_answer(egress, generation))
    })
}

/// Template Manager's answer serving `egress` as the cluster's default at
/// `generation`.
fn template_manager_answer(
    egress: Egress,
    generation: u64,
) -> tonic::Response<pplx_space_template_mgr_client::proto::GetTemplateResponse> {
    let mut response =
        tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
            network_policy: Some(wire_policy(egress)),
            network_policy_generation: generation,
            network_policy_authority: policy_proto::PolicyAuthority::Cluster as i32,
            ..Default::default()
        });
    pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
        .receipt(&mut response);
    response
}

/// A sandbox with a cluster override, on a Sandbox Manager that cached the
/// template's default at generation 4 before Template Manager began serving
/// `template_manager`'s.
async fn override_with_cached_default(
    template_manager: Arc<crate::template_resolver::fake::FakeTemplateResolver>,
) -> (SandboxManagerService, String) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    crate::db::set_network_policy_fields(
        &conn,
        &id,
        Some(&NetworkPolicyV1::deny_all()),
        2,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            template_resolver: template_manager,
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let cached = EffectiveNetworkPolicy::new(
        stored_policy(Egress::Deny),
        4,
        PolicyAuthority::Cluster,
        true,
    );
    service
        .template_network_policies
        .get_or_fetch_with("seed", move |_| async move { Ok(cached) })
        .await
        .unwrap();
    (service, id)
}

/// Inherit the template's default, expecting `egress` at `generation`.
fn inherit_expecting(
    id: &str,
    egress: Egress,
    generation: u64,
) -> tonic::Request<crate::proto::SetNetworkPolicyRequest> {
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let mut request = set_policy_request(id, None, true, 3, cluster);
    let request_body = request.get_mut();
    request_body.template_network_policy = Some(wire_policy(egress));
    request_body.template_network_policy_generation = generation;
    request_body.template_network_policy_authority = cluster;
    request
}

/// Template Manager stored the default node-controller expects, but Sandbox
/// Manager still had the older one cached: it fetches the default again and
/// the sandbox inherits it.
#[tokio::test]
async fn an_inheritor_takes_the_expected_default_once_template_manager_serves_it() {
    let template_manager = template_manager_serving(Egress::Allow, 5);
    let (service, id) = override_with_cached_default(template_manager.clone()).await;

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("the older cached default is fetched again");

    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    assert_eq!(template_manager.lookups().len(), 1);
    drain_service_tasks(&service).await;
}

/// A sandbox created inheriting a locally owned default records `Local` with
/// no override. Once the template is cluster-owned again, a cluster update
/// expecting a newer default than Sandbox Manager serves is still the
/// dependency status: only a locally owned override stays without a check.
#[tokio::test]
async fn an_inheritor_recorded_as_locally_owned_still_waits_for_the_expected_default() {
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Deny, 4)).await;
    crate::db::set_network_policy_fields(
        &service.db_conn().unwrap(),
        &id,
        None,
        0,
        PolicyAuthority::Local,
    )
    .unwrap();

    let error = service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect_err("the served default is older than the expected one");

    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    drain_service_tasks(&service).await;
}

/// Polls until `id`'s override is gone or `within` has passed, letting
/// Sandbox Manager's background work run.
async fn override_gone_within(
    service: &SandboxManagerService,
    id: &str,
    within: std::time::Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        if service
            .lookup_sandbox(id)
            .unwrap()
            .network_policy_override
            .is_none()
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// A Template Manager lookup slower than Sandbox Manager's five-second wait
/// still lets the override go: when the lookup the timed-out attempt started
/// completes, Sandbox Manager finishes the clear with it. The override doesn't
/// wait for node-controller to come back, which can be minutes later.
#[tokio::test(start_paused = true)]
async fn a_slow_template_lookup_lets_the_override_go_when_it_completes() {
    use std::time::Duration;
    for lookup in [
        Duration::from_secs(6),
        Duration::from_secs(40),
        Duration::from_secs(150),
    ] {
        let template_manager =
            Arc::new(fake_template_manager_serving(Egress::Allow, 5).delayed(lookup));
        let (service, id) = override_with_cached_default(template_manager.clone()).await;
        let started = tokio::time::Instant::now();

        service
            .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
            .await
            .expect_err("the attempt outlasts the wait");

        assert!(
            override_gone_within(&service, &id, lookup + Duration::from_secs(1)).await,
            "{lookup:?}: the override is still there"
        );
        assert!(started.elapsed() >= lookup, "{lookup:?}");
        assert_eq!(template_manager.lookups().len(), 1, "{lookup:?}");
        drain_service_tasks(&service).await;
    }
}

/// A clear's attempt can run out of time still waiting behind a lookup that
/// began before it, without starting one of its own. The override still
/// goes, once a lookup begun since the attempt is in.
#[tokio::test(start_paused = true)]
async fn a_clear_waiting_behind_an_older_lookup_still_lets_the_override_go() {
    use std::time::Duration;
    let template_manager =
        Arc::new(fake_template_manager_serving(Egress::Allow, 5).delayed(Duration::from_secs(8)));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let template = service.lookup_sandbox(&id).unwrap().template;
    service
        .template_network_policies
        .invalidate(&template)
        .await;
    let older = {
        let policies = service.template_network_policies.clone();
        tokio::spawn(async move { policies.get_or_fetch(&template).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect_err("the attempt runs out behind the older lookup");

    assert!(override_gone_within(&service, &id, Duration::from_secs(20)).await);
    assert_eq!(template_manager.lookups().len(), 2);
    older.abort();
    drain_service_tasks(&service).await;
}

/// A synchronous caller is told whether the gateway took the policy, and one
/// whose attempt failed may roll back, so its clear isn't finished in the
/// background.
#[tokio::test(start_paused = true)]
async fn a_synchronous_clear_whose_wait_ran_out_is_left_to_its_caller() {
    use std::time::Duration;
    let template_manager =
        Arc::new(fake_template_manager_serving(Egress::Allow, 5).delayed(Duration::from_secs(6)));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let mut request = inherit_expecting(&id, Egress::Allow, 5);
    request.get_mut().sync_to_gateway = true;

    let status = service
        .set_network_policy(request)
        .await
        .expect_err("the attempt outlasts the wait");

    assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");
    assert!(!override_gone_within(&service, &id, Duration::from_secs(10)).await);
    drain_service_tasks(&service).await;
}

/// A retry takes only a default fetched after it began. A lookup an earlier
/// attempt started can complete before an owner change whose notification
/// hasn't arrived, so a retry after the change waits for a lookup of its own
/// rather than clearing the override with the replaced default. A synchronous
/// caller's clear has no background finish to go first.
#[tokio::test(start_paused = true)]
async fn a_retry_never_takes_a_default_fetched_before_it_began() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    let owner_changed = Arc::new(AtomicBool::new(false));
    let changed = Arc::clone(&owner_changed);
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::new(move || {
            let (egress, generation, authority) = if changed.load(Ordering::SeqCst) {
                (Egress::Deny, 8, policy_proto::PolicyAuthority::Local)
            } else {
                (Egress::Allow, 5, policy_proto::PolicyAuthority::Cluster)
            };
            let mut response =
                tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                    network_policy: Some(wire_policy(egress)),
                    network_policy_generation: generation,
                    network_policy_authority: authority as i32,
                    ..Default::default()
                });
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        })
        .delayed(Duration::from_secs(6)),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let synchronous_clear = || {
        let mut request = inherit_expecting(&id, Egress::Allow, 5);
        request.get_mut().sync_to_gateway = true;
        request
    };

    service
        .set_network_policy(synchronous_clear())
        .await
        .expect_err("the first attempt outlasts the wait");
    // Its lookup completes with the cluster allow, and then the owner
    // replaces it with a locally owned deny.
    tokio::time::sleep(Duration::from_secs(2)).await;
    owner_changed.store(true, Ordering::SeqCst);
    let status = service
        .set_network_policy(synchronous_clear())
        .await
        .expect_err("the retry waits for a lookup of its own");
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");
    // The retry's own lookup answers with the locally owned deny.
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    assert_eq!(template_manager.lookups().len(), 2);
    drain_service_tasks(&service).await;
}

/// The override goes with the default its lookup fetched when that lookup
/// completes. The sandbox then inherits, and an update sent for it again
/// checks the cached default, as for any inheriting sandbox. After an owner
/// change whose notification hasn't arrived, it answers with the cached
/// default until the 30-second TTL ends that entry, and then takes a lookup of
/// its own.
#[tokio::test(start_paused = true)]
async fn an_inheriting_sandbox_answers_with_the_cached_default_until_it_expires() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    let owner_changed = Arc::new(AtomicBool::new(false));
    let changed = Arc::clone(&owner_changed);
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::new(move || {
            let (egress, generation, authority) = if changed.load(Ordering::SeqCst) {
                (Egress::Deny, 8, policy_proto::PolicyAuthority::Local)
            } else {
                (Egress::Allow, 7, policy_proto::PolicyAuthority::Cluster)
            };
            let mut response =
                tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                    network_policy: Some(wire_policy(egress)),
                    network_policy_generation: generation,
                    network_policy_authority: authority as i32,
                    ..Default::default()
                });
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        })
        .delayed(Duration::from_secs(6)),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let started = tokio::time::Instant::now();

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 7))
        .await
        .expect_err("the first attempt outlasts the wait");
    assert!(override_gone_within(&service, &id, Duration::from_secs(2)).await);
    // The default cached at six seconds is still fresh.
    tokio::time::sleep_until(started + Duration::from_secs(20)).await;
    owner_changed.store(true, Ordering::SeqCst);
    let cached = service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 7))
        .await
        .expect("the cached default answers")
        .into_inner();
    assert_eq!(cached.effective_generation, 7);
    assert_eq!(template_manager.lookups().len(), 1);
    tokio::time::sleep_until(started + Duration::from_secs(60)).await;

    let mut answered = None;
    for _ in 0..10 {
        match service
            .set_network_policy(inherit_expecting(&id, Egress::Allow, 7))
            .await
        {
            Ok(response) => {
                answered = Some(response.into_inner());
                break;
            }
            Err(status) => assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let answered = answered.expect("a retry is answered");
    assert_eq!(answered.effective_generation, 8);
    assert_eq!(
        answered.authority,
        policy_proto::PolicyAuthority::Local as i32
    );
    assert_eq!(template_manager.lookups().len(), 2);
    drain_service_tasks(&service).await;
}

/// A finish whose lookup is in but which is waiting for the sandbox's wake
/// lock still ends with its attempt, rather than keeping its place in the
/// queue until the lock lets it be refused.
#[tokio::test(start_paused = true)]
async fn a_finish_waiting_for_the_wake_lock_ends_with_its_attempt() {
    use std::time::Duration;
    let template_manager =
        Arc::new(fake_template_manager_serving(Egress::Allow, 5).delayed(Duration::from_secs(6)));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect_err("the attempt outlasts the wait");
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let held = wake_lock.lock().await;
    // The lookup completes, and the finish waits for the wake lock.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let tasks = service.task_tracker.len();

    service.template_network_policies.forget_clear(&id);
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(
        service.task_tracker.len(),
        tasks - 1,
        "the finish still waits for the wake lock"
    );
    drop(held);
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_some()
    );
    drain_service_tasks(&service).await;
}

/// A finish whose default a change notification cleared, and whose lookup
/// another one then ended, takes the one more lookup any update gets and
/// finishes the clear.
#[tokio::test(start_paused = true)]
async fn a_finish_takes_one_more_lookup_after_a_change_ends_one() {
    use std::time::Duration;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 5)
            .delayed_each(vec![Duration::from_secs(6), Duration::from_secs(2)]),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect_err("the attempt outlasts the wait");
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let held = wake_lock.lock().await;
    // The lookup completes, and the finish waits for the wake lock.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let template = service.lookup_sandbox(&id).unwrap().template;
    let policies = &service.template_network_policies;
    policies.invalidate(&template).await;
    drop(held);
    // The update's lookup starts, and a change ends it.
    tokio::time::sleep(Duration::from_secs(1)).await;
    policies.invalidate(&template).await;

    assert!(override_gone_within(&service, &id, Duration::from_secs(2)).await);
    drain_service_tasks(&service).await;
}

/// A clear pending for a pool donor ends when an adoption commits, even one
/// that writes the values the donor already has: the adoption is newer
/// intent.
#[tokio::test(start_paused = true)]
async fn a_pending_clear_never_finishes_after_a_pool_adoption() {
    use crate::service::tests::service_tests::{insert_pool_donor, pool_adoption_request};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 5).delayed_each(vec![Duration::from_secs(6)]),
    );
    let conn = crate::db::test_conn();
    let donor = SandboxId::new();
    insert_pool_donor(&conn, donor);
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            template_resolver: template_manager,
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let finished = Arc::new(AtomicBool::new(false));
    let finish: crate::service::network_policy::FinishClear = {
        let finished = finished.clone();
        Box::new(move |_| {
            Box::pin(async move {
                finished.store(true, Ordering::SeqCst);
            })
        })
    };
    let hint = EffectiveNetworkPolicy::new(
        stored_policy(Egress::Allow),
        5,
        PolicyAuthority::Cluster,
        true,
    );
    service
        .template_network_policies
        .require_hint_fetched_since_attempt(
            "seed",
            &hint,
            &donor.to_string(),
            "clear",
            None,
            Some(finish),
        )
        .await
        .expect_err("the attempt outlasts the wait");

    service
        .adopt_pool_sandbox(internal_request(pool_adoption_request(None)))
        .await
        .expect("the donor is adopted");
    // The clear's lookup completes.
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert!(!finished.load(Ordering::SeqCst));
    drain_service_tasks(&service).await;
}

/// A clear pending for a sandbox ends when its row is retired, so it never
/// finishes on a replacement with the same id, even one with the same
/// template and an override at the same generation.
#[tokio::test(start_paused = true)]
async fn a_pending_clear_never_finishes_on_a_replacement_sandbox() {
    use std::time::Duration;
    let lookup = Duration::from_secs(6);
    let template_manager =
        Arc::new(fake_template_manager_serving(Egress::Allow, 5).delayed(lookup));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect_err("the attempt outlasts the wait");

    {
        let db = service.db_conn().unwrap();
        crate::db::delete_sandbox(&db, &id).unwrap();
        service.retire_absent_sandbox_policy(&db, &id).unwrap();
        insert_test_sandbox(&db, &id, SandboxState::Stopped);
        crate::db::set_network_policy_fields(
            &db,
            &id,
            Some(&NetworkPolicyV1::deny_all()),
            2,
            PolicyAuthority::Cluster,
        )
        .unwrap();
    }

    assert!(!override_gone_within(&service, &id, lookup).await);
    assert_eq!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_generation,
        2
    );
    drain_service_tasks(&service).await;
}

/// Writing the local override a sandbox already has is newer intent than a
/// local clear sent before it, so that clear doesn't finish over it, though
/// the store leaves the row as it was.
#[tokio::test(start_paused = true)]
async fn a_local_override_written_again_ends_a_pending_local_clear() {
    use std::time::Duration;
    let lookup = Duration::from_secs(6);
    let template_manager =
        Arc::new(fake_template_manager_serving(Egress::Allow, 5).delayed(lookup));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let local = policy_proto::PolicyAuthority::Local as i32;
    let local_deny = || set_policy_request(&id, Some(Egress::Deny), false, 0, local);
    service
        .set_network_policy(local_deny())
        .await
        .expect("a locally owned override");
    let mut clear = inherit_expecting(&id, Egress::Allow, 5);
    clear.get_mut().authority = local;
    clear.get_mut().policy_generation = 0;
    service
        .set_network_policy(clear)
        .await
        .expect_err("the clear outlasts the wait");

    service
        .set_network_policy(local_deny())
        .await
        .expect("the same local override again");

    assert!(!override_gone_within(&service, &id, lookup).await);
    drain_service_tasks(&service).await;
}

/// A clear that timed out is finished only while the row is the one it found.
/// After an override written since, through SetNetworkPolicy or by another
/// writer such as pool adoption, its lookup completing leaves that override,
/// and the same clear sent again takes a default fetched after it began:
/// Template Manager's owner may have changed in between without a
/// notification having arrived. It lets the override go when that lookup
/// completes.
#[tokio::test(start_paused = true)]
async fn a_later_clear_takes_none_of_an_earlier_clears_default() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for through_set_network_policy in [true, false] {
        let owner_changed = Arc::new(AtomicBool::new(false));
        let changed = Arc::clone(&owner_changed);
        let template_manager = Arc::new(
            crate::template_resolver::fake::FakeTemplateResolver::new(move || {
                let (egress, generation) = if changed.load(Ordering::SeqCst) {
                    (Egress::Deny, 6)
                } else {
                    (Egress::Allow, 5)
                };
                let mut response = tonic::Response::new(
                    pplx_space_template_mgr_client::proto::GetTemplateResponse {
                        network_policy: Some(wire_policy(egress)),
                        network_policy_generation: generation,
                        network_policy_authority: policy_proto::PolicyAuthority::Cluster as i32,
                        ..Default::default()
                    },
                );
                pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                    .receipt(&mut response);
                Ok(response)
            })
            .delayed(std::time::Duration::from_secs(6)),
        );
        let (service, id) = override_with_cached_default(template_manager.clone()).await;
        let cluster = policy_proto::PolicyAuthority::Cluster as i32;
        // The same clear before and after the write, so only the write tells
        // them apart.
        let clear = || {
            let mut request = inherit_expecting(&id, Egress::Allow, 5);
            request.get_mut().policy_generation = 5;
            request
        };

        service
            .set_network_policy(clear())
            .await
            .expect_err("the first clear outlasts the wait");
        // Written before the first clear's lookup completes.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        if through_set_network_policy {
            service
                .set_network_policy(set_policy_request(
                    &id,
                    Some(Egress::Allow),
                    false,
                    4,
                    cluster,
                ))
                .await
                .expect("a newer override");
        } else {
            crate::db::set_network_policy_fields(
                &service.db_conn().unwrap(),
                &id,
                Some(&stored_policy(Egress::Allow)),
                4,
                PolicyAuthority::Cluster,
            )
            .unwrap();
        }
        owner_changed.store(true, Ordering::SeqCst);
        let case = format!("through SetNetworkPolicy: {through_set_network_policy}");
        // The first clear's lookup completes without taking the newer override.
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert!(
            service
                .lookup_sandbox(&id)
                .unwrap()
                .network_policy_override
                .is_some(),
            "{case}"
        );

        service
            .set_network_policy(clear())
            .await
            .expect_err("the later clear waits for a lookup of its own");
        assert!(
            override_gone_within(&service, &id, std::time::Duration::from_secs(2)).await,
            "{case}: its own lookup lets the override go"
        );
        let response = service
            .set_network_policy(clear())
            .await
            .expect("the sandbox inherits the new default")
            .into_inner();

        assert_eq!(response.effective_generation, 6, "{case}");
        assert_eq!(template_manager.lookups().len(), 2, "{case}");
        drain_service_tasks(&service).await;
    }
}

/// A locally owned override written away and back leaves a row that looks
/// unchanged, since local writes carry no generation. The clear before those
/// writes isn't finished over them, and a clear after them takes a default
/// fetched after it began, not the one fetched for the clear before them.
#[tokio::test(start_paused = true)]
async fn a_clear_after_a_local_override_written_away_and_back_takes_its_own_lookup() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let owner_changed = Arc::new(AtomicBool::new(false));
    let changed = Arc::clone(&owner_changed);
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::new(move || {
            let (egress, generation) = if changed.load(Ordering::SeqCst) {
                (Egress::Deny, 6)
            } else {
                (Egress::Allow, 5)
            };
            let mut response =
                tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                    network_policy: Some(wire_policy(egress)),
                    network_policy_generation: generation,
                    network_policy_authority: policy_proto::PolicyAuthority::Cluster as i32,
                    ..Default::default()
                });
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        })
        .delayed(std::time::Duration::from_secs(6)),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let local = policy_proto::PolicyAuthority::Local as i32;
    service
        .set_network_policy(set_policy_request(&id, Some(Egress::Deny), false, 0, local))
        .await
        .expect("a locally owned override");
    let clear = || {
        let mut request = inherit_expecting(&id, Egress::Allow, 5);
        request.get_mut().authority = local;
        request.get_mut().policy_generation = 0;
        request
    };

    service
        .set_network_policy(clear())
        .await
        .expect_err("the first clear outlasts the wait");
    // Written before the first clear's lookup completes.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    for egress in [Egress::Allow, Egress::Deny] {
        service
            .set_network_policy(set_policy_request(&id, Some(egress), false, 0, local))
            .await
            .expect("a local override write");
    }
    owner_changed.store(true, Ordering::SeqCst);
    // The first clear's lookup completes without taking the override written
    // back since.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_some()
    );

    service
        .set_network_policy(clear())
        .await
        .expect_err("the later clear waits for a lookup of its own");

    assert!(
        override_gone_within(&service, &id, std::time::Duration::from_secs(2)).await,
        "its own lookup lets the override go"
    );
    assert_eq!(template_manager.lookups().len(), 2);
    drain_service_tasks(&service).await;
}

/// A cluster update older than the row's cluster generation leaves the
/// override in place, so it has no template default to check: it answers
/// SKIP without waiting on Template Manager.
#[tokio::test(start_paused = true)]
async fn an_older_cluster_clear_skips_without_a_template_lookup() {
    use pplx_space_net_common::proto::NetworkPolicyApplyDecision::Skip;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 5).delayed(std::time::Duration::from_secs(6)),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    service
        .set_network_policy(set_policy_request(
            &id,
            Some(Egress::Allow),
            false,
            4,
            cluster,
        ))
        .await
        .expect("a newer override");

    let response = service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("an older clear is answered without a lookup")
        .into_inner();

    assert_eq!(response.apply_decision, Skip as i32);
    assert_eq!(response.effective_generation, 4);
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// A cluster clear at the generation of the cluster override it would clear
/// conflicts with it however the template default turns out, so it is
/// answered without waiting on Template Manager.
#[tokio::test(start_paused = true)]
async fn a_cluster_clear_at_the_overrides_generation_conflicts_without_a_template_lookup() {
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 5).delayed(std::time::Duration::from_secs(6)),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let mut request = inherit_expecting(&id, Egress::Allow, 5);
    request.get_mut().policy_generation = 2;

    let status = service
        .set_network_policy(request)
        .await
        .expect_err("the clear conflicts with the override at its generation");

    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(status.message(), "network policy generation conflict");
    assert!(template_manager.lookups().is_empty());
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_some()
    );
    drain_service_tasks(&service).await;
}

/// A clear sent with a selector shorter than the sandbox's id is finished for
/// the sandbox the selector named when it began, even once another sandbox
/// matches the selector too.
#[tokio::test(start_paused = true)]
async fn a_clear_by_selector_is_finished_for_the_sandbox_it_named() {
    use std::time::Duration;
    let lookup = Duration::from_secs(6);
    let template_manager =
        Arc::new(fake_template_manager_serving(Egress::Allow, 5).delayed(lookup));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let selector: String = id.chars().filter(|c| *c != '-').take(24).collect();

    service
        .set_network_policy(inherit_expecting(&selector, Egress::Allow, 5))
        .await
        .expect_err("the attempt outlasts the wait");
    let mut other = id.clone();
    let last = if other.pop() == Some('0') { '1' } else { '0' };
    other.push(last);
    insert_test_sandbox(&service.db_conn().unwrap(), &other, SandboxState::Stopped);

    assert!(override_gone_within(&service, &id, lookup).await);
    drain_service_tasks(&service).await;
}

/// A locally owned default takes precedence over the cluster's, but the cached
/// one can predate a local change whose invalidation hasn't arrived. Before an
/// override goes, Sandbox Manager checks the local default Template Manager
/// serves now, so the sandbox never inherits the stale one.
#[tokio::test]
async fn an_inheritor_never_takes_a_stale_local_default() {
    let template_manager = Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let mut response =
                tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                    network_policy: Some(wire_policy(Egress::Deny)),
                    network_policy_generation: 8,
                    network_policy_authority: policy_proto::PolicyAuthority::Local as i32,
                    ..Default::default()
                });
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let stale = EffectiveNetworkPolicy::new(
        stored_policy(Egress::Allow),
        7,
        PolicyAuthority::Local,
        true,
    );
    service.template_network_policies.invalidate("seed").await;
    service
        .template_network_policies
        .get_or_fetch_with("seed", move |_| async move { Ok(stale) })
        .await
        .unwrap();

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("the local default takes precedence");

    let row = service.lookup_sandbox(&id).unwrap();
    assert!(row.network_policy_override.is_none());
    let effective = service.effective_network_policy(&row).await.unwrap();
    assert_eq!(effective.policy, stored_policy(Egress::Deny));
    assert_eq!(template_manager.lookups().len(), 1);
    drain_service_tasks(&service).await;
}

/// The cached default can still be the cluster's after Template Manager has
/// switched to a local one, and the expected cluster default can match it
/// exactly. The override goes only once Sandbox Manager serves the local
/// default Template Manager serves now.
#[tokio::test]
async fn an_inheritor_never_takes_a_cluster_default_the_owner_has_replaced_locally() {
    let template_manager = Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let mut response =
                tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                    network_policy: Some(wire_policy(Egress::Deny)),
                    network_policy_generation: 8,
                    network_policy_authority: policy_proto::PolicyAuthority::Local as i32,
                    ..Default::default()
                });
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let replaced = EffectiveNetworkPolicy::new(
        stored_policy(Egress::Allow),
        7,
        PolicyAuthority::Cluster,
        true,
    );
    service.template_network_policies.invalidate("seed").await;
    service
        .template_network_policies
        .get_or_fetch_with("seed", move |_| async move { Ok(replaced) })
        .await
        .unwrap();

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 7))
        .await
        .expect("the local default takes precedence");

    let row = service.lookup_sandbox(&id).unwrap();
    assert!(row.network_policy_override.is_none());
    let effective = service.effective_network_policy(&row).await.unwrap();
    assert_eq!(effective.policy, stored_policy(Egress::Deny));
    assert_eq!(effective.authority, PolicyAuthority::Local);
    assert_eq!(template_manager.lookups().len(), 1);
    drain_service_tasks(&service).await;
}

/// node-controller can send an inheriting sandbox again, as when a full pass
/// revisits one it deferred. One that already inherits has no override to
/// clear, so its update checks the cached default rather than asking Template
/// Manager each time, and is refused when that default conflicts with the
/// expected one.
#[tokio::test]
async fn an_update_for_a_sandbox_that_already_inherits_checks_the_cached_default() {
    let template_manager = template_manager_serving(Egress::Allow, 5);
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("the override is cleared");
    assert_eq!(template_manager.lookups().len(), 1);

    let mut again = inherit_expecting(&id, Egress::Allow, 5);
    again.get_mut().policy_generation = 4;
    service
        .set_network_policy(again)
        .await
        .expect("the sandbox still inherits");
    assert_eq!(template_manager.lookups().len(), 1);

    let mut conflicting = inherit_expecting(&id, Egress::Deny, 5);
    conflicting.get_mut().policy_generation = 5;
    let error = service
        .set_network_policy(conflicting)
        .await
        .expect_err("the cached default conflicts at that generation");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(pplx_space_sbx_mgr_client::is_template_policy_dependency(
        &error
    ));
    assert_eq!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_generation,
        4
    );
    assert_eq!(template_manager.lookups().len(), 1);
    drain_service_tasks(&service).await;
}

/// Given the template default an update was checked against, effective-policy
/// resolution for a sandbox without an override uses it and doesn't look the
/// template up, even after the cached copy was dropped.
#[tokio::test]
async fn a_checked_template_default_resolves_without_a_template_lookup() {
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::refusing(tonic::Status::unavailable(
            "template-manager is restarting",
        )),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    service.template_network_policies.invalidate("seed").await;
    let mut row = service.lookup_sandbox(&id).unwrap();
    row.network_policy_override = None;
    let checked = EffectiveNetworkPolicy::new(
        stored_policy(Egress::Allow),
        5,
        PolicyAuthority::Cluster,
        true,
    );

    let effective = service
        .effective_network_policy_with_default(&row, Some(checked))
        .await
        .expect("the checked default needs no lookup");

    assert_eq!(effective.policy, stored_policy(Egress::Allow));
    assert_eq!(effective.generation, 5);
    assert!(effective.inherited);
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// A cluster update can't replace an override the node owns locally, so it
/// changes nothing and doesn't wait on Template Manager's default.
#[tokio::test]
async fn a_cluster_update_leaves_a_locally_owned_override_without_a_template_lookup() {
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::refusing(tonic::Status::unavailable(
            "template-manager is restarting",
        )),
    );
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    crate::db::set_network_policy_fields(
        &conn,
        &id,
        Some(&NetworkPolicyV1::deny_all()),
        0,
        PolicyAuthority::Local,
    )
    .unwrap();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            template_resolver: template_manager.clone(),
            ..SandboxManagerServiceOptions::for_test()
        },
    );

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("the locally owned override stays");

    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    assert_eq!(row.network_policy_authority, PolicyAuthority::Local);
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// While the default Sandbox Manager can serve doesn't meet the one
/// node-controller expects, the sandbox keeps its override and the answer is
/// a template-policy dependency status.
#[tokio::test]
async fn an_inheritor_keeps_its_override_until_the_expected_default_is_served() {
    for (name, template_manager, code) in [
        (
            "template-manager is older",
            template_manager_serving(Egress::Allow, 4),
            tonic::Code::Unavailable,
        ),
        (
            "template-manager differs at that generation",
            template_manager_serving(Egress::Deny, 5),
            tonic::Code::FailedPrecondition,
        ),
        (
            "template-manager doesn't answer",
            Arc::new(
                crate::template_resolver::fake::FakeTemplateResolver::refusing(
                    tonic::Status::unavailable("template-manager is restarting"),
                ),
            ),
            tonic::Code::Internal,
        ),
    ] {
        let (service, id) = override_with_cached_default(template_manager).await;

        let error = service
            .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
            .await
            .unwrap_err();

        assert_eq!(error.code(), code, "{name}: {error}");
        assert!(
            pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
            "{name}"
        );
        let row = service.lookup_sandbox(&id).unwrap();
        assert_eq!(
            row.network_policy_override,
            Some(NetworkPolicyV1::deny_all()),
            "{name}"
        );
        assert_eq!(row.network_policy_generation, 2, "{name}");
        drain_service_tasks(&service).await;
    }
}
