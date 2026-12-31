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
    /// Default deny with one allow rule other than [`Egress::Ruled`]'s.
    RuledOther,
}

const RULED_OTHER_ALLOW_DOMAIN: &str = "docs.example.com";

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
        Egress::RuledOther => policy_proto::NetworkPolicyV1 {
            allow: vec![policy_proto::EgressDestinationV1 {
                destination: Some(Destination::Domain(RULED_OTHER_ALLOW_DOMAIN.to_string())),
                ports: Vec::new(),
            }],
            ..rule_less(policy_proto::EgressDefaultAction::Deny)
        },
        Egress::Ruled => policy_proto::NetworkPolicyV1 {
            version,
            egress_default_action: policy_proto::EgressDefaultAction::Deny as i32,
            allow: vec![policy_proto::EgressDestinationV1 {
                destination: Some(Destination::Domain(RULED_ALLOW_DOMAIN.to_string())),
                ports: Vec::new(),
            }],
            deny: vec![policy_proto::EgressDestinationV1 {
                destination: Some(Destination::Cidr(RULED_DENY_CIDR.to_string())),
                ports: Vec::new(),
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
        Egress::RuledOther => {
            let mut policy = NetworkPolicyV1::deny_all();
            policy.egress.allow =
                vec![EgressDestinationV1::Domain(RULED_OTHER_ALLOW_DOMAIN.parse().unwrap()).into()];
            policy
        }
        Egress::Ruled => NetworkPolicyV1 {
            version: NetworkPolicyVersion::V1,
            egress: EgressPolicyV1 {
                default_action: EgressDefaultAction::Deny,
                allow: vec![
                    EgressDestinationV1::Domain(RULED_ALLOW_DOMAIN.parse().unwrap()).into(),
                ],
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

/// An update without an expected reference that would replace a stored
/// override with forward rules is refused, marked so node-controller holds
/// back only this sandbox, and the override stays.
#[tokio::test(start_paused = true)]
async fn an_unguarded_update_over_stored_forward_rules_is_refused_for_this_sandbox_only() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let stored = crate::service::host_control::tests::forward_rule_policy();
    crate::db::set_network_policy_fields(&conn, &id, Some(&stored), 2, PolicyAuthority::Cluster)
        .unwrap();
    let service = service_with_template_policy(conn, Egress::Deny, 3).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;

    let error = service
        .set_network_policy(set_policy_request(
            &id,
            Some(Egress::Allow),
            false,
            3,
            cluster,
        ))
        .await
        .expect_err("an unguarded update can't replace stored forward rules");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        pplx_space_sbx_mgr_client::is_unguarded_forward_rules_refusal(&error),
        "{error}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.network_policy_override, Some(stored));
    drain_service_tasks(&service).await;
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
            crate::db::PolicyAuthority::Cluster,
            None,
            "",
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
                detail.orphaned,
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
                false,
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
                false,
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
                true,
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
        crate::db::PolicyAuthority::Cluster,
        Some(4_242),
        "",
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
        .mark_network_policy_applied(
            &id,
            false,
            3,
            crate::db::PolicyAuthority::Cluster,
            Some(4_243),
            "",
        )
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
        .mark_network_policy_applied(
            &id,
            false,
            3,
            crate::db::PolicyAuthority::Cluster,
            Some(4_242),
            "",
        )
        .unwrap();
    service
        .mark_network_policy_applied(
            &id,
            false,
            3,
            crate::db::PolicyAuthority::Cluster,
            Some(4_242),
            "",
        )
        .expect("a repeated confirmation from the same gateway succeeds");

    crate::db::replace_netgtw_pid(&service.db_conn().unwrap(), &id, 10_042, Some(4_242), 4_243)
        .unwrap();
    let refused = service
        .mark_network_policy_applied(
            &id,
            false,
            4,
            crate::db::PolicyAuthority::Cluster,
            Some(4_242),
            "",
        )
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
    let policy = wire_policy(egress);
    crate::template_resolver::fake::FakeTemplateResolver::new(move || {
        let mut response =
            tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                network_policy: Some(policy.clone()),
                network_policy_generation: generation,
                network_policy_authority: policy_proto::PolicyAuthority::Cluster as i32,
                ..Default::default()
            });
        pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
            .receipt(&mut response);
        Ok(response)
    })
}

/// A sandbox with a cluster override, on a Sandbox Manager that cached the
/// template's default at generation 4 before Template Manager began serving
/// `template_manager`'s.
async fn override_with_cached_default(
    template_manager: Arc<crate::template_resolver::fake::FakeTemplateResolver>,
) -> (SandboxManagerService, String) {
    override_with_cached_default_holding(template_manager, &NetworkPolicyV1::deny_all()).await
}

/// [`override_with_cached_default`] with `held` as the override.
async fn override_with_cached_default_holding(
    template_manager: Arc<crate::template_resolver::fake::FakeTemplateResolver>,
    held: &NetworkPolicyV1,
) -> (SandboxManagerService, String) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    crate::db::set_network_policy_fields(&conn, &id, Some(held), 2, PolicyAuthority::Cluster)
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

/// A clear checks the default Template Manager serves now, as Create and pool
/// adoption do, and so does an update sent again for a sandbox that already
/// inherits. After an owner change whose notification hasn't arrived, the
/// next update answers with the new owner's default, not a cached one.
#[tokio::test(start_paused = true)]
async fn an_inheriting_sandbox_answers_with_the_default_template_manager_serves_now() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    let owner_changed = Arc::new(AtomicBool::new(false));
    let changed = Arc::clone(&owner_changed);
    let template_manager = Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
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
        },
    ));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let started = tokio::time::Instant::now();

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 7))
        .await
        .expect("the older cached default is fetched again");
    tokio::time::sleep_until(started + Duration::from_secs(20)).await;
    owner_changed.store(true, Ordering::SeqCst);

    let answered = service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 7))
        .await
        .expect("the owner's default answers")
        .into_inner();
    assert_eq!(answered.effective_generation, 8);
    assert_eq!(
        answered.authority,
        policy_proto::PolicyAuthority::Local as i32
    );
    assert_eq!(template_manager.lookups().len(), 2);
    drain_service_tasks(&service).await;
}

/// The check reads the template's policy alone, which Template Manager
/// answers from its settings, so clearing an allow override to inherit a
/// deny default doesn't wait for the template's build to resolve. With
/// node-controller's sends a minute apart, a slow build no longer keeps it
/// from completing.
#[rstest::rstest]
#[tokio::test(start_paused = true)]
async fn a_clear_completes_on_its_first_send_however_long_the_build_takes_to_resolve(
    #[values(6, 20, 145, 150)] build_seconds: u64,
) {
    use crate::template_resolver::fake::LookupChannel;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Deny, 5)
            .delayed(std::time::Duration::from_secs(build_seconds)),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    crate::db::set_network_policy_fields(
        &service.db_conn().unwrap(),
        &id,
        Some(&stored_policy(Egress::Allow)),
        2,
        PolicyAuthority::Cluster,
    )
    .unwrap();

    let response = service
        .set_network_policy(inherit_expecting(&id, Egress::Deny, 5))
        .await
        .expect("the first send completes")
        .into_inner();

    assert_eq!(response.effective_generation, 5);
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    assert!(
        template_manager
            .lookups()
            .iter()
            .all(|lookup| lookup.channel == LookupChannel::PolicyRead)
    );
    drain_service_tasks(&service).await;
}

/// The default a clear was checked against is the one the gateway is then
/// given, though Sandbox Manager had cached an older, more permissive one
/// and the change notification hasn't arrived.
#[tokio::test]
async fn the_gateway_is_given_the_default_a_clear_was_checked_against() {
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Deny, 5)).await;
    service.template_network_policies.invalidate("seed").await;
    let cached_allow = EffectiveNetworkPolicy::new(
        stored_policy(Egress::Allow),
        4,
        PolicyAuthority::Cluster,
        true,
    );
    service
        .template_network_policies
        .get_or_fetch_with("seed", move |_| async move { Ok(cached_allow) })
        .await
        .unwrap();

    service
        .set_network_policy(inherit_expecting(&id, Egress::Deny, 5))
        .await
        .expect("Template Manager serves the expected default");

    let enforced = service
        .effective_network_policy(&service.lookup_sandbox(&id).unwrap())
        .await
        .expect("the inherited default resolves");
    assert_eq!(enforced.policy, stored_policy(Egress::Deny));
    assert_eq!(enforced.generation, 5);
    drain_service_tasks(&service).await;
}

/// A Template Manager that predates the policy read, or holds no settings
/// for the template, is asked with GetTemplate through the cache, as before.
#[rstest::rstest]
#[case::predates_the_read(tonic::Status::unimplemented("no such method"))]
#[case::holds_no_settings(tonic::Status::not_found("no settings"))]
#[tokio::test]
async fn a_template_manager_without_the_policy_read_is_asked_with_get_template(
    #[case] refusal: tonic::Status,
) {
    use crate::template_resolver::fake::LookupChannel::{PolicyRead, Shared};
    let template_manager =
        Arc::new(fake_template_manager_serving(Egress::Allow, 5).refusing_policy_reads(refusal));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;

    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("GetTemplate serves the expected default");

    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    let channels = template_manager
        .lookups()
        .iter()
        .map(|lookup| lookup.channel)
        .collect::<Vec<_>>();
    // The cached default is older than the expected one, so the check is
    // made once more, against a new GetTemplate.
    assert_eq!(channels, [PolicyRead, PolicyRead, Shared]);
    drain_service_tasks(&service).await;
}

/// The default changes while an update waits for the sandbox's wake lock.
/// The update checked the default it replaced, so it is refused as aborted
/// with the dependency marker, and the next send checks the new one. A
/// notification for another template doesn't hold it back.
#[rstest::rstest]
#[case::its_template("seed", true)]
#[case::another_template("other", false)]
#[tokio::test(start_paused = true)]
async fn a_change_notification_while_an_update_waits_for_the_wake_lock(
    #[case] notified_template: &str,
    #[case] refused: bool,
) {
    use std::time::Duration;
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let wake = wake_lock.lock().await;
    let clear = service.set_network_policy(inherit_expecting(&id, Egress::Allow, 5));
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the wake still holds the lock: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    service
        .template_network_policy_updated(internal_request(
            crate::proto::TemplateNetworkPolicyUpdatedRequest {
                template: notified_template.into(),
                policy: Some(wire_policy(Egress::Deny)),
                authority: wire_authority(PolicyAuthority::Cluster),
                generation: 6,
                policy_ref: String::new(),
            },
        ))
        .await
        .expect("the notification is accepted");
    drop(wake);

    let result = clear.await;

    let row = service.lookup_sandbox(&id).unwrap();
    if refused {
        let error = result.expect_err("the checked default was replaced");
        assert!(
            pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
            "{error}"
        );
        assert_eq!(error.code(), tonic::Code::Aborted);
        assert_eq!(
            row.network_policy_override,
            Some(NetworkPolicyV1::deny_all())
        );
    } else {
        result.expect("another template's change doesn't concern this sandbox");
        assert_eq!(row.network_policy_override, None);
    }
    drain_service_tasks(&service).await;
}

/// A newer default cached while an update waits for the sandbox's wake lock,
/// before its notification arrives, refuses the update as aborted with the
/// dependency marker, as the notification would. So does a cache that no
/// longer holds the newer one, since nothing then shows which is current.
#[rstest::rstest]
#[case::still_cached(false)]
#[case::then_emptied(true)]
#[tokio::test(start_paused = true)]
async fn a_newer_default_cached_while_an_update_waits_for_the_wake_lock(#[case] emptied: bool) {
    use std::time::Duration;
    let served = Arc::new(std::sync::Mutex::new((Egress::Allow, 5)));
    let template_manager = {
        let served = Arc::clone(&served);
        crate::template_resolver::fake::FakeTemplateResolver::new(move || {
            let (egress, generation) = *served.lock().unwrap();
            let policy = wire_policy(egress);
            let mut response =
                tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                    network_policy: Some(policy),
                    network_policy_generation: generation,
                    network_policy_authority: policy_proto::PolicyAuthority::Cluster as i32,
                    ..Default::default()
                });
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        })
    };
    let (service, id) = override_with_cached_default(Arc::new(template_manager)).await;
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let wake = wake_lock.lock().await;
    let clear = service.set_network_policy(inherit_expecting(&id, Egress::Allow, 5));
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the wake still holds the lock: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    *served.lock().unwrap() = (Egress::Deny, 6);
    let newer = EffectiveNetworkPolicy::new(
        stored_policy(Egress::Deny),
        6,
        PolicyAuthority::Cluster,
        true,
    );
    service
        .template_network_policies
        .require_hint("seed", &newer, true)
        .await
        .expect("another request reads the newer default");
    if emptied {
        // As an older lookup answering with the previous default would.
        service.template_network_policies.invalidate("seed").await;
    }
    drop(wake);

    let error = clear.await.expect_err("the checked default was replaced");

    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    assert_eq!(error.code(), tonic::Code::Aborted);
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    drain_service_tasks(&service).await;
}

/// An update that waits for the sandbox's wake lock past the cached
/// lifetime of the default it checked is refused as aborted with the
/// dependency marker, even with no other lookup since: the default may have
/// changed with its notification still on the way.
#[tokio::test(start_paused = true)]
async fn an_update_that_waits_past_its_checked_defaults_lifetime_is_refused() {
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let wake = wake_lock.lock().await;
    let clear = service.set_network_policy(inherit_expecting(&id, Egress::Allow, 5));
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the wake still holds the lock: {result:?}"),
        () = tokio::time::sleep(crate::service::network_policy::TEMPLATE_NETWORK_POLICY_CACHE_TTL) => {}
    }
    drop(wake);

    let error = clear.await.expect_err("the checked default expired");

    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    assert_eq!(error.code(), tonic::Code::Aborted);
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    drain_service_tasks(&service).await;
}

/// A second check after an older default gets only what is left of the
/// first check's wait, so a slow Template Manager can't double it.
#[tokio::test(start_paused = true)]
async fn a_recheck_after_an_older_default_shares_the_first_checks_wait() {
    use std::time::Duration;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 4)
            .delaying_policy_reads(Duration::from_secs(4)),
    );
    let (service, id) = override_with_cached_default(template_manager).await;
    let started = tokio::time::Instant::now();

    let error = service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect_err("the default stays older than the expected one");

    assert!(
        started.elapsed() <= Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    drain_service_tasks(&service).await;
}

/// A change notification that arrives while an update checks the default,
/// and that the check reads past, doesn't refuse the update: the default it
/// was checked against is the one after the change.
#[tokio::test(start_paused = true)]
async fn a_change_notification_the_check_read_past_doesnt_refuse_the_update() {
    use std::time::Duration;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 5)
            .delaying_policy_reads(Duration::from_secs(2)),
    );
    let (service, id) = override_with_cached_default(template_manager).await;
    let clear = service.set_network_policy(inherit_expecting(&id, Egress::Allow, 5));
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the check still reads: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    service
        .template_network_policy_updated(internal_request(
            crate::proto::TemplateNetworkPolicyUpdatedRequest {
                template: "seed".into(),
                policy: Some(wire_policy(Egress::Allow)),
                authority: wire_authority(PolicyAuthority::Cluster),
                generation: 5,
                policy_ref: String::new(),
            },
        ))
        .await
        .expect("the notification is accepted");

    clear
        .await
        .expect("the check read the default after the change");

    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.network_policy_override, None);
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

/// A cluster update at generation 0 carries no generation to compare, so the
/// store applies it over a cluster override at any generation. Its expected
/// default is checked like any other clear's.
#[tokio::test]
async fn a_generation_zero_cluster_clear_still_waits_for_the_expected_default() {
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 4)).await;
    let mut request = inherit_expecting(&id, Egress::Allow, 5);
    request.get_mut().policy_generation = 0;

    let error = service
        .set_network_policy(request)
        .await
        .expect_err("the served default is older than the expected one");

    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    assert_eq!(row.network_policy_generation, 2);
    drain_service_tasks(&service).await;
}

/// The template lookup can wait on Template Manager for seconds. A wake of
/// the same sandbox doesn't wait behind it.
#[tokio::test(start_paused = true)]
async fn a_clear_waits_for_its_template_lookup_without_holding_the_wake_lock() {
    use std::time::Duration;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 5)
            .delaying_policy_reads(Duration::from_secs(3)),
    );
    let (service, id) = override_with_cached_default(template_manager).await;
    let clear = service.set_network_policy(inherit_expecting(&id, Egress::Allow, 5));
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the lookup is still running: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }

    assert!(
        service.auto_lifecycle.wake_lock(&id).try_lock().is_ok(),
        "a wake would wait behind the template lookup"
    );
    clear.await.expect("the lookup completes within the wait");
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    drain_service_tasks(&service).await;
}

/// Inventory can remove a row while its update waits on the template lookup,
/// and a create can put back a row with the same ID. The update is decided
/// against the row it finds under the wake lock, as the same update sent
/// after the create would be.
#[tokio::test(start_paused = true)]
async fn a_clear_is_decided_against_the_row_found_after_its_template_lookup() {
    use std::time::Duration;
    let template_manager = Arc::new(
        fake_template_manager_serving(Egress::Allow, 5)
            .delaying_policy_reads(Duration::from_secs(3)),
    );
    let (service, id) = override_with_cached_default(template_manager).await;
    let mut request = inherit_expecting(&id, Egress::Allow, 5);
    request.get_mut().policy_generation = 0;
    let clear = service.set_network_policy(request);
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the lookup is still running: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    {
        let conn = service.db_conn().unwrap();
        crate::db::delete_sandbox(&conn, &id).unwrap();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        crate::db::set_network_policy_fields(
            &conn,
            &id,
            Some(&NetworkPolicyV1::deny_all()),
            7,
            PolicyAuthority::Cluster,
        )
        .unwrap();
    }

    clear.await.expect("the lookup completes within the wait");

    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.network_policy_override, None);
    assert_eq!(row.network_policy_generation, 8);
    drain_service_tasks(&service).await;
}

/// An update read a row whose override stays, so it checked no template
/// default. While it waited for the wake lock, the row changed to one that
/// inherits. The update has no check for that row; it is refused as aborted
/// with the dependency marker, so node-controller holds back only this
/// sandbox, and the next send makes the check.
#[tokio::test(start_paused = true)]
async fn a_clear_whose_row_came_to_need_a_template_check_while_it_waited_is_refused() {
    use std::time::Duration;
    let template_manager = Arc::new(fake_template_manager_serving(Egress::Allow, 5));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let mut request = inherit_expecting(&id, Egress::Allow, 5);
    request.get_mut().policy_generation = 2;
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let wake = wake_lock.lock().await;
    let clear = service.set_network_policy(request);
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the wake still holds the lock: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    crate::db::set_network_policy_fields(
        &service.db_conn().unwrap(),
        &id,
        Some(&NetworkPolicyV1::deny_all()),
        1,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    drop(wake);

    let error = clear
        .await
        .expect_err("the row now needs a check the update didn't make");

    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    assert_eq!(error.code(), tonic::Code::Aborted);
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// The same change of row under a clear without an expected default: there
/// was nothing to check, so the clear goes through against the row it finds.
#[tokio::test(start_paused = true)]
async fn a_clear_without_a_hint_whose_row_came_to_inherit_while_it_waited_goes_through() {
    use std::time::Duration;
    let template_manager = Arc::new(fake_template_manager_serving(Egress::Allow, 5));
    let (service, id) = override_with_cached_default(template_manager.clone()).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let request = set_policy_request(&id, None, true, 2, cluster);
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let wake = wake_lock.lock().await;
    let clear = service.set_network_policy(request);
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the wake still holds the lock: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    crate::db::set_network_policy_fields(
        &service.db_conn().unwrap(),
        &id,
        Some(&NetworkPolicyV1::deny_all()),
        1,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    drop(wake);

    clear
        .await
        .expect("a clear without a hint has nothing to check");

    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        None
    );
    drain_service_tasks(&service).await;
}

/// A request Sandbox Manager rejects by itself is rejected before the
/// template lookup, so a Template Manager failure can't answer for it.
#[tokio::test]
async fn a_request_rejected_locally_is_rejected_before_the_template_lookup() {
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::refusing(tonic::Status::unavailable(
            "template-manager is restarting",
        )),
    );
    let (service, id) = override_with_cached_default(template_manager.clone()).await;

    let mut both = inherit_expecting(&id, Egress::Allow, 5);
    both.get_mut().policy = Some(wire_policy(Egress::Deny));
    let error = service
        .set_network_policy(both)
        .await
        .expect_err("an override and inheritance together are invalid");
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");

    crate::db::set_pool_template(&service.db_conn().unwrap(), &id, Some("seed")).unwrap();
    let mut sync = inherit_expecting(&id, Egress::Allow, 5);
    sync.get_mut().sync_to_gateway = true;
    let error = service
        .set_network_policy(sync)
        .await
        .expect_err("a pool member takes no synchronous update");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        !pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );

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

/// node-controller can send an inheriting sandbox again, as when a full pass
/// revisits one it deferred. One that already inherits has no override to
/// clear, but its update still checks the default Template Manager serves,
/// and is refused when that default conflicts with the expected one.
#[tokio::test]
async fn an_update_for_a_sandbox_that_already_inherits_checks_the_served_default() {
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
    assert_eq!(template_manager.lookups().len(), 2);

    let mut conflicting = inherit_expecting(&id, Egress::Deny, 5);
    conflicting.get_mut().policy_generation = 5;
    let error = service
        .set_network_policy(conflicting)
        .await
        .expect_err("the served default conflicts at that generation");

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
    assert_eq!(template_manager.lookups().len(), 3);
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

/// A local clear can't remove an override the cluster owns, so it changes
/// nothing and doesn't wait on Template Manager's default.
#[tokio::test]
async fn a_local_clear_leaves_a_cluster_owned_override_without_a_template_lookup() {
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
        3,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            template_resolver: template_manager.clone(),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let mut request = tonic::Request::new(crate::proto::SetNetworkPolicyRequest {
        sandbox_id: id.clone(),
        inherit_template: true,
        authority: policy_proto::PolicyAuthority::Local as i32,
        ..Default::default()
    });
    request
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));

    service
        .set_network_policy(request)
        .await
        .expect("the cluster-owned override stays");

    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    assert_eq!(row.network_policy_authority, PolicyAuthority::Cluster);
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// An orphaned sandbox's effective policy is deny-all whatever its template's
/// default, so an inheriting update clears its override without asking
/// Template Manager, as it did before the check.
#[tokio::test]
async fn an_orphaned_inheritor_clears_its_override_without_a_template_lookup() {
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::refusing(tonic::Status::unavailable(
            "template-manager is restarting",
        )),
    );
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::service::reconcile::tests::insert_created_test_sandbox(
        &conn,
        &id,
        SandboxState::Stopped,
        &crate::service::reconcile::tests::TestCreate {
            template: Some(pplx_space_template_model::ORPHANED_SANDBOX_TEMPLATE),
            ..Default::default()
        },
    );
    crate::db::set_network_policy_fields(
        &conn,
        &id,
        Some(&stored_policy(Egress::Allow)),
        2,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            template_resolver: template_manager.clone(),
            ..SandboxManagerServiceOptions::for_test()
        },
    );

    let response = service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("an orphaned sandbox has no template default to wait for")
        .into_inner();

    assert_eq!(response.effective_policy, Some(wire_policy(Egress::Deny)));
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// An orphan's clear carries no template default to check, so with
/// `only_if_orphaned` Sandbox Manager writes it only while the sandbox is
/// still orphaned. One that stopped being orphaned, as recovery's adoption
/// does, keeps its override, and the update is refused for this sandbox.
#[tokio::test]
async fn an_orphan_only_clear_keeps_the_override_of_a_sandbox_no_longer_orphaned() {
    let conn = crate::db::test_conn();
    let [adopted, orphan] = std::array::from_fn::<_, 2, _>(|_| SandboxId::new().to_string());
    insert_test_sandbox(&conn, &adopted, SandboxState::Stopped);
    crate::service::reconcile::tests::insert_created_test_sandbox(
        &conn,
        &orphan,
        SandboxState::Stopped,
        &crate::service::reconcile::tests::TestCreate {
            template: Some(pplx_space_template_model::ORPHANED_SANDBOX_TEMPLATE),
            ..Default::default()
        },
    );
    for id in [&adopted, &orphan] {
        crate::db::set_network_policy_fields(
            &conn,
            id,
            Some(&stored_policy(Egress::Allow)),
            2,
            PolicyAuthority::Cluster,
        )
        .unwrap();
    }
    let service = service_with_template_policy(conn, Egress::Deny, 3).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let orphan_only = |id: &str| {
        let mut request = set_policy_request(id, None, true, 3, cluster);
        request.get_mut().only_if_orphaned = true;
        request
    };

    let error = service
        .set_network_policy(orphan_only(&adopted))
        .await
        .expect_err("a sandbox that isn't orphaned keeps its override");
    assert_eq!(error.code(), tonic::Code::Aborted, "{error}");
    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    assert_eq!(
        service
            .lookup_sandbox(&adopted)
            .unwrap()
            .network_policy_override,
        Some(stored_policy(Egress::Allow))
    );

    service
        .set_network_policy(orphan_only(&orphan))
        .await
        .expect("an orphan's override is cleared");
    assert!(
        service
            .lookup_sandbox(&orphan)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    drain_service_tasks(&service).await;
}

/// An orphan-only clear read an orphan, then waited for the wake lock while
/// the sandbox was adopted. The orphan check runs under the lock, so the
/// clear is refused as aborted with the dependency marker and the adopted
/// sandbox keeps its override.
#[tokio::test(start_paused = true)]
async fn an_orphan_adopted_while_its_clear_waited_keeps_its_override() {
    use std::time::Duration;
    let conn = crate::db::test_conn();
    let orphan = SandboxId::new().to_string();
    crate::service::reconcile::tests::insert_created_test_sandbox(
        &conn,
        &orphan,
        SandboxState::Stopped,
        &crate::service::reconcile::tests::TestCreate {
            template: Some(pplx_space_template_model::ORPHANED_SANDBOX_TEMPLATE),
            ..Default::default()
        },
    );
    crate::db::set_network_policy_fields(
        &conn,
        &orphan,
        Some(&stored_policy(Egress::Allow)),
        2,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    let service = service_with_template_policy(conn, Egress::Deny, 3).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let mut request = set_policy_request(&orphan, None, true, 3, cluster);
    request.get_mut().only_if_orphaned = true;
    let wake_lock = service.auto_lifecycle.wake_lock(&orphan);
    let wake = wake_lock.lock().await;
    let clear = service.set_network_policy(request);
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the wake still holds the lock: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    service
        .db_conn()
        .unwrap()
        .execute_batch(&format!(
            "UPDATE sandboxes SET template = 'seed' WHERE id = '{orphan}'"
        ))
        .unwrap();
    drop(wake);

    let error = clear
        .await
        .expect_err("the sandbox was adopted while the clear waited");

    assert_eq!(error.code(), tonic::Code::Aborted, "{error}");
    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    assert_eq!(
        service
            .lookup_sandbox(&orphan)
            .unwrap()
            .network_policy_override,
        Some(stored_policy(Egress::Allow))
    );
    drain_service_tasks(&service).await;
}

/// `request`, carrying `reference` as its expected policy reference.
fn guarded(
    mut request: tonic::Request<crate::proto::SetNetworkPolicyRequest>,
    reference: &pplx_space_net_common::EffectiveNetworkPolicyRef,
) -> tonic::Request<crate::proto::SetNetworkPolicyRequest> {
    request.get_mut().expected_policy_ref = reference.to_string();
    request
}

fn cluster_reference(
    scope: pplx_space_net_common::EffectiveNetworkPolicyRefScope,
    owner: &str,
    generation: u64,
    egress: Egress,
) -> pplx_space_net_common::EffectiveNetworkPolicyRef {
    pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
        scope,
        owner,
        generation,
        pplx_space_net_common::network_policy_hash(&stored_policy(egress)),
    )
    .unwrap()
}

/// An override whose expected reference names the sandbox, the request's
/// generation and the digest of the policy it decodes to is stored.
#[tokio::test]
async fn a_guarded_override_is_stored_when_its_reference_matches() {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::Sandbox;
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;

    service
        .set_network_policy(guarded(
            set_policy_request(&id, Some(Egress::Allow), false, 3, cluster),
            &cluster_reference(Sandbox, &id, 3, Egress::Allow),
        ))
        .await
        .expect("the reference matches the override");

    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::allow_all())
    );
    assert_eq!(row.network_policy_generation, 3);
    drain_service_tasks(&service).await;
}

/// A reference's digest names the same policy in either case: an expected
/// reference spelled in uppercase admits the override or the clear it names.
#[tokio::test]
async fn a_guarded_update_takes_its_reference_digest_in_either_case() {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    let uppercase = |reference: pplx_space_net_common::EffectiveNetworkPolicyRef| {
        let reference = reference.to_string();
        let (rest, digest) = reference.rsplit_once(':').unwrap();
        assert!(digest.bytes().any(|byte| byte.is_ascii_alphabetic()));
        format!("{rest}:{}", digest.to_ascii_uppercase())
    };
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;

    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let mut request = set_policy_request(&id, Some(Egress::Allow), false, 3, cluster);
    request.get_mut().expected_policy_ref =
        uppercase(cluster_reference(Sandbox, &id, 3, Egress::Allow));
    service
        .set_network_policy(request)
        .await
        .expect("the override's reference matches in uppercase");
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::allow_all())
    );
    drain_service_tasks(&service).await;

    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let mut request = inherit_expecting(&id, Egress::Allow, 5);
    request.get_mut().expected_policy_ref =
        uppercase(cluster_reference(Template, "seed", 5, Egress::Allow));
    service
        .set_network_policy(request)
        .await
        .expect("the clear's reference matches in uppercase");
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    drain_service_tasks(&service).await;
}

/// An override whose expected reference names another policy, generation or
/// scope is refused as a reference mismatch, and nothing changes.
#[tokio::test]
async fn a_guarded_override_whose_reference_differs_is_refused_unchanged() {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    type ReferenceFor = fn(&str) -> pplx_space_net_common::EffectiveNetworkPolicyRef;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let cases: [(&str, ReferenceFor); 3] = [
        ("another policy", |id: &str| {
            cluster_reference(Sandbox, id, 3, Egress::Deny)
        }),
        ("another generation", |id: &str| {
            cluster_reference(Sandbox, id, 4, Egress::Allow)
        }),
        ("the template's scope", |_: &str| {
            cluster_reference(Template, "seed", 3, Egress::Allow)
        }),
    ];
    for (name, reference) in cases {
        let (service, id) =
            override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;

        let error = service
            .set_network_policy(guarded(
                set_policy_request(&id, Some(Egress::Allow), false, 3, cluster),
                &reference(&id),
            ))
            .await
            .expect_err(name);

        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{name}: {error}"
        );
        assert!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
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

/// A guarded cluster override whose generation Sandbox Manager can't store is
/// invalid and changes nothing, so a matching reference never stands for a
/// generation other than the stored one. The largest storable generation is
/// stored.
#[tokio::test]
async fn a_guarded_override_beyond_the_storable_generation_is_refused_unchanged() {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::Sandbox;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let largest = i64::MAX as u64;
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;

    let error = service
        .set_network_policy(guarded(
            set_policy_request(&id, Some(Egress::Allow), false, largest + 1, cluster),
            &cluster_reference(Sandbox, &id, largest + 1, Egress::Allow),
        ))
        .await
        .expect_err("the generation can't be stored");
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    assert_eq!(row.network_policy_generation, 2);

    service
        .set_network_policy(guarded(
            set_policy_request(&id, Some(Egress::Allow), false, largest, cluster),
            &cluster_reference(Sandbox, &id, largest, Egress::Allow),
        ))
        .await
        .expect("the largest storable generation is stored");
    assert_eq!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_generation,
        largest
    );
    drain_service_tasks(&service).await;
}

/// An inheriting update's expected reference names the template default it
/// expects. One a generation behind that default, as when the template changed
/// between two reads of the cluster, is a template-policy dependency status
/// the caller retries, and the override stays. One without an expected
/// default is invalid.
#[tokio::test]
async fn a_guarded_inheritor_needs_a_reference_to_its_expected_default() {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::Template;
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    service
        .set_network_policy(guarded(
            inherit_expecting(&id, Egress::Allow, 5),
            &cluster_reference(Template, "seed", 5, Egress::Allow),
        ))
        .await
        .expect("the reference names the expected default");
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    drain_service_tasks(&service).await;

    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let error = service
        .set_network_policy(guarded(
            inherit_expecting(&id, Egress::Allow, 5),
            &cluster_reference(Template, "seed", 4, Egress::Allow),
        ))
        .await
        .expect_err("the reference is a generation behind the expected default");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(pplx_space_sbx_mgr_client::is_template_policy_dependency(
        &error
    ));
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    drain_service_tasks(&service).await;

    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let error = service
        .set_network_policy(guarded(
            set_policy_request(&id, None, true, 3, cluster),
            &cluster_reference(Template, "seed", 5, Egress::Allow),
        ))
        .await
        .expect_err("a reference needs the default it names");
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    drain_service_tasks(&service).await;
}

#[tokio::test]
async fn an_unparsable_expected_reference_is_invalid() {
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;
    let mut request = set_policy_request(&id, Some(Egress::Allow), false, 3, cluster);
    request.get_mut().expected_policy_ref = "not a policy reference".to_string();

    let error = service.set_network_policy(request).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
    drain_service_tasks(&service).await;
}

/// An update naming both an override and inheritance is invalid whatever its
/// reference names, so a reference to another default can't turn it into a
/// status the caller retries.
#[tokio::test]
async fn an_update_naming_an_override_and_inheritance_is_invalid_before_its_reference_is_checked() {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::Template;
    let (service, id) =
        override_with_cached_default(template_manager_serving(Egress::Allow, 5)).await;
    let mut request = guarded(
        inherit_expecting(&id, Egress::Allow, 5),
        &cluster_reference(Template, "seed", 4, Egress::Allow),
    );
    request.get_mut().policy = Some(wire_policy(Egress::Deny));

    let error = service.set_network_policy(request).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(
        !pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    drain_service_tasks(&service).await;
}

/// A sandbox inheriting `default`, on a Sandbox Manager whose Template
/// Manager refuses lookups.
async fn inheriting_with_cached_default(
    default: NetworkPolicyV1,
) -> (
    SandboxManagerService,
    String,
    Arc<crate::template_resolver::fake::FakeTemplateResolver>,
) {
    let template_manager = Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::refusing(tonic::Status::unavailable(
            "template-manager is restarting",
        )),
    );
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            template_resolver: template_manager.clone(),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let cached = EffectiveNetworkPolicy::new(default, 4, PolicyAuthority::Cluster, true);
    service
        .template_network_policies
        .get_or_fetch_with("seed", move |_| async move { Ok(cached) })
        .await
        .unwrap();
    (service, id, template_manager)
}

/// Once Sandbox Manager accepts forward rules, an update without an expected
/// reference reads the template default when the sandbox inherits it before
/// or after the update, unless the update leaves the policy in place,
/// including a cluster update at or below the row's cluster generation. It
/// reads the default only from the cache, never waiting on Template Manager
/// under the wake lock, so a default the cache doesn't hold refuses it.
#[tokio::test]
async fn an_unguarded_update_reads_the_template_default_only_when_it_counts() {
    use crate::db::ForwardRulesWrite::Unguarded;
    use PolicyAuthority::{Cluster, Local};
    let (service, inheriting, template_manager) =
        inheriting_with_cached_default(crate::service::host_control::tests::forward_rule_policy())
            .await;
    let overridden = |authority| {
        let id = SandboxId::new().to_string();
        let db = service.db_conn().unwrap();
        insert_test_sandbox(&db, &id, SandboxState::Stopped);
        crate::db::set_network_policy_fields(
            &db,
            &id,
            Some(&NetworkPolicyV1::deny_all()),
            3,
            authority,
        )
        .unwrap();
        id
    };
    let cluster_owned = overridden(Cluster);
    let locally_owned = overridden(Local);
    // (sandbox, requested authority and generation, installs an override,
    // reads the default). The overridden rows are at generation 3.
    let cases = [
        (&inheriting, Cluster, 5, true, true),
        (&inheriting, Cluster, 5, false, true),
        (&cluster_owned, Cluster, 5, false, true),
        (&cluster_owned, Cluster, 2, false, false),
        (&cluster_owned, Cluster, 3, false, false),
        (&cluster_owned, Cluster, 5, true, false),
        (&cluster_owned, Local, 0, true, false),
        (&cluster_owned, Local, 0, false, false),
        (&locally_owned, Cluster, 5, false, false),
        (&locally_owned, Local, 0, false, true),
    ];
    for (id, authority, generation, installs_override, reads) in cases {
        let sandbox = service.lookup_sandbox(id).unwrap();
        assert_eq!(
            service
                .unguarded_forward_rules(
                    true,
                    &sandbox,
                    authority,
                    generation,
                    installs_override,
                    None
                )
                .await
                .unwrap(),
            Unguarded {
                template_default_has_rules: reads
            },
            "{authority:?} update at generation {generation} installing an override: \
             {installs_override}, on {:?} {:?}",
            sandbox.network_policy_authority,
            sandbox.network_policy_override.is_some(),
        );
        assert_eq!(
            service
                .unguarded_forward_rules(
                    false,
                    &sandbox,
                    authority,
                    generation,
                    installs_override,
                    None
                )
                .await
                .unwrap(),
            Unguarded {
                template_default_has_rules: false
            }
        );
    }

    service.template_network_policies.invalidate("seed").await;
    let sandbox = service.lookup_sandbox(&inheriting).unwrap();
    let error = service
        .unguarded_forward_rules(true, &sandbox, Cluster, 5, true, None)
        .await
        .unwrap_err();
    // Only this sandbox is held back, until its next send.
    assert_eq!(error.code(), tonic::Code::Aborted, "{error}");
    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// Before the wake lock, an update without an expected reference fetches the
/// template default it reads under the lock, and only when it reads one.
#[tokio::test]
async fn an_unguarded_update_fetches_the_template_default_before_the_lock_only_when_it_counts() {
    use crate::db::ForwardRulesWrite::Unguarded;
    use PolicyAuthority::Cluster;
    let template_manager = template_manager_serving(Egress::Allow, 5);
    let conn = crate::db::test_conn();
    let inheriting = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &inheriting, SandboxState::Stopped);
    let cluster_owned = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &cluster_owned, SandboxState::Stopped);
    crate::db::set_network_policy_fields(
        &conn,
        &cluster_owned,
        Some(&NetworkPolicyV1::deny_all()),
        3,
        Cluster,
    )
    .unwrap();
    let orphan = SandboxId::new().to_string();
    crate::service::reconcile::tests::insert_created_test_sandbox(
        &conn,
        &orphan,
        SandboxState::Stopped,
        &crate::service::reconcile::tests::TestCreate {
            template: Some(pplx_space_template_model::ORPHANED_SANDBOX_TEMPLATE),
            ..Default::default()
        },
    );
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            template_resolver: template_manager.clone(),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let inheriting = service.lookup_sandbox(&inheriting).unwrap();
    let cluster_owned = service.lookup_sandbox(&cluster_owned).unwrap();
    let orphan = service.lookup_sandbox(&orphan).unwrap();

    // Nothing is fetched while Sandbox Manager refuses forward rules, for an
    // update that leaves the policy in place, or for an orphan.
    for (accepts, sandbox, generation) in [
        (false, &inheriting, 5),
        (true, &cluster_owned, 3),
        (true, &orphan, 5),
    ] {
        service
            .prefetch_unguarded_template_default(accepts, sandbox, Cluster, generation, false)
            .await
            .unwrap();
    }
    assert!(template_manager.lookups().is_empty());

    service
        .prefetch_unguarded_template_default(true, &inheriting, Cluster, 5, false)
        .await
        .unwrap();
    let fetched = template_manager.lookups().len();
    assert!(fetched > 0);
    // The locked section reads it from the cache.
    assert_eq!(
        service
            .unguarded_forward_rules(true, &inheriting, Cluster, 5, false, None)
            .await
            .unwrap(),
        Unguarded {
            template_default_has_rules: false
        }
    );
    assert_eq!(template_manager.lookups().len(), fetched);
    drain_service_tasks(&service).await;
}

/// While Sandbox Manager refuses forward rules, no template default it reads
/// can have them, so an override for an inheriting sandbox doesn't wait on
/// Template Manager's default.
#[tokio::test]
async fn an_unguarded_override_for_an_inheritor_doesnt_wait_on_template_manager() {
    let (service, id, template_manager) =
        inheriting_with_cached_default(NetworkPolicyV1::deny_all()).await;
    service.template_network_policies.invalidate("seed").await;
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;

    service
        .set_network_policy(set_policy_request(
            &id,
            Some(Egress::Allow),
            false,
            3,
            cluster,
        ))
        .await
        .expect("the override is stored");

    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::allow_all())
    );
    assert!(template_manager.lookups().is_empty());
    drain_service_tasks(&service).await;
}

/// A request that names the policy it expects isn't refused for forward
/// rules in the override it replaces, which an unguarded one would be.
#[tokio::test]
async fn a_guarded_update_is_not_checked_for_forward_rules_here() {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::Sandbox;
    let (service, id, _) =
        inheriting_with_cached_default(crate::service::host_control::tests::forward_rule_policy())
            .await;
    crate::db::set_network_policy_fields(
        &service.db_conn().unwrap(),
        &id,
        Some(&crate::service::host_control::tests::forward_rule_policy()),
        2,
        crate::db::PolicyAuthority::Cluster,
    )
    .unwrap();
    let cluster = policy_proto::PolicyAuthority::Cluster as i32;

    service
        .set_network_policy(guarded(
            set_policy_request(&id, Some(Egress::Allow), false, 3, cluster),
            &cluster_reference(Sandbox, &id, 3, Egress::Allow),
        ))
        .await
        .expect("a guarded update replaces the override");

    assert_eq!(
        service.lookup_sandbox(&id).unwrap().network_policy_override,
        Some(NetworkPolicyV1::allow_all())
    );
    drain_service_tasks(&service).await;
}

/// The policy detail reports the reference the gateway installed, as
/// recorded with the applied generation.
#[tokio::test]
async fn the_policy_detail_reports_the_installed_reference() {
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
    assert!(
        crate::db::mark_network_policy_applied(
            &conn,
            &id,
            crate::db::NetworkPolicyAppliedSource::Override,
            2,
            crate::db::PolicyAuthority::Cluster,
            None,
            "installed-a",
        )
        .unwrap()
    );
    let service = SandboxManagerService::for_test(conn);

    let response = service
        .get_network_policy(internal_request(crate::proto::GetNetworkPolicyRequest {
            sandbox_ids: vec![id.clone()],
        }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.policies.len(), 1);
    assert_eq!(response.policies[0].applied_policy_ref, "installed-a");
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

/// Template Manager serving `egress` at `generation` under `authority`.
fn template_manager_serving_under(
    authority: PolicyAuthority,
    generation: u64,
    egress: Egress,
) -> Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    let policy = wire_policy(egress);
    Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let mut response =
                tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                    network_policy: Some(policy.clone()),
                    network_policy_generation: generation,
                    network_policy_authority: wire_authority(authority),
                    ..Default::default()
                });
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ))
}

/// A guarded clear expecting `egress` at `generation` under `authority`, with
/// the matching template reference.
fn guarded_clear_expecting(
    id: &str,
    authority: PolicyAuthority,
    generation: u64,
    egress: Egress,
) -> tonic::Request<crate::proto::SetNetworkPolicyRequest> {
    use pplx_space_net_common::EffectiveNetworkPolicyRefScope::Template;
    let mut request = inherit_expecting(id, egress, generation);
    request.get_mut().template_network_policy_authority = wire_authority(authority);
    let reference = match authority {
        PolicyAuthority::Cluster => cluster_reference(Template, "seed", generation, egress),
        PolicyAuthority::Local => pplx_space_net_common::EffectiveNetworkPolicyRef::local(
            Template,
            "seed",
            pplx_space_net_common::network_policy_hash(&stored_policy(egress)),
        )
        .unwrap(),
    };
    guarded(request, &reference)
}

/// The override `override_with_cached_default` stored, unchanged.
fn assert_override_kept(service: &SandboxManagerService, id: &str, case: &str) {
    let row = service.lookup_sandbox(id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all()),
        "{case}"
    );
    assert_eq!(row.network_policy_generation, 2, "{case}");
    assert_eq!(
        row.network_policy_authority,
        PolicyAuthority::Cluster,
        "{case}"
    );
}

/// A guarded clear expecting the template's default at generation 5 clears
/// the override only onto a served default with the expected content, a
/// local one or one at the same or a newer cluster generation, or onto
/// deny-all. A local or newer default
/// with other content is refused with the template-policy dependency marker
/// and the row is unchanged; an older default is still unavailable.
#[tokio::test(start_paused = true)]
async fn a_guarded_clear_over_a_served_default_other_than_the_expected_one() {
    use PolicyAuthority::{Cluster, Local};
    use pplx_space_net_common::proto::NetworkPolicyApplyDecision::{Apply, Skip};
    // The served default's authority, generation and policy, and the refusal
    // code, if the override stays.
    let cases = [
        (Local, 0, Egress::Allow, None),
        (Cluster, 6, Egress::Allow, None),
        (
            Local,
            0,
            Egress::Ruled,
            Some(tonic::Code::FailedPrecondition),
        ),
        (
            Cluster,
            6,
            Egress::Ruled,
            Some(tonic::Code::FailedPrecondition),
        ),
        (Local, 0, Egress::Deny, None),
        (Cluster, 6, Egress::Deny, None),
        (Cluster, 4, Egress::Allow, Some(tonic::Code::Unavailable)),
    ];
    for (index, (authority, generation, served, refused)) in cases.into_iter().enumerate() {
        let digest = pplx_space_net_common::network_policy_hash(&stored_policy(served));
        let (service, id) = override_with_cached_default(template_manager_serving_under(
            authority, generation, served,
        ))
        .await;
        for pass in 1..=2 {
            let case = format!("case {index}, pass {pass}");
            let answer = service
                .set_network_policy(guarded_clear_expecting(&id, Cluster, 5, Egress::Allow))
                .await;
            if let Some(code) = refused {
                let error = answer.expect_err(&case);
                assert_eq!(error.code(), code, "{case}: {error}");
                assert!(
                    pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
                    "{case}"
                );
                assert_override_kept(&service, &id, &case);
            } else {
                let decision = if pass == 1 { Apply } else { Skip };
                assert_eq!(
                    answer.expect(&case).into_inner().apply_decision,
                    decision as i32,
                    "{case}"
                );
                let row = service.lookup_sandbox(&id).unwrap();
                assert!(row.network_policy_override.is_none(), "{case}");
                let inherited = service.template_network_policies.cached("seed").await;
                assert_eq!(inherited.expect(&case).policy_hash, digest, "{case}");
            }
        }
        drain_service_tasks(&service).await;
    }
}

/// After a refusal for other content, a cluster hint with the served
/// default's content clears the override onto it, a served local default
/// included.
#[tokio::test(start_paused = true)]
async fn a_refused_guarded_clear_converges_once_the_served_default_is_expected() {
    use PolicyAuthority::{Cluster, Local};
    for (authority, generation) in [(Local, 0), (Cluster, 6)] {
        let case = format!("{authority:?} generation {generation}");
        let (service, id) = override_with_cached_default(template_manager_serving_under(
            authority,
            generation,
            Egress::Ruled,
        ))
        .await;
        let error = service
            .set_network_policy(guarded_clear_expecting(&id, Cluster, 5, Egress::Allow))
            .await
            .expect_err(&case);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {error}"
        );
        assert_override_kept(&service, &id, &case);

        service
            .set_network_policy(guarded_clear_expecting(&id, Cluster, 6, Egress::Ruled))
            .await
            .expect(&case);
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.network_policy_override.is_none(), "{case}");
        drain_service_tasks(&service).await;
    }
}

/// A clear without an expected reference keeps its behavior: a local or
/// newer default clears the override whatever its content.
#[tokio::test(start_paused = true)]
async fn an_unguarded_clear_takes_a_newer_or_local_default_with_other_content() {
    use PolicyAuthority::{Cluster, Local};
    for (authority, generation) in [(Local, 0), (Cluster, 6)] {
        let case = format!("{authority:?} generation {generation}");
        let (service, id) = override_with_cached_default(template_manager_serving_under(
            authority,
            generation,
            Egress::Ruled,
        ))
        .await;
        service
            .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
            .await
            .expect(&case);
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.network_policy_override.is_none(), "{case}");
        drain_service_tasks(&service).await;
    }
}

/// A refused guarded clear keeps the override even when it allows more than
/// both the expected default and the served one.
#[tokio::test(start_paused = true)]
async fn a_refused_guarded_clear_keeps_an_allow_all_override() {
    use PolicyAuthority::{Cluster, Local};
    for (authority, generation) in [(Local, 0), (Cluster, 6)] {
        let case = format!("{authority:?} generation {generation}");
        let (service, id) = override_with_cached_default_holding(
            template_manager_serving_under(authority, generation, Egress::RuledOther),
            &NetworkPolicyV1::allow_all(),
        )
        .await;

        let error = service
            .set_network_policy(guarded_clear_expecting(&id, Cluster, 5, Egress::Ruled))
            .await
            .expect_err(&case);

        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {error}"
        );
        assert!(
            pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
            "{case}"
        );
        let row = service.lookup_sandbox(&id).unwrap();
        assert_eq!(
            row.network_policy_override,
            Some(NetworkPolicyV1::allow_all()),
            "{case}"
        );
        assert_eq!(row.network_policy_generation, 2, "{case}");
        drain_service_tasks(&service).await;
    }
}

/// Template Manager without the current-read RPC, serving `egress` at
/// `generation` under cluster authority, `answers` shared so a test can
/// change it between sends.
fn template_manager_without_read(
    answers: Arc<std::sync::Mutex<(u64, Egress)>>,
) -> Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    Arc::new(
        crate::template_resolver::fake::FakeTemplateResolver::new(move || {
            let (generation, egress) = *answers.lock().unwrap();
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
        .refusing_policy_reads(tonic::Status::unimplemented("no such method")),
    )
}

/// With a Template Manager answering only through the cache, a cached
/// default that fails only the content check isn't kept: once the default
/// changes, the next guarded clear reads the new one and clears onto it.
#[tokio::test(start_paused = true)]
async fn a_cached_default_refused_for_its_content_is_read_again() {
    let answers = Arc::new(std::sync::Mutex::new((6, Egress::RuledOther)));
    let (service, id) =
        override_with_cached_default(template_manager_without_read(answers.clone())).await;

    let error = service
        .set_network_policy(guarded_clear_expecting(
            &id,
            PolicyAuthority::Cluster,
            5,
            Egress::Allow,
        ))
        .await
        .expect_err("the served default has other content");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(pplx_space_sbx_mgr_client::is_template_policy_dependency(
        &error
    ));
    assert_override_kept(&service, &id, "refused");
    assert!(
        service
            .template_network_policies
            .cached("seed")
            .await
            .is_none(),
        "the refused default isn't kept"
    );

    *answers.lock().unwrap() = (7, Egress::Allow);
    service
        .set_network_policy(guarded_clear_expecting(
            &id,
            PolicyAuthority::Cluster,
            7,
            Egress::Allow,
        ))
        .await
        .expect("the new default is read without waiting for the cache to expire");
    let row = service.lookup_sandbox(&id).unwrap();
    assert!(row.network_policy_override.is_none());
    drain_service_tasks(&service).await;
}

/// With a Template Manager answering only through the cache, a guarded
/// clear expecting a default Template Manager doesn't serve yet is still
/// retried and takes it once served; a clear without a reference still
/// takes a newer default with other content.
#[tokio::test(start_paused = true)]
async fn the_cache_only_path_keeps_its_retry_and_unguarded_clears() {
    let answers = Arc::new(std::sync::Mutex::new((4, Egress::Allow)));
    let (service, id) =
        override_with_cached_default(template_manager_without_read(answers.clone())).await;

    let error = service
        .set_network_policy(guarded_clear_expecting(
            &id,
            PolicyAuthority::Cluster,
            5,
            Egress::Allow,
        ))
        .await
        .expect_err("the served default is older");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert_override_kept(&service, &id, "older");

    *answers.lock().unwrap() = (5, Egress::Allow);
    service
        .set_network_policy(guarded_clear_expecting(
            &id,
            PolicyAuthority::Cluster,
            5,
            Egress::Allow,
        ))
        .await
        .expect("the expected default is served now");
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    drain_service_tasks(&service).await;

    let answers = Arc::new(std::sync::Mutex::new((6, Egress::RuledOther)));
    let (service, id) = override_with_cached_default(template_manager_without_read(answers)).await;
    service
        .set_network_policy(inherit_expecting(&id, Egress::Allow, 5))
        .await
        .expect("a clear without a reference takes the newer default");
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .network_policy_override
            .is_none()
    );
    drain_service_tasks(&service).await;
}
