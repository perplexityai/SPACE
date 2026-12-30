//! A retried activation asks the control plane whether its execution is still
//! current before it starts the runtime: kubelet retries a pod whose first
//! launch failed with the identity the failure kept open, after the control
//! plane may have retired that execution.

use super::*;
use crate::service::recovery_cross_node::tests::Checkpoint;
use crate::service::start::tests::received_suspend;

use pplx_space_node_api_client::proto::{
    ExecutionCurrency, GetExecutionCurrencyRequest, GetExecutionCurrencyResponse,
};
use pplx_space_sandbox_model::{RouteGeneration, SandboxActivationAttemptId};

#[derive(Clone)]
struct CurrencyClusterApi {
    response: GetExecutionCurrencyResponse,
    replies: Arc<std::sync::Mutex<std::collections::VecDeque<GetExecutionCurrencyResponse>>>,
}

/// Holds the answer to the next question about a sandbox until
/// [`Self::answer`]. The stub serves from the parent of the process the test
/// body runs in, so the two meet in a directory named after the sandbox.
struct HeldQuestion(std::path::PathBuf);

impl HeldQuestion {
    fn directory(id: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("held-currency-question-{id}"))
    }

    fn hold(id: &str) -> Self {
        let directory = Self::directory(id);
        std::fs::create_dir(&directory).unwrap();
        Self(directory)
    }

    fn is_asked(&self) -> bool {
        self.0.join("asked").exists()
    }

    async fn asked(&self) {
        tokio::time::timeout(Duration::from_secs(4), async {
            while !self.is_asked() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the control plane is asked");
    }

    fn answer(self) {}

    /// The stub's side: waits for the answer to be let go, if it is held.
    async fn wait(id: &str) {
        let directory = Self::directory(id);
        if std::fs::write(directory.join("asked"), []).is_ok() {
            while directory.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}

impl Drop for HeldQuestion {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl CurrencyClusterApi {
    fn new(currency: ExecutionCurrency) -> Self {
        Self {
            response: GetExecutionCurrencyResponse {
                currency: currency.into(),
                ..Default::default()
            },
            replies: Default::default(),
        }
    }

    fn unpublished() -> Self {
        let mut api = Self::new(ExecutionCurrency::Current);
        api.response.pod_uid = Some("restore-pod".into());
        api
    }

    fn bound() -> Self {
        let mut api = Self::unpublished();
        api.response.route_activation_id =
            Some(crate::service::recovery_cross_node::tests::RESTORE_ROUTE.into());
        api
    }
}

impl tonic::server::NamedService for CurrencyClusterApi {
    const NAME: &'static str = "space.node.api.v1.ClusterApi";
}

impl tonic::server::UnaryService<GetExecutionCurrencyRequest> for CurrencyClusterApi {
    type Response = GetExecutionCurrencyResponse;
    type Future = futures_util::future::BoxFuture<
        'static,
        Result<tonic::Response<Self::Response>, tonic::Status>,
    >;

    fn call(&mut self, request: tonic::Request<GetExecutionCurrencyRequest>) -> Self::Future {
        let response = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| self.response.clone());
        Box::pin(async move {
            HeldQuestion::wait(&request.into_inner().sandbox_id).await;
            Ok(tonic::Response::new(response))
        })
    }
}

impl<B> tower::Service<http::Request<B>> for CurrencyClusterApi
where
    B: http_body::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = futures_util::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let path = request.uri().path().to_owned();
        let stub = self.clone();
        Box::pin(async move {
            if path.ends_with("/GetExecutionCurrency") {
                let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                Ok(grpc.unary(stub, request).await)
            } else {
                Ok(tonic::Status::unimplemented(path).into_http())
            }
        })
    }
}

/// A suspended sandbox whose restore of `GENERATION` began under a cluster-
/// fenced route identity, leaving the open claim a retry of that pod matches.
fn begun_restore() -> (
    SandboxManagerService,
    String,
    crate::db::route_activation_claims::OpenRouteActivationClaim,
    pplx_space_sandbox_model::SpaceApiRouteIdentity,
) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    // The suspend's capture, which a failed restore's cleanup keeps.
    crate::service::tests::service_tests::register_full_suspend_artifact(&conn, &id);
    let (claim, _, route) = begin_restore(&conn, &id, None);
    (SandboxManagerService::for_test(conn), id, claim, route)
}

/// Begin a restore of the suspended row `id` at `GENERATION` under a fresh
/// cluster-fenced route identity, and the operation attempt `operation` when
/// an API-driven wake names one apart from the route's, returning its open
/// claim, episode and route identity.
fn begin_restore(
    conn: &crate::db::Connection,
    id: &str,
    operation: Option<SandboxActivationAttemptId>,
) -> (
    crate::db::route_activation_claims::OpenRouteActivationClaim,
    crate::db::CleanupEpisode,
    pplx_space_sandbox_model::SpaceApiRouteIdentity,
) {
    let attempt = SandboxActivationAttemptId::new();
    let route = pplx_space_sandbox_model::SpaceApiRouteIdentity {
        sandbox_id: Some(id.parse().unwrap()),
        route_generation: Some(RouteGeneration::new(GENERATION as u64).unwrap()),
        execution_generation: Some(generation(GENERATION)),
        current_node_id: Some(crate::service::test_options::test_node_id()),
        substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        activation_attempt_id: Some(attempt),
        pod_uid: Some("retried-pod".parse().unwrap()),
    };
    let provenance = crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced;
    let claim =
        crate::db::route_activation_claims::OpenRouteActivationClaim::for_cluster_fenced_identity(
            &route, provenance,
        )
        .unwrap();
    let episode = crate::db::begin_activation_with_route_evidence(
        conn,
        id,
        SandboxState::Suspended,
        crate::db::ActivationKind::Restore,
        Some(generation(GENERATION)),
        Some(attempt),
        crate::db::ActivationRouteAdmission {
            evidence: crate::auto_lifecycle_delete_receipts::RouteEvidence::from_identity(
                &route, provenance,
            ),
            open_claim: Some(&claim),
            operation_activation_attempt_id: operation,
            ..Default::default()
        },
    )
    .unwrap()
    .expect("the restore claims the suspended row");
    (claim, episode, route)
}

/// A restore of `GENERATION` whose prepare failed: the node's cleanup rolled
/// the row back to `suspended`, recorded the rollback receipt the control
/// plane applies to retire the execution, and kept the claim open, so
/// kubelet's retry of the same pod matches it.
fn rolled_back_restore(
    operation: Option<SandboxActivationAttemptId>,
) -> (
    SandboxManagerService,
    String,
    crate::db::route_activation_claims::OpenRouteActivationClaim,
) {
    let conn = crate::db::test_conn();
    let (id, _) =
        crate::db::test_fixtures::state_write_fixtures::insert_suspended_with_artifact(&conn);
    let (claim, episode, _) = begin_restore(&conn, &id, operation);
    crate::db::request_cleanup_episode(
        &conn,
        &id,
        episode.id,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestorePrepareFailed,
        "restore prepare failed",
    )
    .unwrap();
    crate::db::complete_cleanup_episode(&conn, &id, episode.id)
        .unwrap()
        .expect("the rollback completes");
    assert_eq!(
        crate::db::get_sandbox(&conn, &id).unwrap().unwrap().state,
        crate::state::SandboxStatus::from(SandboxState::Suspended)
    );
    let view = crate::db::read::sandbox_view(&conn, &id);
    assert!(
        view.route_claim().matches(&claim).unwrap(),
        "the rollback keeps the claim open"
    );
    assert!(view.route_claim().rolled_back(&claim).unwrap());
    (SandboxManagerService::for_test(conn), id, claim)
}

/// Asks whether kubelet's retry of [`rolled_back_restore`]'s pod may start.
async fn retry_of_rolled_back_restore() -> Result<(), tonic::Status> {
    let (service, id, claim) = rolled_back_restore(None);
    service
        .refuse_retired_activation_retry(&id, Some(&claim))
        .await
}

/// Asks whether a retry of [`begun_restore`] may start.
async fn retry_of_begun_restore() -> Result<(), tonic::Status> {
    let (service, id, claim, _) = begun_restore();
    service
        .refuse_retired_activation_retry(&id, Some(&claim))
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_of_a_retired_execution_does_not_start() {
    let retired = CurrencyClusterApi::new(ExecutionCurrency::Retired);
    with_cluster_api(retired, async || {
        let error = retry_of_begun_restore()
            .await
            .expect_err("the retired execution's runtime must not start");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_restore_requires_the_current_binding_after_receive() {
    use tonic::Code::{FailedPrecondition, Unavailable};
    let api = CurrencyClusterApi::bound();
    let mut other_pod = api.response.clone();
    other_pod.pod_uid = Some("successor".into());
    let mut other_route = api.response.clone();
    other_route.route_activation_id = Some(SandboxActivationAttemptId::new().to_string());
    let mut malformed = api.response.clone();
    malformed.route_activation_id = Some(String::new());
    let cases = [
        (
            CurrencyClusterApi::new(ExecutionCurrency::Retired).response,
            FailedPrecondition,
        ),
        (
            CurrencyClusterApi::new(ExecutionCurrency::Unspecified).response,
            Unavailable,
        ),
        (
            CurrencyClusterApi::new(ExecutionCurrency::Current).response,
            Unavailable,
        ),
        (CurrencyClusterApi::unpublished().response, Unavailable),
        (other_pod, FailedPrecondition),
        (other_route, FailedPrecondition),
        (malformed, FailedPrecondition),
    ];
    api.replies
        .lock()
        .unwrap()
        .extend(cases.iter().map(|(reply, _)| reply.clone()));
    with_cluster_api(api, async || {
        for (reply, expected) in cases {
            let dir = tempfile::tempdir().unwrap();
            let conn = crate::db::test_conn();
            let (id, prepared) =
                crate::service::recovery_cross_node::tests::reconstructed_checkpoint(
                    &conn,
                    dir.path(),
                );
            let service = SandboxManagerService::for_test(conn);
            let refused = service
                .seal_preparation(&prepared, dir.path(), None)
                .await
                .unwrap_err();
            assert_eq!(refused.code(), expected, "{reply:?}: {refused}");
            assert!(prepared.matches(dir.path()), "the receive really completed");
            let row = service.lookup_sandbox(&id).unwrap();
            assert!(row.is_retryable_interrupted_restore());
            assert_eq!(row.node_execution_id, Some(prepared.node_execution));
        }
    })
    .await;
}

/// A streamed receive leaves no `rootfs.btrfs-send`, so its record alone must
/// let the restore be sealed, and recovered once published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_receive_seals_and_recovers_only_what_it_reconstructed() {
    use crate::snapshot_restore::tests::{recovers_as_published, stage_streamed_rootfs};
    with_cluster_api(CurrencyClusterApi::bound(), async || {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let conn = crate::db::test_conn();
        let (id, prepared) =
            crate::service::recovery_cross_node::tests::reconstructed_checkpoint(&conn, root);
        let service = SandboxManagerService::for_test(conn);
        let id: SandboxId = id.parse().unwrap();
        let stream = root.join("snapshot/rootfs.btrfs-send");
        let rootfs = root.join("instance/rootfs.ext4");
        let record = root.join("snapshot/.streamed-rootfs.json");
        for file in [
            &pplx_space_volmgr_client::verified_replica_provenance_path(&stream),
            &stream,
            &rootfs,
        ] {
            std::fs::remove_file(file).unwrap();
        }
        let accepted = async || {
            (
                service
                    .seal_preparation(&prepared, root, None)
                    .await
                    .is_ok(),
                recovers_as_published(root, id, &prepared.source),
            )
        };

        let scope = prepared.scope.transfer_scope_id;
        stage_streamed_rootfs(root, id, &prepared.source, scope).await;
        assert_eq!(accepted().await, (true, true));
        assert!(prepared.matches(root));

        let recorded = std::fs::read(&record).unwrap();
        // A published root outlives its transfer scope, so only sealing binds it.
        for (field, value, recovers) in [
            ("version", serde_json::json!(2), false),
            ("sandbox_id", SandboxId::new().to_string().into(), false),
            (
                "subject_id",
                format!("sandbox:{}", SandboxId::new()).into(),
                false,
            ),
            (
                "s3_uri",
                "s3://bucket/other/rootfs.btrfs-send".into(),
                false,
            ),
            ("transfer_scope_id", "another-scope".into(), true),
        ] {
            let mut other: serde_json::Value = serde_json::from_slice(&recorded).unwrap();
            other[field] = value;
            std::fs::write(&record, serde_json::to_vec(&other).unwrap()).unwrap();
            assert_eq!(accepted().await, (false, recovers), "{field}");
        }
        std::fs::remove_file(&record).unwrap();
        assert_eq!(accepted().await, (false, false), "no record");

        std::fs::write(&record, &recorded).unwrap();
        assert_eq!(accepted().await, (true, true), "the original record");
        std::fs::write(&rootfs, b"written later").unwrap();
        assert_eq!(accepted().await, (false, false), "a changed rootfs");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_restore_replaces_the_previous_suspend_pin() {
    use crate::service::start::finish_in_place_restore;
    with_cluster_api(CurrencyClusterApi::bound(), async || {
        let dir = tempfile::tempdir().unwrap();
        let (service, received, staged, _) = received_suspend(dir.path(), Checkpoint::Current);
        let id = &staged.meta.sandbox_id;
        let previous = LocalArtifactId::new();
        let execution = staged.meta.execution.as_ref().unwrap().execution();
        {
            let db = service.db_conn().unwrap();
            crate::db::upsert_sandbox_execution_metadata(&db, id, execution).unwrap();
            crate::db::publish_suspended_checkpoint(
                &db,
                id,
                previous,
                &staged.snapshot_dir.to_string_lossy(),
                crate::db::CheckpointTransfer::ForActivation(&received.scope),
            )
            .unwrap();
        }
        let before = service.lookup_sandbox(id).unwrap();
        assert_eq!(before.current_local_artifact_id, Some(previous));
        assert_eq!(before.execution_metadata.as_ref(), Some(execution));
        let scope = received.scope.transfer_scope_id;

        // A completed receive cannot publish over a different scope or
        // silently fall back to an unverified launch.
        let finish = |scope| {
            finish_in_place_restore(
                &service,
                &before,
                scope,
                Some(&received.claim),
                staged.clone(),
            )
        };
        let stale = pplx_space_snapshot_model::TransferScopeId::new();
        let refused = finish(stale).await.unwrap_err();
        let crate::snapshot_restore::RestoreError::AdmissionRejected(status) = refused else {
            panic!("unexpected staging failure: {refused}");
        };
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert_eq!(
            service
                .lookup_sandbox(id)
                .unwrap()
                .current_local_artifact_id,
            Some(previous)
        );
        assert!(!received.matches(&service.cache_root().join(id)));

        let completed = finish(scope).await.unwrap();
        let published = completed.preparation.unwrap();
        let row = published
            .check_owner(&service.db_conn().unwrap(), SandboxState::Suspended)
            .unwrap();
        assert_eq!(row.current_local_artifact_id, Some(received.artifact));
        assert_eq!(
            completed.local_artifact_id,
            Some(received.artifact.to_string())
        );

        // Drop the caller's proof. Only the writer barrier is served on retry;
        // there is no second pull, receive input or node-manager.
        drop(published);
        std::fs::remove_file(staged.snapshot_dir.join("rootfs.btrfs-send")).unwrap();
        let retry = with_completed_restore_scope(
            &service,
            scope,
            service.prepared_restore(
                &row,
                &received.claim,
                &received.source,
                crate::service::recovery_cross_node::CrossNodeRestoreTarget::SuspendedCheckpoint,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(retry.scope, received.scope);
        let lease = service
            .local_artifacts
            .check_out_for_restore(row.current_local_artifact_id.unwrap())
            .unwrap();
        assert_eq!(lease.id(), received.artifact);
        assert_eq!(lease.local_path(), staged.snapshot_dir.to_string_lossy());
        retry.consume(&service.db_conn().unwrap()).unwrap();
        assert!(retry.consume(&service.db_conn().unwrap()).is_err());
    })
    .await;
}

/// The receive overwrites A with B. Refusal at admission leaves A pinned;
/// refusal after verification leaves B pinned. Neither pin authorizes a
/// local restore while the transfer is open, even after restarting without reuse.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_restore_withholds_an_unpublished_in_place_replacement() {
    let api = CurrencyClusterApi::bound();
    api.replies.lock().unwrap().extend([
        api.response.clone(),                       // before receive
        CurrencyClusterApi::unpublished().response, // binding lost during receive
        api.response.clone(),                       // admit, but verification fails
        api.response.clone(),                       // admit the verified replacement
        CurrencyClusterApi::unpublished().response, // binding lost after repinning
        CurrencyClusterApi::unpublished().response, // still missing on retry
    ]);
    with_cluster_api(api, async || Box::pin(check_in_place_replacement()).await).await;
}

async fn check_in_place_replacement() {
    use crate::service::{
        create::tests::{restore_node_manager, suspended_local_snapshot},
        recovery_cross_node::tests::{disk_artifact_meta, restore_route, write_received},
        restore_preparation, start,
    };
    use pplx_space_node_mgr_client::proto as node;
    use pplx_space_sbx_mgr_client::proto::{StartRequest, WakeTargetState};
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let original = suspended_local_snapshot(&conn, &dir.path().join("cache"));
    let id = &original.id;
    let root = dir.path().join("cache").join(id);
    let route = restore_route(id.parse().unwrap());
    let claim =
        crate::db::route_activation_claims::OpenRouteActivationClaim::for_cluster_fenced_identity(
            &route,
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
        )
        .unwrap();
    let before = crate::db::get_sandbox(&conn, id).unwrap().unwrap();
    let a = before.current_local_artifact_id.unwrap();
    let b = LocalArtifactId::new();
    let mut meta = disk_artifact_meta().0;
    meta.sandbox_id = id.clone();
    meta.execution = Some(
        pplx_space_execution_spec::SnapshotExecutionMetadata::new(original.producer.clone())
            .unwrap(),
    );
    meta.source.template_id = before.template.clone();
    meta.source.content_hash = before.template_hash.clone();
    meta.rootfs_diff_format = Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1.into());
    meta.artifact_kind = Some(ArtifactKind::Full);
    meta.artifact_origin = Some(ArtifactOrigin::Suspend);
    meta.artifact_snapshot_name = None;
    meta.local_artifact_id = Some(a);
    let source = || {
        format!(
            "s3://snapshots/suspend/{id}/{}?region=us-east-1",
            pplx_space_snapshot_model::SnapshotId::new()
        )
        .parse()
        .unwrap()
    };
    write_received(&root, &source(), &meta);
    let loaded = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = loaded.clone();
    let inspect = db_path.clone();
    let node = restore_node_manager(&original, &Default::default())
        .unary("LaunchSandbox", |_: node::LaunchSandboxRequest| {
            Ok(node::LaunchSandboxResponse {
                pid: 4242,
                ..Default::default()
            })
        })
        .unary("Launch", |_: node::LaunchRequest| {
            Ok(node::LaunchResponse {
                pid: 4243,
                ..Default::default()
            })
        })
        .unary("RestoreVmState", move |req: node::RestoreVmStateRequest| {
            let directory = std::path::PathBuf::from(req.storage.unwrap().directory.unwrap());
            let metadata: crate::snapshot_upload::SnapshotMeta =
                serde_json::from_slice(&std::fs::read(directory.join("snapshot.json")).unwrap())
                    .unwrap();
            let db = crate::db::Connection::open_at(&inspect).unwrap();
            observed.lock().unwrap().push((
                std::fs::read_to_string(directory.join("memory")).unwrap(),
                metadata.local_artifact_id,
                crate::db::get_sandbox(&db, &req.sandbox_id)
                    .unwrap()
                    .unwrap()
                    .current_local_artifact_id,
                crate::db::restore_transfer_scope(&db, &req.sandbox_id).unwrap(),
            ));
            Ok(node::RestoreVmStateResponse {})
        })
        .unary("ResumeSandbox", |_: node::ResumeSandboxRequest| {
            Ok(node::ResumeSandboxResponse::default())
        })
        .unary(
            "CaptureSandboxEndpointProof",
            |req: node::CaptureSandboxEndpointProofRequest| {
                Ok(node::SandboxEndpointProof {
                    spaced_host: Some(node::ProcessEndpointIdentity {
                        pid: 4243,
                        ..Default::default()
                    }),
                    runtime_process: Some(node::ProcessEndpointIdentity {
                        pid: 4242,
                        ..Default::default()
                    }),
                    vsock: Some(node::VsockEndpointIdentity {
                        path: pplx_space_node_runtime_core::control::guest_socket_path(
                            pplx_space_execution_spec::RuntimeKind::Firecracker,
                            &req.sandbox_id,
                        )
                        .unwrap()
                        .display()
                        .to_string(),
                        owner_uid: 10000,
                        guest_cid: 3,
                        ..Default::default()
                    }),
                    sandbox_id: req.sandbox_id,
                })
            },
        )
        .serve();
    let manager = |conn, enabled| {
        let mut options = crate::service::SandboxManagerServiceOptions::for_test_in(dir.path());
        options.node_manager = node.connector();
        let mut service = SandboxManagerService::new_with_options(conn, options);
        service.reuse_restore_preparation = enabled;
        service
    };
    let service = manager(conn, true);
    restore_preparation::require_current(id, &claim)
        .await
        .unwrap();
    let scope = service
        .create_restore_transfer_scope(id, route.execution_generation, route.activation_attempt_id)
        .unwrap();
    let uri = source();
    meta.local_artifact_id = Some(b);
    write_received(&root, &uri, &meta);
    let received = crate::snapshot_restore::RestorePrepared {
        storage_uri: uri.as_wire().into(),
        snapshot_dir: root.join("snapshot"),
        local_artifact_id: Some(b),
        artifact_kind: meta.artifact_kind,
        meta,
    };
    let refuse_local = async |service: &SandboxManagerService, pin| {
        let request = StartRequest {
            sandbox_id: id.clone(),
            checkpoint: Some("suspend".into()),
            blocking: true,
            target_state: WakeTargetState::Paused as i32,
            ..Default::default()
        };
        let result = Box::pin(service.start_sandbox_with_upgrade_authority(
            request,
            false,
            crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
            start::StartAdmission::default(),
        )).await;
        assert!(
            !node.calls().iter().any(|call| call == "LaunchSandbox"),
            "fenced checkpoint reached launch: loaded (memory, metadata, pin, scope) = {:?}",
            loaded.lock().unwrap()
        );
        assert!(loaded.lock().unwrap().is_empty());
        assert_eq!(result.unwrap_err().code(), tonic::Code::Unavailable);
        let db = service.db_conn().unwrap();
        assert_eq!(
            crate::db::get_sandbox(&db, id)
                .unwrap()
                .unwrap()
                .current_local_artifact_id,
            Some(pin)
        );
        assert_eq!(
            crate::db::restore_transfer_scope(&db, id)
                .unwrap()
                .unwrap()
                .transfer_scope_id,
            scope
        );
    };
    let finish = async |service: &SandboxManagerService| {
        start::finish_in_place_restore(service, &before, scope, Some(&claim), received.clone())
            .await
    };
    assert!(
        matches!(finish(&service).await, Err(crate::snapshot_restore::RestoreError::AdmissionRejected(e)) if e.code()==tonic::Code::Unavailable)
    );
    refuse_local(&service, a).await;
    drop(service);
    let mut service = manager(crate::db::Connection::open_at(&db_path).unwrap(), false);
    refuse_local(&service, a).await;
    service.reuse_restore_preparation = true;
    std::fs::remove_file(pplx_space_volmgr_client::verified_replica_provenance_path(
        received.snapshot_dir.join("rootfs.btrfs-send"),
    ))
    .unwrap();
    assert!(
        matches!(finish(&service).await, Err(crate::snapshot_restore::RestoreError::AdmissionRejected(e)) if e.code()==tonic::Code::FailedPrecondition)
    );
    refuse_local(&service, a).await;
    write_received(&root, &uri, &received.meta);
    assert!(
        matches!(finish(&service).await, Err(crate::snapshot_restore::RestoreError::AdmissionRejected(e)) if e.code()==tonic::Code::Unavailable)
    );
    drop(service);
    let mut service = manager(crate::db::Connection::open_at(&db_path).unwrap(), false);
    refuse_local(&service, b).await;

    // Retry from B's durable row and receipt, not the pre-receive row for A.
    service.reuse_restore_preparation = true;
    let retry = || {
        Box::pin(service.start_sandbox(
            StartRequest {
                sandbox_id: id.clone(),
                checkpoint: Some("suspend".into()),
                suspend_restore_storage_uri: Some(received.storage_uri.clone()),
                suspend_restore_source_node: Some("another-node".into()),
                route_identity:
                    crate::service::activation_support::space_api_route_identity_to_wire(&route),
                ..Default::default()
            },
            false,
        ))
    };
    let response = with_completed_restore_scope(&service, scope, async {
        assert_eq!(retry().await.unwrap_err().code(), tonic::Code::Unavailable);
        refuse_local(&service, b).await;
        retry().await
    })
    .await
    .unwrap();
    assert_eq!(response.into_inner().pid, 4242);
    assert_eq!(
        *loaded.lock().unwrap(),
        vec![(b.to_string(), Some(b), Some(b), None)]
    );
    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

async fn with_completed_restore_scope<T>(
    service: &SandboxManagerService,
    scope: pplx_space_snapshot_model::TransferScopeId,
    operation: impl std::future::Future<Output = T>,
) -> T {
    with_completed_restore_scopes(service, move || scope, operation).await
}

/// Confirm each cancellation, which must name the scope `expected` returns when
/// it arrives.
async fn with_completed_restore_scopes<T>(
    service: &SandboxManagerService,
    expected: impl Fn() -> pplx_space_snapshot_model::TransferScopeId + Clone + Send + Sync + 'static,
    operation: impl std::future::Future<Output = T>,
) -> T {
    use pplx_space_volmgr_client::proto as vol;
    let listener = tokio::net::UnixListener::bind(&service.volume_manager_socket_path).unwrap();
    let rpc = tower::service_fn(move |request: http::Request<tonic::body::Body>| {
        let expected = expected.clone();
        async move {
            assert!(request.uri().path().ends_with("/CancelTransfer"));
            let response = answer(request, move |req: vol::CancelTransferRequest| {
                let expected =
                    vol::cancel_transfer_request::Selector::TransferScopeId(expected().to_string());
                assert_eq!(req.selector, Some(expected));
                Ok(vol::CancelTransferResponse::default())
            })
            .await;
            Ok::<_, std::convert::Infallible>(response)
        }
    });
    let server = tonic::transport::Server::builder().serve_with_incoming(
        rpc,
        tokio_stream::wrappers::UnixListenerStream::new(listener),
    );
    tokio::select! {
        result = server => panic!("writer barrier stopped: {result:?}"),
        output = operation => output,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_restore_retries_only_the_proven_exchange_remnant() {
    use crate::service::recovery_cross_node::{
        CrossNodeRestoreRequest, CrossNodeRestoreStagingAdmission, CrossNodeRestoreTarget,
        tests::write_received,
    };
    use pplx_space_node_mgr_client::{execution_fence::InstanceTarget, proto as node};
    with_cluster_api(CurrencyClusterApi::bound(), async || {
        let dir = tempfile::tempdir().unwrap();
        let (mut service, received, staged, request) =
            received_suspend(dir.path(), Checkpoint::Current);
        let id = &request.sandbox_id;
        let sandbox = id.parse().unwrap();
        let scope = received.scope.transfer_scope_id;
        let root = service.cache_root().join(id);
        let displaced = service.restore_staging_root(sandbox, scope);
        service
            .seal_preparation(&received, &root, None)
            .await
            .unwrap();
        std::fs::remove_file(staged.snapshot_dir.join("rootfs.btrfs-send")).unwrap();
        std::fs::create_dir_all(&displaced).unwrap();
        let old = format!(
            "s3://snapshots/suspend/{id}/{}?region=us-east-1",
            pplx_space_snapshot_model::SnapshotId::new()
        )
        .parse()
        .unwrap();
        crate::snapshot_restore::write_canonical_restore_exchange_receipt(
            &root,
            sandbox,
            scope,
            received.claim.execution_generation(),
            received.claim.activation_attempt_id(),
            &old,
            &received.source,
        )
        .unwrap();
        let fail = std::sync::atomic::AtomicBool::new(true);
        let node = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary(
                "BtrfsDeleteSandboxInstance",
                move |req: node::BtrfsDeleteSandboxInstanceRequest| {
                    assert_eq!(req.target, Some(InstanceTarget::RestoreScope(scope).into()));
                    if fail.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        return Err(tonic::Status::unavailable("interrupted old-root removal"));
                    }
                    Ok(node::BtrfsDeleteSandboxInstanceResponse {})
                },
            )
            .serve();
        service.node_manager = node.connector();
        let retry = || {
            Box::pin(service.run_cross_node_restore(CrossNodeRestoreRequest {
                preparation_claim: Some(received.claim.clone()),
                sandbox_id: id,
                storage_uri: Some(received.source.as_wire()),
                execution_generation: received.scope.execution_generation,
                activation_attempt_id: received.scope.activation_attempt_id,
                first_materialization: None,
                recovery: None,
                restore_artifact_as_new: None,
                target: CrossNodeRestoreTarget::SuspendedCheckpoint,
                staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
            }))
        };
        with_completed_restore_scope(&service, scope, async {
            // Unknown contents do not authorize removal.
            assert!(matches!(retry().await, Err(crate::snapshot_restore::RestoreError::AdmissionRejected(error)) if error.code() == tonic::Code::FailedPrecondition));
            assert!(node.calls().is_empty());
            assert!(displaced.exists());
            write_received(&displaced, &old, &staged.meta);
            assert!(matches!(retry().await, Err(crate::snapshot_restore::RestoreError::AdmissionRejected(error)) if error.code() == tonic::Code::Unavailable));
            assert!(displaced.exists());
            received
                .check_owner(&service.db_conn().unwrap(), SandboxState::Restoring)
                .unwrap();
            let result = retry().await.unwrap().unwrap();
            let handoff = result
                .preparation
                .expect("exchange must not bypass consumption");
            assert!(!displaced.exists());
            assert_eq!(node.calls(), ["BtrfsDeleteSandboxInstance"; 2]);
            assert!(handoff.matches(&root));
            assert_eq!(handoff.scope, received.scope);
            let db = service.db_conn().unwrap();
            handoff.consume(&db).unwrap();
            assert_eq!(handoff.consume(&db).unwrap_err().code(), tonic::Code::Aborted);
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_restore_upgrade_stage_retires_the_scope_before_cold_boot() {
    with_cluster_api(CurrencyClusterApi::bound(), async || {
        let dir = tempfile::tempdir().unwrap();
        let (service, received, _, request) = received_suspend(dir.path(), Checkpoint::Current);
        let id = request.sandbox_id.clone();
        // Resume after the root rename, before publication of the suspended row.
        service
            .seal_preparation(&received, &service.cache_root().join(&id), None)
            .await
            .unwrap();
        // Interrupt retirement. A retry leaves a suspended row alone, so it
        // must not be possible to commit that row with the stage still open.
        service.db_conn().unwrap().execute_batch(
            "CREATE TEMP TRIGGER interrupt_stage BEFORE DELETE ON sandbox_restore_transfer_scopes
             BEGIN SELECT RAISE(ABORT, 'interrupted retirement'); END;",
        ).unwrap();
        let interrupted =
            with_completed_restore_scope(&service, received.scope.transfer_scope_id, async {
                service
                    .stage_missing_checkpoint(request.clone())
                    .await
                    .unwrap_err();
                let interrupted = service.lookup_sandbox(&id).unwrap();
                {
                    let db = service.db_conn().unwrap();
                    db.execute_batch("DROP TRIGGER interrupt_stage").unwrap();
                    assert_eq!(
                        crate::db::restore_transfer_scope(&db, &id)
                            .unwrap()
                            .as_ref(),
                        Some(&received.scope)
                    );
                }
                service.stage_missing_checkpoint(request).await.unwrap();
                interrupted
            })
            .await;
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.state.is_unowned(SandboxState::Suspended));
        assert_eq!(row.current_local_artifact_id, Some(received.artifact));
        let db = service.db_conn().unwrap();
        assert!(crate::db::startup_resident_witness_current(&db, &row).unwrap());
        assert!(interrupted.is_retryable_interrupted_restore());
        assert!(
            crate::db::restore_transfer_scope(&db, &id)
                .unwrap()
                .is_none()
        );
        assert!(received.consume(&db).is_err());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_restore_keeps_legacy_checkpoints_on_the_ordinary_path() {
    use crate::service::{restore_preparation, start, tail_support};
    with_cluster_api(CurrencyClusterApi::bound(), async || {
        for shape in [Checkpoint::VersionOne, Checkpoint::WithoutArtifactId] {
            let dir = tempfile::tempdir().unwrap();
            let (service, received, staged, request) = received_suspend(dir.path(), shape);
            let id = &staged.meta.sandbox_id;
            let claim = &received.claim;
            restore_preparation::require_current(id, claim)
                .await
                .unwrap();
            let execution =
                tail_support::checkpoint_execution_metadata(&staged.snapshot_dir.to_string_lossy())
                    .unwrap();
            assert_eq!(
                execution.into_execution(),
                pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
                    tail_support::host_architecture().unwrap(),
                    vec![]
                )
            );
            assert!(
                restore_preparation::admit_checkpoint(
                    Some(restore_preparation::CheckpointClaim::Bound(claim)),
                    &staged.meta
                )
                .await
                .unwrap()
                .is_none()
            );
            // Recover the complete canonical root without a receipt or
            // another pull. No transfer or node service is listening.
            service.stage_missing_checkpoint(request).await.unwrap();
            let row = service.lookup_sandbox(id).unwrap();
            assert!(row.state.is_unowned(SandboxState::Suspended));
            assert_eq!(row.current_local_artifact_id, staged.meta.local_artifact_id);
            assert!(
                crate::db::restore_transfer_scope(&service.db_conn().unwrap(), id)
                    .unwrap()
                    .is_none()
            );

            let scope = service
                .create_restore_transfer_scope(
                    id,
                    Some(claim.execution_generation()),
                    Some(claim.activation_attempt_id()),
                )
                .unwrap();
            let ordinary =
                start::finish_in_place_restore(&service, &row, scope, Some(claim), staged.clone())
                    .await
                    .unwrap();
            assert!(ordinary.preparation.is_none());
            assert_eq!(
                ordinary.local_artifact_id,
                staged.meta.local_artifact_id.map(|id| id.to_string())
            );
            assert!(
                crate::db::restore_transfer_scope(&service.db_conn().unwrap(), id)
                    .unwrap()
                    .is_none()
            );
            assert!(
                !service
                    .cache_root()
                    .join(id)
                    .join(restore_preparation::RECEIPT)
                    .exists()
            );
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpublished_route_does_not_require_a_prepared_checkpoint() {
    use crate::service::restore_preparation::{CheckpointClaim, admit_checkpoint};
    let api = CurrencyClusterApi::bound();
    let mut wrong_pod = CurrencyClusterApi::unpublished().response;
    wrong_pod.pod_uid = Some("other-pod".into());
    api.replies.lock().unwrap().extend([
        wrong_pod,
        CurrencyClusterApi::new(ExecutionCurrency::Current).response,
        CurrencyClusterApi::unpublished().response,
    ]);
    with_cluster_api(api, async || {
        let dir = tempfile::tempdir().unwrap();
        let (_, received, staged, _) = received_suspend(dir.path(), Checkpoint::Current);
        let admit = || {
            admit_checkpoint(
                Some(CheckpointClaim::Initial(&received.claim)),
                &staged.meta,
            )
        };
        for expected in [tonic::Code::FailedPrecondition, tonic::Code::Unavailable] {
            let Err(crate::snapshot_restore::RestoreError::AdmissionRejected(error)) =
                admit().await
            else {
                panic!("invalid binding must refuse a first restore");
            };
            assert_eq!(error.code(), expected);
        }
        assert!(admit().await.unwrap().is_none());
        assert_eq!(
            admit().await.unwrap(),
            Some((&received.claim, received.artifact))
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpublished_route_can_finish_an_interrupted_ordinary_restore() {
    use crate::service::{recovery_cross_node::tests::write_received, restore_preparation, start};
    let api = CurrencyClusterApi::bound();
    api.replies.lock().unwrap().extend([
        CurrencyClusterApi::unpublished().response,
        CurrencyClusterApi::unpublished().response,
    ]);
    with_cluster_api(api, async || {
        let dir = tempfile::tempdir().unwrap();
        let (service, received, staged, request) =
            received_suspend(dir.path(), Checkpoint::Current);
        let id = &staged.meta.sandbox_id;
        let root = service.cache_root().join(id);
        // The root rename landed, but the writer died before publishing
        // the ordinary checkpoint. A checkpoint without a producer pin
        // cannot be a reusable preparation.
        let mut unpinned = staged.meta.clone();
        unpinned.local_artifact_id = None;
        write_received(&root, &received.source, &unpinned);
        service.stage_missing_checkpoint(request).await.unwrap();
        let row = service.lookup_sandbox(id).unwrap();
        assert!(row.state.is_unowned(SandboxState::Suspended));
        assert_eq!(row.current_local_artifact_id, None);
        service.require_published_checkpoint(id).unwrap();
        // The in-place stage keeps its ordinary admission. A new lookup
        // would return a bound route, but cannot promote this receive.
        let scope = service
            .create_restore_transfer_scope(
                id,
                received.scope.execution_generation,
                received.scope.activation_attempt_id,
            )
            .unwrap();
        let claim = service
            .retry_preparation_claim(&row, &received.claim)
            .await
            .unwrap();
        write_received(&root, &received.source, &staged.meta);
        let ordinary = start::finish_in_place_restore(&service, &row, scope, claim, staged.clone())
            .await
            .unwrap();
        assert!(ordinary.preparation.is_none());
        service.require_published_checkpoint(id).unwrap();
        assert_eq!(
            service
                .lookup_sandbox(id)
                .unwrap()
                .current_local_artifact_id,
            Some(received.artifact)
        );
        assert!(!root.join(restore_preparation::RECEIPT).exists());
    })
    .await;
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpublished_route_restages_a_pinned_root_without_a_receipt() {
    use crate::service::recovery_cross_node::{
        CrossNodeRestoreRequest, CrossNodeRestoreStagingAdmission, CrossNodeRestoreTarget,
        tests::write_received,
    };
    use crate::snapshot_restore::tests::{SCOPED_RECEIVE, ScopedReceive};
    use pplx_space_node_mgr_client::{execution_fence::InstanceTarget, proto as node};
    with_cluster_api(CurrencyClusterApi::unpublished(), async || {
        let dir = tempfile::tempdir().unwrap();
        let (mut service, received, staged, request) =
            received_suspend(dir.path(), Checkpoint::Current);
        let id = &request.sandbox_id;
        let root = service.cache_root().join(id);
        let scope = received.scope.transfer_scope_id;
        let displaced = service.restore_staging_root(id.parse().unwrap(), scope);
        let download = dir.path().join("replacement");
        write_received(&download, &received.source, &staged.meta);
        std::fs::write(root.join("old-root"), b"old").unwrap();
        let (db, cache_root, sandbox) = (
            service.db.clone(),
            service.cache_root().to_owned(),
            id.clone(),
        );
        let replacement = std::sync::Arc::new(std::sync::Mutex::new(None));
        let deleted_remnant = replacement.clone();
        let first = std::sync::atomic::AtomicBool::new(true);
        let node = crate::node_manager_transport::fake::FakeNodeManager::default()
            .unary(
                "BtrfsDeleteSandboxInstance",
                move |req: node::BtrfsDeleteSandboxInstanceRequest| {
                    let recorded = crate::db::restore_transfer_scope(&db.lock().unwrap(), &sandbox)
                        .unwrap()
                        .unwrap()
                        .transfer_scope_id;
                    assert_eq!(
                        req.target,
                        Some(InstanceTarget::RestoreScope(recorded).into())
                    );
                    // Cancel the interrupted transfer first. The restage uses a
                    // new scope, which the exchange fills with the old
                    // canonical root.
                    let first = first.swap(false, std::sync::atomic::Ordering::SeqCst);
                    assert_eq!(recorded == scope, first);
                    let remnant = pplx_space_host_layout::paths::sandbox_restore_staging_dir_in(
                        &cache_root,
                        &sandbox,
                        &recorded.to_string(),
                    )
                    .join("old-root");
                    assert_eq!(remnant.is_file(), !first);
                    if !first {
                        *deleted_remnant.lock().unwrap() = Some(remnant);
                    }
                    Ok(node::BtrfsDeleteSandboxInstanceResponse {})
                },
            )
            .serve();
        service.node_manager = node.connector();
        let restore = service.run_cross_node_restore(CrossNodeRestoreRequest {
            preparation_claim: Some(received.claim.clone()),
            sandbox_id: id,
            storage_uri: Some(received.source.as_wire()),
            execution_generation: received.scope.execution_generation,
            activation_attempt_id: received.scope.activation_attempt_id,
            first_materialization: None,
            recovery: None,
            restore_artifact_as_new: None,
            target: CrossNodeRestoreTarget::SuspendedCheckpoint,
            staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
        });
        let transfer = ScopedReceive {
            canonical: root.clone(),
            download,
            scopes: Default::default(),
        };
        let (db, sandbox) = (service.db.clone(), id.clone());
        let recorded = move || {
            crate::db::restore_transfer_scope(&db.lock().unwrap(), &sandbox)
                .unwrap()
                .unwrap()
                .transfer_scope_id
        };
        let result = with_completed_restore_scopes(
            &service,
            recorded,
            SCOPED_RECEIVE.scope(transfer, Box::pin(restore)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.preparation.is_none());
        assert_eq!(node.calls(), ["BtrfsDeleteSandboxInstance"; 2]);
        assert!(!displaced.exists() && !root.join("old-root").exists());
        let remnant = replacement.lock().unwrap().take().unwrap();
        assert!(!remnant.parent().unwrap().exists());
        assert!(
            !root
                .join(crate::service::restore_preparation::RECEIPT)
                .exists()
        );
        let row = service.lookup_sandbox(id).unwrap();
        assert!(row.state.is_unowned(SandboxState::Suspended));
        assert_eq!(row.current_local_artifact_id, Some(received.artifact));
        service.require_published_checkpoint(id).unwrap();
    })
    .await;
}

/// With no rollback behind it, only an answer that the execution was retired
/// holds a retry back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_of_a_current_execution_starts() {
    let current = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(current, async || {
        retry_of_begun_restore()
            .await
            .expect("a current execution's retry starts");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_the_cluster_cannot_place_starts() {
    let unknown = CurrencyClusterApi::new(ExecutionCurrency::Unspecified);
    with_cluster_api(unknown, async || {
        retry_of_begun_restore()
            .await
            .expect("no answer starts the retry as before");
    })
    .await;
}

/// A control plane that predates the question answers `Unimplemented`, and
/// the retry starts as it did before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_against_a_control_plane_without_the_question_starts() {
    with_cluster_api(RETIRING, async || {
        retry_of_begun_restore()
            .await
            .expect("an unanswered question starts the retry as before");
    })
    .await;
}

/// An activation with no open claim of its own is a first one, which the
/// control plane isn't asked about.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_activation_is_not_asked() {
    let retired = CurrencyClusterApi::new(ExecutionCurrency::Retired);
    with_cluster_api(retired, async || {
        let (service, _, claim, _) = begun_restore();
        let other = SandboxId::new().to_string();
        crate::db::fixture::insert_test_sandbox(
            &service.db.lock().unwrap(),
            &other,
            SandboxState::Suspended,
        );
        service
            .refuse_retired_activation_retry(&other, Some(&claim))
            .await
            .expect("a first activation starts unasked");
    })
    .await;
}

/// A retried in-place restore of a retired execution is refused before it
/// stages its snapshot, so the retries kubelet repeats until the pod is
/// deleted never begin a restore.
///
/// The test holds the sandbox's staging lock, so a request that reached
/// staging would wait out the admission cap and fail `Unavailable` there,
/// before any snapshot lookup or volume-manager call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_checkpoint_restore_of_a_retired_execution_is_refused_before_staging() {
    let retired = CurrencyClusterApi::new(ExecutionCurrency::Retired);
    with_cluster_api(retired, async || {
        // The restore's first attempt failed, and its runtime cleanup rolled
        // the row back to `suspended` with the claim kept open for the retry.
        let (service, id, _, route) = begun_restore();
        {
            let db = service.db.lock().unwrap();
            let episode = crate::db::cleanup_episode(&db, &id).unwrap().unwrap();
            crate::db::request_cleanup_episode(
                &db,
                &id,
                episode.id,
                pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestorePrepareFailed,
                "restore prepare failed",
            )
            .unwrap();
            assert!(
                crate::db::complete_cleanup_episode(&db, &id, episode.id)
                    .unwrap()
                    .is_some()
            );
        }
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            crate::state::SandboxStatus::from(SandboxState::Suspended)
        );
        let _staging = Arc::clone(&service.auto_lifecycle.staging_lock(&id))
            .lock_owned()
            .await;
        let error =
            service
                .start_sandbox(
                    pplx_space_sbx_mgr_client::proto::StartRequest {
                        sandbox_id: id,
                        checkpoint: Some("suspend".to_string()),
                        route_identity:
                            crate::service::activation_support::space_api_route_identity_to_wire(
                                &route,
                            ),
                        ..Default::default()
                    },
                    false,
                )
                .await
                .expect_err("the retired execution's runtime must not start");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(error.message().contains("was retired"), "{error}");
    })
    .await;
}

/// The relaunch a rollback must not allow: the node rolled the restore back,
/// and kubelet's retry of the same pod reaches a control plane that can't say
/// the execution is current. Started, its runtime would run in a pod nothing
/// routes to, for an execution the control plane retires when it applies the
/// receipt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_this_node_rolled_back_needs_the_control_plane_to_say_it_is_current() {
    let unknown = CurrencyClusterApi::new(ExecutionCurrency::Unspecified);
    with_cluster_api(unknown, async || {
        let error = retry_of_rolled_back_restore()
            .await
            .expect_err("a rolled-back activation's runtime must not start unconfirmed");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    })
    .await;
}

/// A control plane that predates the question can't confirm it either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_this_node_rolled_back_does_not_start_unanswered() {
    with_cluster_api(RETIRING, async || {
        let error = retry_of_rolled_back_restore()
            .await
            .expect_err("an unanswered question must not start a rolled-back activation");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_this_node_rolled_back_does_not_start_once_retired() {
    let retired = CurrencyClusterApi::new(ExecutionCurrency::Retired);
    with_cluster_api(retired, async || {
        let error = retry_of_rolled_back_restore()
            .await
            .expect_err("the retired execution's runtime must not start");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    })
    .await;
}

/// Before the control plane applies the rollback receipt, the execution is
/// still current, and the retry is the continuation the open claim keeps
/// possible.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_this_node_rolled_back_starts_while_still_current() {
    let current = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(current, async || {
        retry_of_rolled_back_restore()
            .await
            .expect("a current execution's retry starts");
    })
    .await;
}

/// An API-driven wake names its operation's attempt apart from the route
/// attempt the claim holds, and the rollback receipt records the operation's.
/// The retry of that claim still follows the rollback.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_activation_rolled_back_under_an_operation_attempt_does_not_start_unconfirmed() {
    let unknown = CurrencyClusterApi::new(ExecutionCurrency::Unspecified);
    with_cluster_api(unknown, async || {
        let operation = SandboxActivationAttemptId::new();
        let (service, id, claim) = rolled_back_restore(Some(operation));
        {
            // The receipt records the operation's attempt, not the route
            // attempt the claim holds.
            let metadata = crate::db::sandbox_state_publication_metadata(
                &service.db.lock().unwrap(),
                std::slice::from_ref(&id),
            )
            .unwrap()
            .remove(&id)
            .unwrap()
            .unwrap()
            .decode(SandboxState::Suspended)
            .unwrap();
            assert!(
                matches!(&metadata, crate::db::SandboxStatePublicationMetadata::TransitionReceipt(receipt)
                    if receipt.activation_attempt_id() == Some(operation)),
                "{metadata:?}"
            );
        }
        let error = service
            .refuse_retired_activation_retry(&id, Some(&claim))
            .await
            .expect_err("a rolled-back activation's runtime must not start unconfirmed");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    })
    .await;
}

/// A suspended sandbox whose checkpoint `start_from_checkpoint` launches
/// through the node's `Allocate`, which [`CheckpointLaunch::allocations`]
/// counts. `prepare` runs on the row before the service opens it, and
/// [`CheckpointLaunch::row`] is the row as it was before `prepare`. While
/// `memory_policy_refused` is set, the node refuses the memory policy read a
/// cold start makes between its claim and `Allocate`.
struct CheckpointLaunch {
    memory_policy_refused: Arc<std::sync::atomic::AtomicBool>,
    service: SandboxManagerService,
    id: String,
    row: crate::db::SandboxRow,
    allocations: Arc<std::sync::atomic::AtomicUsize>,
    _node: crate::node_manager_transport::fake::ServedNodeManager,
    _directory: tempfile::TempDir,
}

/// The node's answer to the cleanup of an execution no `Allocate` reached: it
/// still holds the previous one.
fn cleanup_of_an_unallocated_execution(
    request: pplx_space_node_mgr_client::proto::CleanupSandboxRequest,
) -> Result<pplx_space_node_mgr_client::proto::CleanupSandboxResponse, tonic::Status> {
    Ok(pplx_space_node_mgr_client::proto::CleanupSandboxResponse {
        retained_execution_id: request.execution_fence.and_then(|fence| fence.previous_id),
        ..Default::default()
    })
}

/// A template-manager that answers every lookup with a template in
/// `directory`, built for `execution` when it's given.
fn template_in(
    directory: &std::path::Path,
    execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
) -> Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    use pplx_space_template_mgr_client::proto::GetTemplateResponse;
    let mut metadata = serde_json::json!({
        "arch": std::env::consts::ARCH,
        "spaced_version": pplx_space_spaced_protocol::spaced_version(),
        "spaced_compatibility_family":
            pplx_space_spaced_guest_protocol::spaced_compatibility_family(),
    });
    if let Some(execution) = execution {
        metadata["schema_version"] =
            pplx_space_template_manifest::BOUND_TEMPLATE_METADATA_SCHEMA_VERSION.into();
        metadata["execution"] = serde_json::to_value(execution).unwrap();
    }
    std::fs::write(directory.join("metadata.json"), metadata.to_string()).unwrap();
    let template_dir = directory.to_str().unwrap().to_owned();
    Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            Ok(tonic::Response::new(GetTemplateResponse {
                template_dir: template_dir.clone(),
                arch: std::env::consts::ARCH.into(),
                network_policy_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                auto_lifecycle_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                ..Default::default()
            }))
        },
    ))
}

fn checkpoint_launch<T>(
    prepare: impl FnOnce(&crate::db::Connection, &str) -> T,
) -> (CheckpointLaunch, T) {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use pplx_space_accounts::SandboxOwner;
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_content_digest::ContentHash;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{RuntimeKind, SnapshotExecutionMetadata};
    use pplx_space_node_mgr_client::proto::{
        AllocateRequest, AllocateResponse, ExecutionEnvironmentSelection, NetworkPoolStatusRequest,
        NetworkPoolStatusResponse, ResolveExecutionEnvironmentRequest,
        ResolveExecutionEnvironmentResponse,
    };
    use pplx_space_sandbox_model::SandboxRuntimeLabel;
    let compiled =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap();
    let definition = compiled[0].definition().clone();
    let producer = definition.execution_requirements().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let db_path = directory.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let template_hash: ContentHash = format!("sha256:{}", "ab".repeat(32)).parse().unwrap();
    crate::db::insert_sandbox(
        &conn,
        crate::db::InsertSandboxParams {
            id: &id,
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
            state: SandboxState::Suspended.into(),
            template: "active-template",
            template_hash: Some(&template_hash.to_string()),
            user: &SandboxOwner::parse("user").unwrap(),
            runtime: RuntimeKind::Firecracker.alias(),
            guest_image: Default::default(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            // A pool member skips the effective network policy lookup.
            pool_template: Some("pool-template"),
            volume_encryption: false,
            process_env: &Default::default(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    crate::db::upsert_sandbox_execution_metadata(&conn, &id, &producer).unwrap();
    crate::service::tests::service_tests::register_full_suspend_artifact(&conn, &id);
    let instance = cache.join(&id).join("instance");
    let snapshot = cache.join(&id).join("snapshot");
    std::fs::create_dir_all(&instance).unwrap();
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), []).unwrap();
    std::fs::write(
        instance.parent().unwrap().join("metadata.json"),
        serde_json::to_vec(&SandboxArtifactMetadata::new(
            sandbox_id,
            producer.clone(),
            "active-template".parse().unwrap(),
            Some(template_hash),
        ))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        snapshot.join("runtime.json"),
        serde_json::to_vec(&SnapshotExecutionMetadata::new(producer.clone()).unwrap()).unwrap(),
    )
    .unwrap();

    let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    let prepared = prepare(&conn, &id);

    let allocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_allocations = allocations.clone();
    let memory_policy_refused = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let selected = producer.clone();
    let node = FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", {
            let refused = Arc::clone(&memory_policy_refused);
            move |_: NetworkPoolStatusRequest| {
                if refused.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(tonic::Status::unavailable("the node refuses the read"));
                }
                Ok(NetworkPoolStatusResponse {
                    sandbox_cgroup_memory_mib: 4096,
                    sandbox_guest_memory_max_mib: 3968,
                    sandbox_memory_headroom_mib: 128,
                    ..Default::default()
                })
            }
        })
        .unary("CleanupSandbox", cleanup_of_an_unallocated_execution)
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| {
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                    definition: Some((&definition).into()),
                    execution: Some((&selected).into()),
                })
            },
        )
        .unary("Allocate", move |_: AllocateRequest| {
            observed_allocations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(AllocateResponse::default())
        })
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache),
            template_resolver: template_in(directory.path(), Some(&producer)),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );
    (
        CheckpointLaunch {
            service,
            id,
            row,
            allocations,
            memory_policy_refused,
            _node: node,
            _directory: directory,
        },
        prepared,
    )
}

/// A retried restore whose first attempt's rollback cleanup is still running
/// when the retry arrives: the cleanup holds the activation lock, has not yet
/// written its receipt, and finishes only once the retry waits on that lock.
/// The retry asks under the lock, so it sees the receipt the cleanup just
/// wrote and is refused before it claims the row. Asked before the lock, it
/// would see no receipt, start on the unanswered question, and claim the row
/// the rollback had just returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_waiting_on_a_rollback_cleanup_sees_its_receipt() {
    let unknown = CurrencyClusterApi::new(ExecutionCurrency::Unspecified);
    with_cluster_api(unknown, async || {
        let (
            CheckpointLaunch {
                service,
                id,
                row,
                allocations,
                _node,
                _directory,
                ..
            },
            (claim, episode, route),
        ) = checkpoint_launch(|conn, id| {
            // The first attempt claimed the row, failed, and requested its
            // rollback cleanup, which hasn't completed.
            let (claim, episode, route) = begin_restore(conn, id, None);
            crate::db::request_cleanup_episode(
                conn,
                id,
                episode.id,
                pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestorePrepareFailed,
                "restore prepare failed",
            )
            .unwrap();
            (claim, episode, route)
        });

        // The rollback cleanup holds the activation lock while it runs.
        let lock = service.cleanup_lock(&id);
        let cleanup = Arc::clone(&lock).lock_owned().await;
        let holders = Arc::strong_count(&lock);
        let retry =
            service.start_from_checkpoint(crate::service::create::StartFromCheckpointLaunch {
                vcpu: None,
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                sandbox: &row,
                blocking: false,
                netns_path: None,
                target_state: SandboxState::Started,
                execution_generation: route.execution_generation,
                space_api_route_identity: route.clone(),
                route_identity_provenance:
                    crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
                open_activation_claim_eligible: true,
                restored_snapshot: Default::default(),
                expected_node_execution: None,
                guarded_pod: None,
            });
        let finish_cleanup = async {
            // The retry takes its own handle on the lock just before it waits
            // for it, and keeps it while it waits; only then does the cleanup
            // finish and let it in. Requiring the extra holder over several
            // polls ignores a passing clone, such as a try-lock elsewhere.
            tokio::time::timeout(Duration::from_millis(4500), async {
                let mut held = 0;
                while held < 5 {
                    held = if Arc::strong_count(&lock) > holders {
                        held + 1
                    } else {
                        0
                    };
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the retry waits on the activation lock");
            {
                let db = service.db.lock().unwrap();
                assert!(
                    !crate::db::read::sandbox_view(&db, &id)
                        .route_claim()
                        .rolled_back(&claim)
                        .unwrap(),
                    "no receipt before the cleanup completes"
                );
                crate::db::complete_cleanup_episode(&db, &id, episode.id)
                    .unwrap()
                    .expect("the rollback completes");
            }
            drop(cleanup);
        };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(retry, finish_cleanup)
        })
        .await
        .unwrap();

        let error = outcome.expect_err("the rolled-back activation's runtime must not start");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(error.message().contains("rolled back"), "{error}");
        assert_eq!(
            allocations.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the retry must not claim the row"
        );
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            crate::state::SandboxStatus::from(SandboxState::Suspended)
        );
        service.shutdown_token.cancel();
        service.task_tracker.close();
        tokio::time::timeout(Duration::from_secs(20), service.task_tracker.wait())
            .await
            .unwrap();
    })
    .await;
}

/// A GuardedWake's checkpoint launch that waited on the activation lock
/// decided from a SUSPENDED row. Here another restore finished while it
/// waited, so the row it reads once it has the lock is STARTED. A row whose
/// route names another pod is refused with `FailedPrecondition`; a row that
/// names its own pod is answered `Unavailable` and marks the row changed, so
/// the Wake decides again from it. Neither claims the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_checkpoint_launch_compares_the_row_after_the_activation_lock() {
    let unknown = CurrencyClusterApi::new(ExecutionCurrency::Unspecified);
    with_cluster_api(unknown, async || {
        for (row_pod, code) in [
            ("other-pod", tonic::Code::FailedPrecondition),
            ("retried-pod", tonic::Code::Unavailable),
        ] {
            let case = format!("row of {row_pod}");
            let (
                CheckpointLaunch {
                    service,
                    id,
                    row,
                    allocations,
                    _node,
                    _directory,
                    ..
                },
                (),
            ) = checkpoint_launch(|_, _| ());
            let route = pplx_space_sandbox_model::SpaceApiRouteIdentity {
                sandbox_id: Some(id.parse().unwrap()),
                route_generation: Some(RouteGeneration::new(GENERATION as u64).unwrap()),
                execution_generation: Some(generation(GENERATION)),
                current_node_id: Some(crate::service::test_options::test_node_id()),
                substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
                activation_attempt_id: Some(SandboxActivationAttemptId::new()),
                pod_uid: Some("retried-pod".parse().unwrap()),
            };
            let guarded_pod = crate::service::start::GuardedStartPod::new(
                "retried-pod".parse().unwrap(),
                SandboxState::Suspended,
                row.node_execution_id,
            );

            let lock = service.cleanup_lock(&id);
            let held = Arc::clone(&lock).lock_owned().await;
            let holders = Arc::strong_count(&lock);
            let launch =
                service.start_from_checkpoint(crate::service::create::StartFromCheckpointLaunch {
                    vcpu: None,
                    activation_auto_lifecycle: None,
                    operation_activation_attempt_id: None,
                    sandbox: &row,
                    blocking: false,
                    netns_path: None,
                    target_state: SandboxState::Started,
                    execution_generation: route.execution_generation,
                    space_api_route_identity: route.clone(),
                    route_identity_provenance:
                        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
                    open_activation_claim_eligible: false,
                    restored_snapshot: Default::default(),
                    expected_node_execution: None,
                    guarded_pod: Some(&guarded_pod),
                });
            let finish_restore = async {
                tokio::time::timeout(Duration::from_millis(1500), async {
                    while Arc::strong_count(&lock) == holders {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the launch waits on the activation lock");
                {
                    let db = service.db.lock().unwrap();
                    let (_, episode, mut started) = begin_restore(&db, &id, None);
                    assert!(
                        crate::db::mark_restore_succeeded(
                            &db,
                            &id,
                            SandboxState::Started,
                            Some(episode.id)
                        )
                        .unwrap(),
                        "{case}: the other restore finishes"
                    );
                    started.pod_uid = Some(row_pod.parse().unwrap());
                    crate::db::update_space_api_route_identity(
                        &db,
                        id.parse().unwrap(),
                        &started,
                        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
                    )
                    .unwrap();
                }
                drop(held);
            };
            let (outcome, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(launch, finish_restore)
            })
            .await
            .unwrap();

            let error = outcome.expect_err(&case);
            assert_eq!(error.code(), code, "{case}: {error}");
            assert!(error.message().contains("GuardedWake"), "{case}: {error}");
            assert_eq!(
                guarded_pod.found_row_changed(),
                code == tonic::Code::Unavailable,
                "{case}"
            );
            assert_eq!(
                allocations.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{case}: the launch claims nothing"
            );
            let after = service.lookup_sandbox(&id).unwrap();
            assert_eq!(
                after.state,
                crate::state::SandboxStatus::from(SandboxState::Started),
                "{case}"
            );
            assert_eq!(
                after.space_api_route_identity.pod_uid,
                Some(row_pod.parse().unwrap()),
                "{case}"
            );
            service.shutdown_token.cancel();
            service.task_tracker.close();
            tokio::time::timeout(Duration::from_secs(2), service.task_tracker.wait())
                .await
                .unwrap();
        }
    })
    .await;
}

/// A GuardedWake's checkpoint launch goes on only with a row on the node
/// execution the Wake decided from. Here the row moves to another node
/// execution while the launch waits on the activation lock, still SUSPENDED:
/// the launch is answered `Unavailable`, marks the row changed and claims
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_checkpoint_launch_claims_only_the_execution_it_was_given() {
    let unknown = CurrencyClusterApi::new(ExecutionCurrency::Unspecified);
    with_cluster_api(unknown, async || {
        let (
            CheckpointLaunch {
                service,
                id,
                row,
                allocations,
                _node,
                _directory,
                ..
            },
            (),
        ) = checkpoint_launch(|_, _| ());
        let route = pplx_space_sandbox_model::SpaceApiRouteIdentity {
            sandbox_id: Some(id.parse().unwrap()),
            route_generation: Some(RouteGeneration::new(GENERATION as u64).unwrap()),
            execution_generation: Some(generation(GENERATION)),
            current_node_id: Some(crate::service::test_options::test_node_id()),
            substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
            activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            pod_uid: Some("retried-pod".parse().unwrap()),
        };
        let guarded_pod = crate::service::start::GuardedStartPod::new(
            "retried-pod".parse().unwrap(),
            SandboxState::Suspended,
            row.node_execution_id,
        );

        let lock = service.cleanup_lock(&id);
        let held = Arc::clone(&lock).lock_owned().await;
        let holders = Arc::strong_count(&lock);
        let launch =
            service.start_from_checkpoint(crate::service::create::StartFromCheckpointLaunch {
                vcpu: None,
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                sandbox: &row,
                blocking: false,
                netns_path: None,
                target_state: SandboxState::Started,
                execution_generation: route.execution_generation,
                space_api_route_identity: route.clone(),
                route_identity_provenance:
                    crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
                open_activation_claim_eligible: false,
                restored_snapshot: Default::default(),
                expected_node_execution: None,
                guarded_pod: Some(&guarded_pod),
            });
        let finish_restore = async {
            tokio::time::timeout(Duration::from_millis(1500), async {
                while Arc::strong_count(&lock) == holders {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the launch waits on the activation lock");
            {
                let db = service.db.lock().unwrap();
                db.execute(
                    "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
                    crate::db::fixture::params![id, SandboxActivationAttemptId::new().to_string()],
                )
                .unwrap();
            }
            drop(held);
        };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(launch, finish_restore)
        })
        .await
        .unwrap();

        let error = outcome.expect_err("the row is on another node execution");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
        assert!(guarded_pod.found_row_changed());
        assert_eq!(
            allocations.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the launch claims nothing"
        );
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            crate::state::SandboxStatus::from(SandboxState::Suspended)
        );
        service.shutdown_token.cancel();
        service.task_tracker.close();
        tokio::time::timeout(Duration::from_secs(2), service.task_tracker.wait())
            .await
            .unwrap();
    })
    .await;
}

/// How a test changes a dormant row under a GuardedWake's Start.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DormantChange {
    /// An activation arms the row.
    State,
    /// The row is on another node execution, in the same state.
    Execution,
}

impl DormantChange {
    fn apply(self, conn: &crate::db::Connection, id: &str) {
        match self {
            Self::State => crate::db::test_fixtures::state_write_fixtures::write_status(
                conn,
                id,
                SandboxState::Starting,
            ),
            Self::Execution => {
                conn.execute(
                    "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
                    crate::db::fixture::params![id, SandboxActivationAttemptId::new().to_string()],
                )
                .unwrap();
            }
        }
    }
}

/// A GuardedWake of `id` for `route`'s pod, with a network namespace.
fn guarded_wake_request(
    id: &str,
    route: &pplx_space_sandbox_model::SpaceApiRouteIdentity,
    blocking: bool,
) -> tonic::Request<crate::proto::WakeRequest> {
    crate::service::activation_support::internal_request(crate::proto::WakeRequest {
        sandbox_id: id.to_owned(),
        blocking,
        start_context: Some(crate::proto::WakeStartContext {
            route_identity: crate::service::activation_support::space_api_route_identity_to_wire(
                route,
            ),
            netns_path: Some("/var/run/netns/test".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Rolls back the activation `begin` armed on `id`.
fn roll_back(conn: &crate::db::Connection, id: &str, episode: &crate::db::CleanupEpisode) {
    crate::db::request_cleanup_episode(
        conn,
        id,
        episode.id,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestorePrepareFailed,
        "the first attempt failed",
    )
    .unwrap();
    crate::db::complete_cleanup_episode(conn, id, episode.id)
        .unwrap()
        .expect("the rollback completes");
}

fn started_barrier() -> Arc<crate::service::cleanup_executor::TestAdmissionBarrier> {
    Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(16),
    })
}

/// A barrier that holds the call until the test adds a permit.
fn closed_barrier() -> Arc<crate::service::cleanup_executor::TestAdmissionBarrier> {
    Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    })
}

/// A GuardedWake's retried restore asks the control plane about its
/// execution, and the row is replaced by one on another node execution before
/// the answer. The restore stops there: it doesn't adopt the local checkpoint
/// for the new row or reach the staging lock, which this test holds. A
/// non-blocking Wake answers `WAKE_TRANSITION_WAIT` and the row is as the
/// replacement left it; a blocking one decides again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_restore_compares_the_row_after_the_currency_question() {
    let api = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(api, async || {
        for blocking in [true, false] {
            let case = format!("blocking {blocking}");
            let (launch, route) = checkpoint_launch(|conn, id| {
                let (_, episode, route) = begin_restore(conn, id, None);
                roll_back(conn, id, &episode);
                // Nothing is pinned, so the restore would adopt the
                // checkpoint it finds on disk.
                conn.execute(
                    "UPDATE sandboxes SET current_local_artifact_id = NULL,
                     current_local_artifact_kind = NULL,
                     current_local_artifact_origin = NULL WHERE id = ?1",
                    [id],
                )
                .unwrap();
                route
            });
            let (service, id) = (&launch.service, &launch.id);
            std::fs::write(
                launch
                    ._directory
                    .path()
                    .join("cache")
                    .join(id)
                    .join("snapshot/vmstate"),
                [],
            )
            .unwrap();
            let staging = service.auto_lifecycle.staging_lock(id);
            let _staging = Arc::clone(&staging).lock_owned().await;
            let question = HeldQuestion::hold(id);
            let starts = started_barrier();
            let wake = tokio::spawn(crate::service::activation::START_BARRIER.scope(
                Arc::clone(&starts),
                {
                    let service = service.clone();
                    let request = guarded_wake_request(id, &route, blocking);
                    async move { service.guarded_wake(request).await }
                },
            ));
            tokio::time::timeout(Duration::from_secs(5), starts.entered.notified())
                .await
                .expect("the Wake starts its restore");
            question.asked().await;
            let replaced = {
                let conn = service.db.lock().unwrap();
                DormantChange::Execution.apply(&conn, id);
                crate::db::test_fixtures::state_write_fixtures::snapshot(&conn)
            };
            question.answer();
            if blocking {
                tokio::time::timeout(Duration::from_secs(5), starts.entered.notified())
                    .await
                    .expect("the Wake decides again");
                wake.abort();
            } else {
                let answer = tokio::time::timeout(Duration::from_secs(5), wake)
                    .await
                    .expect("the Wake answers without the staging lock")
                    .unwrap()
                    .unwrap()
                    .into_inner();
                assert_eq!(
                    answer.transition,
                    crate::proto::WakeTransition::Wait as i32,
                    "{case}"
                );
                assert_row_unchanged(&case, service, id, &replaced);
            }
            assert_eq!(
                launch.allocations.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{case}"
            );
        }
    })
    .await;
}

/// Every row is as in `before`, after the inventory publish an answered Wake
/// queues is taken back out.
fn assert_row_unchanged(
    case: &str,
    service: &SandboxManagerService,
    id: &str,
    before: &crate::db::test_fixtures::state_write_fixtures::Snapshot,
) {
    let conn = service.db.lock().unwrap();
    conn.execute(
        "DELETE FROM node_dirty_refs
         WHERE element_kind = 'sandbox_inventory' AND element_value = ?1",
        [id],
    )
    .unwrap();
    conn.execute("UPDATE node_dirty_ref_revision SET value = value - 1", [])
        .unwrap();
    crate::db::test_fixtures::state_write_fixtures::assert_unchanged(case, before, &conn);
}

/// The checkpoint launch's claim takes the node execution the Wake decided
/// from, not the one of the row the launch was given. Here the row moves to
/// the given row's execution during the currency question, after the last
/// read: the claim is refused with `FailedPrecondition` and the row is marked
/// changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_checkpoint_claim_takes_the_decided_node_execution() {
    let api = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(api, async || {
        let (launch, route) = checkpoint_launch(|conn, id| {
            let (_, episode, route) = begin_restore(conn, id, None);
            roll_back(conn, id, &episode);
            route
        });
        let (service, id) = (&launch.service, &launch.id);
        let decided = service.lookup_sandbox(id).unwrap();
        let guarded_pod = crate::service::start::GuardedStartPod::new(
            "retried-pod".parse().unwrap(),
            SandboxState::Suspended,
            decided.node_execution_id,
        );
        // The row the launch is given already carries the execution the row
        // moves to during the question, so only the decided one refuses it.
        let mut given = decided.clone();
        let moved = SandboxActivationAttemptId::new();
        given.node_execution_id = Some(moved);
        let question = HeldQuestion::hold(id);
        let launched =
            service.start_from_checkpoint(crate::service::create::StartFromCheckpointLaunch {
                vcpu: None,
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                sandbox: &given,
                blocking: false,
                netns_path: None,
                target_state: SandboxState::Started,
                execution_generation: route.execution_generation,
                space_api_route_identity: route.clone(),
                route_identity_provenance:
                    crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
                open_activation_claim_eligible: true,
                restored_snapshot: Default::default(),
                expected_node_execution: None,
                guarded_pod: Some(&guarded_pod),
            });
        let move_row = async {
            question.asked().await;
            service
                .db
                .lock()
                .unwrap()
                .execute(
                    "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
                    crate::db::fixture::params![id, moved.to_string()],
                )
                .unwrap();
            question.answer();
        };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(launched, move_row)
        })
        .await
        .unwrap();
        let error = outcome.expect_err("the row is on another node execution");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(guarded_pod.found_row_changed(), "{error}");
        assert_eq!(
            launch.allocations.load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        assert_eq!(
            service.lookup_sandbox(id).unwrap().state,
            crate::state::SandboxStatus::from(SandboxState::Suspended)
        );
    })
    .await;
}

/// A STOPPED sandbox whose cold start resolves its template, with its cold
/// starts at the node's `Allocate` counted. A first attempt for the route it
/// answers was rolled back, so a retry asks the control plane.
fn cold_launch() -> (
    CheckpointLaunch,
    pplx_space_sandbox_model::SpaceApiRouteIdentity,
) {
    use pplx_space_node_mgr_client::proto::{
        AllocateRequest, AllocateResponse, NetworkPoolStatusRequest, NetworkPoolStatusResponse,
    };
    let directory = tempfile::tempdir().unwrap();
    let templates = template_in(directory.path(), None);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let attempt = SandboxActivationAttemptId::new();
    let route = pplx_space_sandbox_model::SpaceApiRouteIdentity {
        sandbox_id: Some(id.parse().unwrap()),
        route_generation: Some(RouteGeneration::new(GENERATION as u64).unwrap()),
        execution_generation: Some(generation(GENERATION)),
        current_node_id: Some(crate::service::test_options::test_node_id()),
        substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        activation_attempt_id: Some(attempt),
        pod_uid: Some("retried-pod".parse().unwrap()),
    };
    let provenance = crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced;
    let claim =
        crate::db::route_activation_claims::OpenRouteActivationClaim::for_cluster_fenced_identity(
            &route, provenance,
        )
        .unwrap();
    let episode = crate::db::begin_activation_with_route_evidence(
        &conn,
        &id,
        SandboxState::Stopped,
        crate::db::ActivationKind::ColdStart,
        Some(generation(GENERATION)),
        Some(attempt),
        crate::db::ActivationRouteAdmission {
            evidence: crate::auto_lifecycle_delete_receipts::RouteEvidence::from_identity(
                &route, provenance,
            ),
            open_claim: Some(&claim),
            ..Default::default()
        },
    )
    .unwrap()
    .expect("the cold start claims the stopped row");
    roll_back(&conn, &id, &episode);
    crate::db::test_fixtures::state_write_fixtures::write_status(&conn, &id, SandboxState::Stopped);
    let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    let allocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&allocations);
    let memory_policy_refused = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let node = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", {
            let refused = Arc::clone(&memory_policy_refused);
            move |_: NetworkPoolStatusRequest| {
                if refused.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(tonic::Status::unavailable("the node refuses the read"));
                }
                Ok(NetworkPoolStatusResponse {
                    sandbox_cgroup_memory_mib: 4096,
                    sandbox_guest_memory_max_mib: 3968,
                    sandbox_memory_headroom_mib: 128,
                    ..Default::default()
                })
            }
        })
        .unary("CleanupSandbox", cleanup_of_an_unallocated_execution)
        .unary("Allocate", move |_: AllocateRequest| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(AllocateResponse::default())
        })
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            node_manager: node.connector(),
            template_resolver: templates,
            ..crate::service::SandboxManagerServiceOptions::for_test_in(directory.path())
        },
    );
    (
        CheckpointLaunch {
            service,
            id,
            row,
            allocations,
            memory_policy_refused,
            _node: node,
            _directory: directory,
        },
        route,
    )
}

/// A GuardedWake's cold start that waited on the activation lock goes on only
/// with the row the Wake decided from. The row is armed by another activation
/// while it waits, or moves to another node execution, still STOPPED: the
/// Wake answers `WAKE_TRANSITION_WAIT` before it asks the control plane about
/// its execution, the row is as it was and nothing is allocated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_cold_start_compares_the_row_after_the_activation_lock() {
    let api = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(api, async || {
        for change in [DormantChange::State, DormantChange::Execution] {
            let case = format!("{change:?}");
            let (launch, route) = cold_launch();
            let (service, id) = (&launch.service, &launch.id);
            let question = HeldQuestion::hold(id);
            let lock = service.cleanup_lock(id);
            let held = Arc::clone(&lock).lock_owned().await;
            let holders = Arc::strong_count(&lock);
            let wake = tokio::spawn({
                let service = service.clone();
                let request = guarded_wake_request(id, &route, false);
                async move { service.guarded_wake(request).await }
            });
            tokio::time::timeout(Duration::from_secs(5), async {
                while Arc::strong_count(&lock) == holders {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the cold start waits on the activation lock");
            let changed = {
                let conn = service.db.lock().unwrap();
                change.apply(&conn, id);
                crate::db::test_fixtures::state_write_fixtures::snapshot(&conn)
            };
            drop(held);
            let answer = tokio::time::timeout(Duration::from_secs(10), wake)
                .await
                .expect("the Wake answers")
                .unwrap()
                .unwrap_or_else(|error| panic!("{case}: {error}"))
                .into_inner();
            assert_eq!(
                answer.transition,
                crate::proto::WakeTransition::Wait as i32,
                "{case}"
            );
            assert!(
                !question.is_asked(),
                "{case}: the cold start stops at the lock"
            );
            assert_row_unchanged(&case, service, id, &changed);
            assert_eq!(
                launch.allocations.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{case}"
            );
        }
    })
    .await;
}

/// The cold start's claim takes the node execution the Wake decided from. The
/// row moves to another one during the currency question, after the last read:
/// the Wake answers `WAKE_TRANSITION_WAIT`, the row is as it was and nothing
/// is allocated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_cold_start_claims_only_the_decided_node_execution() {
    let api = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(api, async || {
        let (launch, route) = cold_launch();
        let (service, id) = (&launch.service, &launch.id);
        let question = HeldQuestion::hold(id);
        let move_row = async {
            question.asked().await;
            let conn = service.db.lock().unwrap();
            DormantChange::Execution.apply(&conn, id);
            question.answer();
            crate::db::test_fixtures::state_write_fixtures::snapshot(&conn)
        };
        let (answer, changed) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                service.guarded_wake(guarded_wake_request(id, &route, false)),
                move_row
            )
        })
        .await
        .expect("the Wake answers");
        let answer = answer.unwrap().into_inner();
        assert_eq!(answer.transition, crate::proto::WakeTransition::Wait as i32);
        assert_row_unchanged("claim", service, id, &changed);
        assert_eq!(
            launch.allocations.load(std::sync::atomic::Ordering::SeqCst),
            0
        );
    })
    .await;
}

/// Runs a cold Start of `launch`'s sandbox for `route`, which stores `policy`.
/// The Start claims the row and fails before it reaches the node's `Allocate`,
/// and its cleanup puts the row back in `state` on the node execution it had.
async fn start_fails_before_allocate(
    launch: &CheckpointLaunch,
    state: SandboxState,
    route: &pplx_space_sandbox_model::SpaceApiRouteIdentity,
    policy: Option<pplx_space_auto_lifecycle::AutoLifecyclePolicy>,
) {
    use std::sync::atomic::Ordering;
    let (service, id) = (&launch.service, &launch.id);
    let row = || {
        let db = service.db.lock().unwrap();
        crate::db::get_sandbox(&db, id).unwrap().unwrap()
    };
    let inventory_change_recorded = || {
        let db = service.db.lock().unwrap();
        db.query_row(
            "SELECT COUNT(*) FROM node_dirty_refs WHERE element_value = ?1",
            crate::db::fixture::params![id],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
            > 0
    };
    let execution = row().node_execution_id;
    assert!(execution.is_some());
    launch.memory_policy_refused.store(true, Ordering::SeqCst);
    let error = service
        .start(crate::service::activation_support::internal_request(
            crate::proto::StartRequest {
                sandbox_id: id.clone(),
                netns_path: Some("/var/run/netns/test".to_owned()),
                route_identity:
                    crate::service::activation_support::space_api_route_identity_to_wire(route),
                activation_auto_lifecycle: policy.map(Into::into),
                ..Default::default()
            },
        ))
        .await
        .expect_err("the node refuses the Start's memory policy read");
    assert!(
        error.message().contains("the node refuses the read"),
        "{error}"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(row().state.is_unowned(state) && row().cleanup_completion.is_none()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the Start's cleanup ends");
    // The cleanup records the change for the inventory after it wrote the row.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !inventory_change_recorded() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the cleanup's change is recorded");
    launch.memory_policy_refused.store(false, Ordering::SeqCst);
    let calls = launch._node.calls();
    assert!(
        calls.iter().any(|call| call == "CleanupSandbox"),
        "the claimed execution is cleaned up: {calls:?}"
    );
    assert_eq!(row().node_execution_id, execution);
    let claim =
        crate::db::route_activation_claims::OpenRouteActivationClaim::for_cluster_fenced_identity(
            route,
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
        )
        .unwrap();
    let db = service.db.lock().unwrap();
    assert!(
        crate::db::read::sandbox_view(&db, id)
            .route_claim()
            .matches(&claim)
            .unwrap(),
        "the failed Start's claim stays open"
    );
}

/// A cold launch, or a checkpoint launch whose restore was rolled back once,
/// with the state its sandbox is in.
fn dormant_launch(
    checkpoint: bool,
) -> (
    CheckpointLaunch,
    SandboxState,
    pplx_space_sandbox_model::SpaceApiRouteIdentity,
) {
    if checkpoint {
        let (launch, route) = checkpoint_launch(|conn, id| {
            let (_, episode, route) = begin_restore(conn, id, None);
            roll_back(conn, id, &episode);
            route
        });
        // The local snapshot a restore through `Wake` starts from.
        let snapshot = launch
            ._directory
            .path()
            .join("cache")
            .join(&launch.id)
            .join("snapshot");
        for artifact in crate::snapshot_upload::COMMON_VM_ARTIFACTS {
            std::fs::File::create(snapshot.join(artifact.local_name))
                .and_then(|file| file.set_len(128 << 20))
                .unwrap();
        }
        (launch, SandboxState::Suspended, route)
    } else {
        let (launch, route) = cold_launch();
        (launch, SandboxState::Stopped, route)
    }
}

/// A GuardedWake's cold start passed the route generation check, and before it
/// takes the activation lock a Start of a newer generation claims the row and
/// fails before the node's `Allocate`. The row is then in the same state on
/// the same node execution, with the newer Start's open claim: the Wake is
/// refused with `Aborted`, as a new call of its generation is, claims nothing
/// and leaves the row as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_start_checks_its_generation_again_before_the_claim() {
    let api = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(api, async || {
        for blocking in [true, false] {
            let case = format!("blocking {blocking}");
            let (launch, route) = cold_launch();
            let (service, id) = (&launch.service, &launch.id);
            let held = closed_barrier();
            let wake = tokio::spawn(crate::service::activation::CLAIM_BARRIER.scope(
                Arc::clone(&held),
                {
                    let service = service.clone();
                    let request = guarded_wake_request(id, &route, blocking);
                    async move { service.guarded_wake(request).await }
                },
            ));
            tokio::time::timeout(Duration::from_secs(5), held.entered.notified())
                .await
                .expect("the start reaches the activation lock");
            let newer = pplx_space_sandbox_model::SpaceApiRouteIdentity {
                route_generation: Some(RouteGeneration::new(GENERATION as u64 + 1).unwrap()),
                execution_generation: Some(generation(GENERATION + 1)),
                activation_attempt_id: Some(SandboxActivationAttemptId::new()),
                ..route.clone()
            };
            start_fails_before_allocate(&launch, SandboxState::Stopped, &newer, None).await;
            let before = {
                let conn = service.db.lock().unwrap();
                crate::db::test_fixtures::state_write_fixtures::snapshot(&conn)
            };
            held.release.add_permits(1);
            let error = tokio::time::timeout(Duration::from_secs(10), wake)
                .await
                .expect("the Wake answers")
                .unwrap()
                .expect_err(&case);
            assert_eq!(error.code(), tonic::Code::Aborted, "{case}: {error}");
            assert_eq!(
                error.message(),
                format!(
                    "runtime activation identity generation is not newer than retained generation {}",
                    GENERATION + 1
                ),
                "{case}"
            );
            crate::db::test_fixtures::state_write_fixtures::assert_unchanged(
                &case,
                &before,
                &service.db.lock().unwrap(),
            );
            assert_eq!(
                launch.allocations.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{case}"
            );
        }
    })
    .await;
}

/// A blocking GuardedWake with an implicit wake source read a policy that lets
/// it wake the sandbox. Before its start or restore takes the activation lock,
/// a Start of the same route stores a policy that doesn't, and fails before the
/// node's `Allocate`. The Wake is refused as a new implicit Wake is, claims
/// nothing and leaves the row as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guarded_start_checks_the_implicit_wake_policy_again_before_the_claim() {
    let api = CurrencyClusterApi::new(ExecutionCurrency::Current);
    with_cluster_api(api, async || {
        for checkpoint in [false, true] {
            let case = format!("checkpoint {checkpoint}");
            let (launch, state, route) = dormant_launch(checkpoint);
            let (service, id) = (&launch.service, &launch.id);
            let mut wakes = pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled();
            wakes.wake.on = vec![pplx_space_auto_lifecycle::AutoLifecycleWakeSource::Access];
            service
                .db
                .lock()
                .unwrap()
                .execute(
                    "UPDATE sandboxes SET auto_lifecycle_json = ?2 WHERE id = ?1",
                    crate::db::fixture::params![id, serde_json::to_string(&wakes).unwrap()],
                )
                .unwrap();
            let held = closed_barrier();
            let wake = tokio::spawn(crate::service::activation::START_BARRIER.scope(
                Arc::clone(&held),
                {
                    let service = service.clone();
                    let mut request = guarded_wake_request(id, &route, true);
                    request.get_mut().implicit_wake_source =
                        crate::proto::AutoLifecycleWakeSource::Access as i32;
                    async move { service.guarded_wake(request).await }
                },
            ));
            tokio::time::timeout(Duration::from_secs(5), held.entered.notified())
                .await
                .expect("the policy lets the Wake start the sandbox");
            start_fails_before_allocate(
                &launch,
                state,
                &route,
                Some(pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled()),
            )
            .await;
            let before = {
                let conn = service.db.lock().unwrap();
                crate::db::test_fixtures::state_write_fixtures::snapshot(&conn)
            };
            held.release.add_permits(1);
            let error = tokio::time::timeout(Duration::from_secs(10), wake)
                .await
                .expect("the Wake answers")
                .unwrap()
                .expect_err(&case);
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            assert_eq!(
                error.message(),
                format!("sandbox is {state}, not started"),
                "{case}"
            );
            crate::db::test_fixtures::state_write_fixtures::assert_unchanged(
                &case,
                &before,
                &service.db.lock().unwrap(),
            );
            assert_eq!(
                launch.allocations.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{case}"
            );
        }
    })
    .await;
}
