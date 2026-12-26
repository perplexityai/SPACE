use super::*;
use pplx_space_sbx_mgr_client::proto::SuspendSnapshotFormat;

use pplx_space_node_api_client::proto::{
    GetArtifactBackupLocationRequest, GetArtifactBackupLocationResponse,
};

#[derive(Clone)]
struct ReadyBackup;

impl tonic::server::NamedService for ReadyBackup {
    const NAME: &'static str = "space.node.api.v1.ClusterApi";
}

impl tonic::server::UnaryService<GetArtifactBackupLocationRequest> for ReadyBackup {
    type Response = GetArtifactBackupLocationResponse;
    type Future = std::future::Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<GetArtifactBackupLocationRequest>) -> Self::Future {
        let request = request.into_inner();
        std::future::ready(Ok(Response::new(GetArtifactBackupLocationResponse {
            local_artifact_id: request.local_artifact_id,
            artifact_kind: request.artifact_kind,
            backup_attempt_id: uuid::Uuid::now_v7().to_string(),
            ..Default::default()
        })))
    }
}

impl<B> tower::Service<http::Request<B>> for ReadyBackup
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
        assert!(request.uri().path().ends_with("/GetArtifactBackupLocation"));
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(grpc.unary(ReadyBackup, request).await)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_reuses_ready_backup_but_waits_for_active_local_upload() {
    use crate::service::tests::service_tests::insert_stranded_teardown_suspend_sandbox;
    use pplx_space_sandbox_model::ExecutionGeneration;
    use std::ffi::OsStr;

    // The parent serves while the isolated child exercises environment-based
    // client wiring. A second runtime thread keeps the server making progress.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ReadyBackup)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.clone().cancelled_owned(),
            ),
    );
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "synthetic-backup-test-token").unwrap();
    let child = pplx_space_test_env::enter_test_process(&[
        ("SPACE_INTERNAL_RPC_INSECURE_DEV", Some(OsStr::new("1"))),
        (
            pplx_space_node_api_client::cluster::CLUSTER_API_ENDPOINT_ENV,
            Some(OsStr::new(&endpoint)),
        ),
        (
            pplx_space_bearer_token::SPACE_CLUSTER_API_TOKEN_PATH_ENV,
            Some(token.path().as_os_str()),
        ),
    ]);
    if child {
        for (superseded, active_upload) in [(false, false), (true, false), (false, true)] {
            let conn = crate::db::test_conn();
            let sandbox_id = SandboxId::new();
            let generation = ExecutionGeneration::new(7).unwrap();
            let artifact_id =
                insert_stranded_teardown_suspend_sandbox(&conn, sandbox_id, generation);
            let row = crate::db::get_sandbox(&conn, &sandbox_id.to_string())
                .unwrap()
                .unwrap();
            let artifact = crate::db::get_local_artifact(&conn, artifact_id)
                .unwrap()
                .unwrap();
            if active_upload {
                pplx_space_common_jobs::db::insert_job(
                    conn.raw(),
                    pplx_space_common_jobs::db::InsertJob {
                        job_id: &JobId::new(),
                        kind: crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                        payload: "{}",
                        subject_id: Some(&sandbox_id.to_string()),
                        dedup_key: Some(&artifact_id.to_string()),
                        max_attempts: 1,
                        traceparent: None,
                        priority: Default::default(),
                    },
                )
                .unwrap();
            }
            let service = SandboxManagerService::for_test(conn);
            let pending = service.ensure_teardown_suspend_backup(
                &row,
                super::TeardownSuspendBackup {
                    execution_generation: if superseded {
                        ExecutionGeneration::new(6).unwrap()
                    } else {
                        generation
                    },
                    artifact: &artifact,
                    format: SuspendSnapshotFormat::Full,
                    origin: super::TeardownBackupOrigin::Captured,
                },
            );
            if active_upload {
                // A real loopback RPC returns Ready promptly, but that must not
                // complete teardown while this locally persisted upload is active.
                tokio::time::timeout(std::time::Duration::from_millis(250), pending)
                    .await
                    .expect_err("teardown must wait for the active local upload");
                let db = service.db.lock().unwrap();
                assert!(
                    !crate::db::teardown_suspend_status(&db, &sandbox_id.to_string())
                        .unwrap()
                        .unwrap()
                        .backup_completed
                );
                continue;
            }
            let result = pending.await;
            if superseded {
                assert_eq!(result.unwrap_err().code(), tonic::Code::Aborted);
            } else {
                assert!(
                    result.is_ok(),
                    "{result:?}; lookup: {:?}",
                    service
                        .existing_ready_artifact_backup_response(&artifact)
                        .await
                );
            }
            let db = service.db.lock().unwrap();
            let status = crate::db::teardown_suspend_status(&db, &sandbox_id.to_string())
                .unwrap()
                .unwrap();
            assert!(status.backup_completed);
            assert!(
                pplx_space_common_jobs::db::list_jobs(
                    db.raw(),
                    Some(&sandbox_id.to_string()),
                    None,
                    0
                )
                .unwrap()
                .iter()
                .all(|job| job.kind != crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND)
            );
        }
    }
    stop.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn failed_teardown_defers_repeated_polls_without_holding_driver_capacity() {
    use crate::service::tests::service_tests::insert_stranded_teardown_suspend_sandbox;
    use pplx_space_sandbox_model::ExecutionGeneration;
    let conn = crate::db::test_conn();
    let sandbox = SandboxId::new();
    let generation = ExecutionGeneration::new(7).unwrap();
    insert_stranded_teardown_suspend_sandbox(&conn, sandbox, generation);
    let service = SandboxManagerService::for_test(conn);
    service
        .drive_teardown_suspend(sandbox, generation, SandboxEventTrigger::System)
        .await
        .unwrap_err();
    let capacity = service.teardown_suspend_driver_sem.available_permits();
    for _ in 0..4 {
        service.spawn_teardown_suspend_driver(sandbox, generation, SandboxEventTrigger::System);
        assert!(
            service.teardown_suspend_drivers.is_empty(),
            "a failed operation must defer repeated polls"
        );
        assert_eq!(
            service.teardown_suspend_driver_sem.available_permits(),
            capacity
        );
    }
    {
        let db = service.db.lock().unwrap();
        crate::db::test_fixtures::aged::teardown_suspend_backoff_expired(
            &db,
            &sandbox.to_string(),
            1,
        );
    }
    service.spawn_teardown_suspend_driver(sandbox, generation, SandboxEventTrigger::System);
    assert_eq!(
        service.teardown_suspend_drivers.len(),
        1,
        "expired backoff must allow another attempt"
    );
    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

/// A platform-owned sandbox on an encrypted volume whose teardown suspend of
/// `execution_generation` admitted `capture` and has not staged it yet, as
/// `insert_stranded_teardown_suspend_sandbox` seeds a plaintext one that did.
fn begin_encrypted_teardown_suspend(
    conn: &crate::db::Connection,
    sandbox_id: SandboxId,
    execution_generation: pplx_space_sandbox_model::ExecutionGeneration,
    capture: LocalArtifactId,
) {
    use pplx_space_sandbox_model::{
        RouteGeneration, SandboxActivationAttemptId, SandboxRuntimeLabel, SpaceApiRouteIdentity,
    };
    let id = sandbox_id.to_string();
    let user = pplx_space_accounts::SandboxOwner::platform_user(pplx_space_accounts::UserId::new());
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id,
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
            state: SandboxState::Paused.into(),
            template: "seed",
            template_hash: Some("hash"),
            user: &user,
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: true,
            process_env: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    crate::db::update_space_api_route_identity(
        conn,
        sandbox_id,
        &SpaceApiRouteIdentity {
            route_generation: Some(
                RouteGeneration::new(execution_generation.get().unsigned_abs()).unwrap(),
            ),
            current_node_id: Some(pplx_space_accounts::NodeId::new()),
            execution_generation: Some(execution_generation),
            activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
            pod_uid: Some(pplx_space_k8s_ids::PodUid::parse("pod-uid-stranded").unwrap()),
            ..SpaceApiRouteIdentity::default()
        },
        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
    )
    .unwrap();
    crate::db::begin_teardown_suspend(conn, &id, execution_generation, capture).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_retry_seals_publishes_backs_up_and_completes_the_same_capture() {
    use crate::service::tests::node_manager_transport_tests::{
        record_encrypted_capture_in, sealing_node_manager_builder,
    };
    use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
    use pplx_space_sandbox_model::ExecutionGeneration;
    use std::ffi::OsStr;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ReadyBackup)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.clone().cancelled_owned(),
            ),
    );
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "synthetic-backup-test-token").unwrap();
    let child = pplx_space_test_env::enter_test_process(&[
        ("SPACE_INTERNAL_RPC_INSECURE_DEV", Some(OsStr::new("1"))),
        (
            pplx_space_node_api_client::cluster::CLUSTER_API_ENDPOINT_ENV,
            Some(OsStr::new(&endpoint)),
        ),
        (
            pplx_space_bearer_token::SPACE_CLUSTER_API_TOKEN_PATH_ENV,
            Some(token.path().as_os_str()),
        ),
    ]);
    if child {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        let generation = ExecutionGeneration::new(7).unwrap();
        let cache = tempfile::tempdir().unwrap();
        let (capture, _) =
            record_encrypted_capture_in(cache.path(), &id, std::time::Duration::ZERO, true);
        // The generation's capture stopped the runtime but did not seal.
        begin_encrypted_teardown_suspend(&conn, sandbox_id, generation, capture);
        let node_manager = sealing_node_manager_builder(1)
            .unary("CleanupSandbox", |_: CleanupSandboxRequest| {
                Ok(CleanupSandboxResponse::default())
            })
            .serve();
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                ..SandboxManagerServiceOptions::for_test()
            },
        );
        let drive = || {
            service.drive_teardown_suspend_in(
                sandbox_id,
                generation,
                SandboxEventTrigger::System,
                cache.path(),
                None,
            )
        };

        // The holder is still there: the retry keeps the capture pending.
        let error = drive().await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            SandboxStatus::from(SandboxState::Suspending)
        );

        // The next retry seals, publishes, backs up and completes teardown.
        drive().await.unwrap();
        let row = service.lookup_sandbox(&id).unwrap();
        assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspended));
        assert_eq!(row.current_local_artifact_id, Some(capture));
        let db = service.db.lock().unwrap();
        assert!(
            crate::db::teardown_suspend_status(&db, &id)
                .unwrap()
                .unwrap()
                .is_durable_for(generation)
        );
    }
    stop.cancel();
    server.await.unwrap().unwrap();
}

/// The sandbox whose artifact the control plane refuses to register. The
/// stub serves from the parent test process, so its refusals are keyed by
/// identities both processes know up front.
const REFUSED_SANDBOX: uuid::Uuid =
    uuid::Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0b0d);

/// The sandbox whose source node the control plane doesn't know until after
/// its first [`UNREGISTERED_NODE_BEGINS`] registrations.
const RECOVERING_SANDBOX: uuid::Uuid =
    uuid::Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0b0e);

/// The node-local suspend's handoff and its worker each register once.
const UNREGISTERED_NODE_BEGINS: usize = 2;

/// The sandbox whose first [`UNAVAILABLE_BEGINS`] registrations the control
/// plane is unavailable to.
const UNAVAILABLE_SANDBOX: uuid::Uuid =
    uuid::Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0b0f);

/// The node-local suspend's handoff and its worker's first attempt each
/// register once.
const UNAVAILABLE_BEGINS: usize = 2;

/// The sandbox whose first [`UNAVAILABLE_BEGINS`] registrations the control
/// plane is unavailable to, as [`UNAVAILABLE_SANDBOX`]'s, and which then
/// registers an attempt only once the node has finalized it, as a handoff's
/// registration lands after the finalize of a worker that ended the upload.
const LATE_REGISTERING_SANDBOX: uuid::Uuid =
    uuid::Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0b10);

/// A sandbox registered as [`LATE_REGISTERING_SANDBOX`] is, except that a
/// held registration also waits until the test has touched the attempt
/// (`TouchArtifactBackup`), so the test can change the artifact's directory
/// after the finalize and before the registration lands. Nothing else touches
/// an attempt that never registered.
const TOUCH_RELEASED_SANDBOX: uuid::Uuid =
    uuid::Uuid::from_u128(0x019f_8000_0000_7000_8000_0000_0000_0b11);

/// READY committed, but the node never sees a successful finalize. The
/// destination is now unavailable and only readiness can confirm the copy.
#[derive(Default)]
struct LostReady {
    admitted: std::sync::OnceLock<pplx_space_node_api_client::proto::BeginArtifactBackupRequest>,
    committed: std::sync::atomic::AtomicBool,
    probes: std::sync::atomic::AtomicUsize,
}

impl LostReady {
    fn visible(&self, sandbox: &str) -> Result<Option<LocalArtifactId>, Status> {
        use std::sync::atomic::Ordering::SeqCst;
        if !self.committed.load(SeqCst) {
            return Ok(None);
        }
        let admitted = self
            .admitted
            .get()
            .ok_or_else(|| Status::internal("no registered attempt"))?;
        assert_eq!(admitted.sandbox_id, sandbox);
        match self.probes.fetch_add(1, SeqCst) {
            0 => Err(Status::unavailable("readiness unavailable")),
            1 => Ok(Some(LocalArtifactId::new())),
            _ => admitted
                .local_artifact_id
                .parse()
                .map(Some)
                .map_err(|_| Status::internal("invalid registered artifact id")),
        }
    }
}

/// A control plane that admits every artifact backup but [`REFUSED_SANDBOX`]'s
/// and the first ones of [`RECOVERING_SANDBOX`], [`UNAVAILABLE_SANDBOX`],
/// [`LATE_REGISTERING_SANDBOX`] and [`TOUCH_RELEASED_SANDBOX`]. By default
/// it finalizes registered attempts, answers `NotFound` for missing attempts
/// and has no ready backup. Replay cases remember the worker's failed
/// attempt. It records every registration it is asked for and every finalize.
#[derive(Clone, Default)]
struct BackupControlPlane {
    /// The handoff and its worker can race to register the same attempt.
    capture_fault: Option<(CaptureFault, Arc<std::sync::OnceLock<String>>)>,
    ready_artifact: Option<LocalArtifactId>,
    lost_ready: Option<Arc<LostReady>>,
    replay: Option<Replay>,
    /// The exhausted worker's registered FAILED attempt, not a later retry.
    exhausted: Arc<std::sync::OnceLock<String>>,
    storage_lookups: Arc<std::sync::atomic::AtomicUsize>,
    recovering_begins: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    unavailable_begins: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    late_registering_begins: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    touch_released_begins: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// The backup attempts it registered.
    registered: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// The backup attempts the node finalized, registered or not.
    finalized: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// The backup attempts the node touched.
    touched: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

impl BackupControlPlane {
    fn storage_uri(&self) -> Result<Option<String>, Status> {
        use std::sync::atomic::Ordering::SeqCst;
        let Some((fault, _)) = &self.capture_fault else {
            return Ok(None);
        };
        if self
            .lost_ready
            .as_ref()
            .is_some_and(|lost| lost.committed.load(SeqCst))
        {
            return Err(Status::unavailable("destination unavailable"));
        }
        // The initial publication resolves its override. On re-upload it
        // can be removed, changed, or unreadable for one drain pass.
        let bucket = match (fault, self.storage_lookups.fetch_add(1, SeqCst)) {
            (CaptureFault::StorageLookup(code), 1) => {
                return Err(Status::new(*code, "storage lookup failed"));
            }
            (CaptureFault::StorageChanged, 1..) => "new-bucket",
            (CaptureFault::Unregistered, 0)
            | (CaptureFault::StorageLookup(_) | CaptureFault::StorageChanged, _) => {
                "original-bucket"
            }
            _ => return Ok(None),
        };
        Ok(Some(format!("s3://{bucket}/prefix?region=us-east-1")))
    }

    async fn begin_artifact_backup(
        self,
        request: pplx_space_node_api_client::proto::BeginArtifactBackupRequest,
    ) -> Result<pplx_space_node_api_client::proto::BeginArtifactBackupResponse, Status> {
        use std::sync::atomic::Ordering::SeqCst;
        if !request.fence_verdict_only {
            super::retired_teardown_tests::record_begun_attempt(&request.backup_attempt_id);
        }
        if let Some((fault, first)) = &self.capture_fault {
            assert_eq!(request.execution_generation, Some(GENERATION));
            let original = first.get_or_init(|| request.backup_attempt_id.clone())
                == &request.backup_attempt_id;
            if original && !fault.initially_superseded() {
                return Err(Status::not_found("source node is not registered"));
            }
            let lapse = original
                && request.fence_verdict_only
                && matches!(fault, CaptureFault::Lapsed | CaptureFault::SupersededAgain);
            if !lapse
                && (original
                    || matches!(
                        fault,
                        CaptureFault::SupersededOnRetry | CaptureFault::SupersededAgain
                    ))
            {
                return Err(
                    pplx_space_node_api_client::cluster::backup_execution_superseded_status(
                        "retired",
                        pplx_space_sandbox_model::ExecutionGeneration::new(GENERATION).unwrap(),
                    ),
                );
            }
        }
        let sandbox_id = request.sandbox_id.parse::<uuid::Uuid>().ok();
        if sandbox_id == Some(UNAVAILABLE_SANDBOX)
            && self.unavailable_begins.fetch_add(1, SeqCst) < UNAVAILABLE_BEGINS
        {
            return Err(Status::unavailable("cluster-api is restarting"));
        }
        if sandbox_id == Some(REFUSED_SANDBOX) {
            return Err(Status::invalid_argument(
                "the artifact's metadata contradicts its identity",
            ));
        }
        if sandbox_id == Some(RECOVERING_SANDBOX)
            && self.recovering_begins.fetch_add(1, SeqCst) < UNREGISTERED_NODE_BEGINS
        {
            return Err(Status::not_found("source node is not registered"));
        }
        let late = match sandbox_id {
            Some(LATE_REGISTERING_SANDBOX) => Some((&self.late_registering_begins, false)),
            Some(TOUCH_RELEASED_SANDBOX) => Some((&self.touch_released_begins, true)),
            _ => None,
        };
        if let Some((begins, after_touch)) = late
            && !request.fence_verdict_only
        {
            if begins.fetch_add(1, SeqCst) < UNAVAILABLE_BEGINS {
                return Err(Status::unavailable("cluster-api is restarting"));
            }
            let has = |attempts: &std::sync::Mutex<std::collections::HashSet<String>>| {
                attempts
                    .lock()
                    .unwrap()
                    .contains(&request.backup_attempt_id)
            };
            let released = || has(&self.finalized) && (!after_touch || has(&self.touched));
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while !released() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .map_err(|_| Status::deadline_exceeded("the attempt was never released"))?;
        }
        // Only the first registration of these bytes runs the fence. A
        // verdict-only replay of a registered attempt is not a new admission.
        let mut registered = self.registered.lock().unwrap();
        let generation_fence_admitted = self.capture_fault.is_some() && registered.is_empty();
        let replay = request.fence_verdict_only && registered.contains(&request.backup_attempt_id);
        if !request.fence_verdict_only {
            registered.insert(request.backup_attempt_id.clone());
            if let Some(lost) = &self.lost_ready {
                lost.admitted.get_or_init(|| request.clone());
            }
            if self.replay == Some(Replay::LostReply) && registered.len() == 1 {
                return Err(Status::unavailable("registration reply lost"));
            }
        }
        Ok(
            pplx_space_node_api_client::proto::BeginArtifactBackupResponse {
                local_artifact_id: request.local_artifact_id,
                backup_attempt_id: if replay && self.replay == Some(Replay::WrongAttempt) {
                    uuid::Uuid::now_v7().to_string()
                } else {
                    request.backup_attempt_id
                },
                fence_verdict_only: request.fence_verdict_only
                    && !(replay && self.replay == Some(Replay::Legacy)),
                generation_fence_admitted,
            },
        )
    }
}

impl tonic::server::NamedService for BackupControlPlane {
    const NAME: &'static str = "space.node.api.v1.ClusterApi";
}

impl<B> tower::Service<http::Request<B>> for BackupControlPlane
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
        use pplx_space_node_api_client::proto as api;
        let method = request
            .uri()
            .path()
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_owned();
        let plane = self.clone();
        Box::pin(async move {
            Ok(match method.as_str() {
                "BeginArtifactBackup" => {
                    super::retired_teardown_tests::answer_later(
                        request,
                        move |request: api::BeginArtifactBackupRequest| {
                            plane.clone().begin_artifact_backup(request)
                        },
                    )
                    .await
                }
                "FinalizeArtifactBackup" => {
                    answer(
                        request,
                        move |request: api::FinalizeArtifactBackupRequest| {
                            let replayed = plane.exhausted.get() == Some(&request.backup_attempt_id);
                            // Begin can still report an unfenced replay after the
                            // original attempt disappeared. No finalize can find it.
                            let known = plane
                                .registered
                                .lock()
                                .unwrap()
                                .contains(&request.backup_attempt_id)
                                && !(replayed && plane.replay == Some(Replay::RowGone));
                            super::retired_teardown_tests::record_finalized_backup(&request, known);
                            // Last: a registration held until this finalize
                            // must not land before `known` is read.
                            plane
                                .finalized
                                .lock()
                                .unwrap()
                                .insert(request.backup_attempt_id.clone());
                            if !known {
                                return Err(Status::not_found(format!(
                                    "snapshot {} not found",
                                    request.backup_attempt_id
                                )));
                            }
                            if plane.replay.is_some() {
                                if request.target_state == api::SuspendSnapshotTerminalState::Failed as i32 {
                                    plane.exhausted.get_or_init(|| request.backup_attempt_id.clone());
                                } else if replayed {
                                    return Err(Status::failed_precondition("attempt already failed"));
                                }
                            }
                            if let Some(lost) = &plane.lost_ready
                                && request.target_state == api::SuspendSnapshotTerminalState::Ready as i32
                            {
                                assert_eq!(lost.admitted.get().unwrap().backup_attempt_id, request.backup_attempt_id);
                                lost.committed.store(true, std::sync::atomic::Ordering::SeqCst);
                                return Err(Status::unavailable("READY reply lost"));
                            }
                            Ok(api::FinalizeArtifactBackupResponse::default())
                        },
                    )
                    .await
                }
                "TouchArtifactBackup" => {
                    answer(request, move |request: api::TouchArtifactBackupRequest| {
                        plane
                            .touched
                            .lock()
                            .unwrap()
                            .insert(request.backup_attempt_id);
                        Ok(api::TouchArtifactBackupResponse::default())
                    })
                    .await
                }
                "GetSandboxSnapshotStorageUri" => {
                    answer(
                        request,
                        move |_: api::GetSandboxSnapshotStorageUriRequest| {
                            Ok(api::GetSandboxSnapshotStorageUriResponse {
                                storage_uri: plane.storage_uri()?,
                            })
                        },
                    )
                    .await
                }
                "GetArtifactBackupLocation" => {
                    answer(
                        request,
                        move |request: api::GetArtifactBackupLocationRequest| match request.readiness {
                            None => Err(Status::not_found("no ready backup of the artifact")),
                            Some(query) => {
                                let ready = match &plane.lost_ready {
                                    Some(lost) => lost.visible(&request.sandbox_id)?,
                                    None => plane.ready_artifact,
                                };
                                Ok(api::GetArtifactBackupLocationResponse {
                                    ready: Some(matches!(query.artifact,
                                        Some(api::backup_readiness_query::Artifact::LocalArtifact(pin))
                                        if pin.artifact_kind == crate::proto::ArtifactKind::Full as i32
                                           && ready.is_some_and(|id| pin.local_artifact_id == id.to_string()))),
                                    ..Default::default()
                                })
                            }
                        },
                    )
                    .await
                }
                _ => Status::unimplemented(method).into_http(),
            })
        })
    }
}

/// How the fake vol-mgr's transfers stand when the worker asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transfers {
    /// As vol-mgr refuses new pushes while it hands off.
    Refused,
    Running,
    Completed,
    /// As vol-mgr reports a transfer whose retries ran out during an
    /// object-store outage.
    Failed,
    /// As vol-mgr answers a probe with an error the upload retries past.
    Unreadable,
}

/// Run once, as [`FakeVolumeManager`] accepts the next push.
type OnPush = Box<dyn FnOnce() + Send>;

/// A push [`FakeVolumeManager`] holds unanswered: it reports the push's
/// arrival on `arrived`, and answers it once `release` fires.
struct HeldPush {
    arrived: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

/// A vol-mgr on a test-owned socket that accepts every push and reports every
/// transfer as `Transfers` says, recording the transfer each push it accepted
/// started and each transfer it was asked about.
struct FakeVolumeManager {
    socket: std::path::PathBuf,
    transfers: std::sync::Arc<std::sync::Mutex<Transfers>>,
    accepted: std::sync::Arc<std::sync::Mutex<Vec<JobId>>>,
    polled: std::sync::Arc<std::sync::Mutex<Vec<JobId>>>,
    on_next_push: std::sync::Arc<std::sync::Mutex<Option<OnPush>>>,
    held_push: std::sync::Arc<std::sync::Mutex<Option<HeldPush>>>,
    stop: tokio_util::sync::CancellationToken,
    _dir: tempfile::TempDir,
}

impl FakeVolumeManager {
    fn serve(transfers: Transfers) -> Self {
        use pplx_space_volmgr_client::proto as vol;
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("volume-manager.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let transfers = std::sync::Arc::new(std::sync::Mutex::new(transfers));
        let observed = std::sync::Arc::clone(&transfers);
        let accepted = std::sync::Arc::<std::sync::Mutex<Vec<JobId>>>::default();
        let recorded = std::sync::Arc::clone(&accepted);
        let polled = std::sync::Arc::<std::sync::Mutex<Vec<JobId>>>::default();
        let probed = std::sync::Arc::clone(&polled);
        let on_next_push = std::sync::Arc::<std::sync::Mutex<Option<OnPush>>>::default();
        let hooked = std::sync::Arc::clone(&on_next_push);
        let held_push = std::sync::Arc::<std::sync::Mutex<Option<HeldPush>>>::default();
        let holding = std::sync::Arc::clone(&held_push);
        let rpc = tower::service_fn(move |request: http::Request<tonic::body::Body>| {
            let method = request
                .uri()
                .path()
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_owned();
            let transfers = *observed.lock().unwrap();
            let recorded = std::sync::Arc::clone(&recorded);
            let probed = std::sync::Arc::clone(&probed);
            let hooked = std::sync::Arc::clone(&hooked);
            let held = match method.as_str() {
                "SubmitPushFile" => holding.lock().unwrap().take(),
                _ => None,
            };
            async move {
                if let Some(HeldPush { arrived, release }) = held {
                    arrived.send(()).expect("the test awaits the held push");
                    release.await.expect("the test releases the held push");
                }
                Ok::<_, std::convert::Infallible>(match method.as_str() {
                    "SubmitPushFile" => {
                        answer(request, move |_: vol::PushFileRequest| {
                            if transfers == Transfers::Refused {
                                return Err(Status::unavailable("volume-manager is handing off"));
                            }
                            if let Some(hook) = hooked.lock().unwrap().take() {
                                hook();
                            }
                            let job_id = JobId::new();
                            recorded.lock().unwrap().push(job_id);
                            Ok(vol::SubmitTransferResponse {
                                job_id: job_id.to_string(),
                            })
                        })
                        .await
                    }
                    "SubmitPushBtrfsSend" => {
                        answer(request, move |_: vol::PushBtrfsSendRequest| {
                            let job_id = JobId::new();
                            recorded.lock().unwrap().push(job_id);
                            Ok(vol::SubmitTransferResponse {
                                job_id: job_id.to_string(),
                            })
                        })
                        .await
                    }
                    "GetTransferJob" => {
                        answer(request, move |request: vol::GetTransferJobRequest| {
                            probed.lock().unwrap().push(request.job_id.parse().unwrap());
                            if transfers == Transfers::Unreadable {
                                return Err(Status::internal("transfer record unreadable"));
                            }
                            let (status, error) = match transfers {
                                Transfers::Refused | Transfers::Running | Transfers::Unreadable => {
                                    (vol::TransferJobStatus::Running, None)
                                }
                                Transfers::Completed => (vol::TransferJobStatus::Completed, None),
                                Transfers::Failed => (
                                    vol::TransferJobStatus::Failed,
                                    Some("object store unreachable".to_string()),
                                ),
                            };
                            Ok(vol::GetTransferJobResponse {
                                job: Some(vol::TransferJob {
                                    job_id: request.job_id,
                                    status: status as i32,
                                    bytes_transferred: 18,
                                    error,
                                    ..Default::default()
                                }),
                            })
                        })
                        .await
                    }
                    _ => Status::unimplemented(method).into_http(),
                })
            }
        });
        let stop = tokio_util::sync::CancellationToken::new();
        tokio::spawn(
            tonic::transport::Server::builder().serve_with_incoming_shutdown(
                rpc,
                tokio_stream::wrappers::UnixListenerStream::new(listener),
                stop.clone().cancelled_owned(),
            ),
        );
        Self {
            socket,
            transfers,
            accepted,
            polled,
            on_next_push,
            held_push,
            stop,
            _dir: dir,
        }
    }

    /// Hold the next push unanswered. The first receiver fires once it
    /// arrives; firing the sender answers it.
    fn hold_next_push(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (arrived, arrival) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        *self.held_push.lock().unwrap() = Some(HeldPush {
            arrived,
            release: released,
        });
        (arrival, release)
    }

    fn report(&self, transfers: Transfers) {
        *self.transfers.lock().unwrap() = transfers;
    }

    fn accepted_pushes(&self) -> usize {
        self.accepted.lock().unwrap().len()
    }

    /// The transfers the pushes it accepted started.
    fn started_transfers(&self) -> std::collections::HashSet<JobId> {
        self.accepted.lock().unwrap().iter().copied().collect()
    }

    /// The transfers it was asked about.
    fn polled_transfers(&self) -> std::collections::HashSet<JobId> {
        self.polled.lock().unwrap().iter().copied().collect()
    }

    /// Run `hook` as the next push is accepted, before it is answered.
    fn on_next_push(&self, hook: OnPush) {
        *self.on_next_push.lock().unwrap() = Some(hook);
    }
}

impl Drop for FakeVolumeManager {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// How a node-local suspend's upload stands when the pod's teardown suspend
/// of the suspended sandbox starts, and what the teardown meets after it.
#[derive(Clone, Copy, Debug)]
enum NodeLocalUpload {
    Running,
    /// vol-mgr gave up on its transfer; the teardown's new attempt completes.
    TransferFailed,
    /// vol-mgr gave up on its transfer, and on the teardown's new attempt too.
    TransferFailedTwice,
    /// vol-mgr gave up on its transfer, and on an attempt a backup requested
    /// by artifact id started before the teardown.
    TwoFailedAttempts,
    /// The control plane didn't know the node yet when the node-local suspend
    /// registered, and does by the teardown.
    RegistrationRecovers,
    /// The control plane refused the artifact's registration.
    RegistrationRefused,
}

/// A teardown suspend bound to a sandbox whose node-local suspend handed its
/// artifact to an upload, which the real worker runs against `volume_manager`.
struct NodeLocalSuspended {
    service: SandboxManagerService,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    node_local: JobId,
    cache: tempfile::TempDir,
}

const GENERATION: i64 = 7;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CaptureFault {
    Superseded,
    Lapsed,
    SupersededAgain,
    Unregistered,
    StorageLookup(tonic::Code),
    StorageChanged,
    SupersededOnRetry,
    MissingRecord,
}

impl CaptureFault {
    fn initially_superseded(self) -> bool {
        matches!(
            self,
            Self::Superseded | Self::Lapsed | Self::SupersededAgain
        )
    }
}

fn open_capture_service(
    scratch: &std::path::Path,
    volume: &FakeVolumeManager,
    node: &crate::node_manager_transport::fake::ServedNodeManager,
) -> SandboxManagerService {
    let mut service = SandboxManagerService::new_with_options(
        crate::db::Connection::open_at(scratch.join("sandbox.db")).unwrap(),
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            volume_manager_socket_path: volume.socket.clone(),
            sandbox_runtime_live: Arc::new(|_| true),
            snapshot_upload_retry_backoff_secs: Some(vec![0]),
            ..SandboxManagerServiceOptions::for_test_in(scratch)
        },
    );
    service.drain_retain_paused_capture = true;
    *service.cleanup_executor.dispatch.lock().unwrap() =
        Some(Arc::new(|_, _| Box::pin(async { Ok(()) })));
    service
}

fn due_capture_service(
    scratch: &std::path::Path,
    volume: &FakeVolumeManager,
    state: SandboxState,
) -> (
    SandboxManagerService,
    crate::node_manager_transport::fake::ServedNodeManager,
    SandboxId,
) {
    due_capture_service_on(capture_node(), scratch, volume, state)
}

fn capture_node() -> crate::node_manager_transport::fake::FakeNodeManager {
    use pplx_space_node_mgr_client::proto as node;

    crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("PauseSandbox", |_: node::PauseSandboxRequest| {
            Ok(node::PauseSandboxResponse {})
        })
        .unary("SyncGuest", |_: node::SyncGuestRequest| {
            Ok(node::SyncGuestResponse {})
        })
        .unary(
            "PrepareSandboxArtifactDir",
            |_: node::PrepareSandboxArtifactDirRequest| {
                Ok(node::PrepareSandboxArtifactDirResponse {})
            },
        )
        .unary("CaptureVmState", |request: node::CaptureVmStateRequest| {
            let dir = std::path::PathBuf::from(request.storage.unwrap().directory.unwrap());
            for file in ["memory", "vmstate", "rootfs.ext4"] {
                std::fs::write(dir.join(file), dir.file_name().unwrap().as_encoded_bytes())
                    .unwrap();
            }
            Ok(node::CaptureVmStateResponse {})
        })
}

fn due_capture_service_on(
    node: crate::node_manager_transport::fake::FakeNodeManager,
    scratch: &std::path::Path,
    volume: &FakeVolumeManager,
    state: SandboxState,
) -> (
    SandboxManagerService,
    crate::node_manager_transport::fake::ServedNodeManager,
    SandboxId,
) {
    use crate::service::tests::service_tests::runtime_fields;
    use pplx_space_sandbox_model::ExecutionGeneration;

    let node = node.serve();
    crate::db::create_test_schema_on_disk(&scratch.join("sandbox.db"));
    let service = open_capture_service(scratch, volume, &node);
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    crate::service::reconcile::tests::insert_due_sandbox(
        &service,
        &id,
        state,
        AutoLifecycleIdleAction::Suspend,
        10,
    );
    let execution = ExecutionGeneration::new(GENERATION).unwrap();
    let mut fields = runtime_fields(execution, 7);
    fields.space_api_route_identity.substrate_kind =
        Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
    crate::db::update_runtime_fields(&service.db.lock().unwrap(), sandbox_id, fields).unwrap();
    (service, node, sandbox_id)
}

/// A suspend of a sandbox that was already paused is refused at the first look
/// and leaves it paused, so the refusal says that Resume takes it back. Of a
/// running sandbox, or a paused one whose VM is gone, it does not say that.
#[rstest::rstest]
#[case::paused(SandboxState::Paused, true)]
#[case::running(SandboxState::Started, true)]
#[case::paused_vm_gone(SandboxState::Paused, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_look_refusal_says_resume_only_of_a_paused_vm(
    #[case] state: SandboxState,
    #[case] vm_live: bool,
) {
    use super::retired_teardown_tests::{drain, with_cluster_api};
    use crate::service::activation_support::internal_request;
    use crate::service::auth_lookup::RESUME_HOST_ANSWERS;
    use pplx_space_execution_spec::EmptyDiskSlots;
    use pplx_space_node_mgr_client::proto as node;

    let cluster = with_cluster_api(BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let fake = capture_node().unary("ResumeSandbox", |_: node::ResumeSandboxRequest| {
            Ok(node::ResumeSandboxResponse {})
        });
        let (mut service, node, sandbox) =
            due_capture_service_on(fake, scratch.path(), &volume, state);
        service.config.empty_disk_slots = EmptyDiskSlots::new(2).unwrap();
        service.sandbox_runtime_live = Arc::new(move |_| vm_live);
        let id = sandbox.to_string();
        // No launch recorded the count of this VM.
        crate::db::forget_launched_empty_disk_slots(&service.db_conn().unwrap(), &id).unwrap();

        let refused = service
            .suspend(internal_request(crate::proto::SuspendRequest {
                sandbox_id: id.clone(),
                blocking: true,
                format: 0,
            }))
            .await
            .unwrap_err();
        assert!(
            refused
                .message()
                .contains("cannot read the recorded empty disk slots"),
            "{refused:?}"
        );
        assert!(node.calls().is_empty(), "{:?}", node.calls());
        if state == SandboxState::Paused && vm_live {
            assert_says_resume_first(refused.message());
            assert_says_resume_first(&service.drain_report_reason(&id));
            // The drain's report sealed nothing by itself; the drain did.
            service.activation_seal.unseal(&service.db, 1).unwrap();
            service
                .resume(internal_request(crate::proto::ResumeRequest {
                    sandbox_id: id.clone(),
                    blocking: true,
                    ready_timeout_secs: Some(1),
                    ..Default::default()
                }))
                .await
                .unwrap();
            let row = service.lookup_sandbox(&id).unwrap();
            assert!(
                row.state.is_unowned(SandboxState::Started),
                "{:?}",
                row.state
            );
            assert_eq!(node.calls().last().unwrap(), "ResumeSandbox");
        } else {
            assert!(!refused.message().contains("Resume"), "{refused:?}");
        }
        drain(&service).await;
    });
    RESUME_HOST_ANSWERS.scope((), Box::pin(cluster)).await;
}

/// Restore publishes an unstamped pin. A due idle suspend must be able to
/// confirm that exact backup without a node drain or a local upload job.
#[rstest::rstest]
#[case::ready(true)]
#[case::unconfirmed(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_rechecks_the_backup_of_a_restored_resident(#[case] ready: bool) {
    use super::retired_teardown_tests::{begun_attempts, drain, with_cluster_api};
    let pin: LocalArtifactId = "01939e3e-9001-7000-8000-000000000001".parse().unwrap();
    let plane = BackupControlPlane {
        ready_artifact: ready.then_some(pin),
        ..Default::default()
    };
    with_cluster_api(plane, async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, _node, sandbox) =
            due_capture_service(scratch.path(), &volume, SandboxState::Restoring);
        let id = sandbox.to_string();
        let dir = canonical_suspend_snapshot_dir(&service.cache_root().join(&id));
        crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
            &dir,
            &id,
            pin,
            b"restored",
        );
        let due = service.lookup_sandbox(&id).unwrap().auto_lifecycle_state;
        {
            let db = service.db.lock().unwrap();
            crate::db::publish_restored_suspended_artifact(&db, &id, pin, dir.to_str().unwrap())
                .unwrap();
            crate::service::cleanup_support::require_state_write_from(
                crate::db::update_state_from(&db, &id, &crate::db::edges::RESTORE_BEGIN),
                "activate restored sandbox",
            )
            .unwrap();
            assert!(
                crate::db::mark_restore_succeeded(&db, &id, SandboxState::Started, None).unwrap()
            );
            // Advance past the idle deadline armed by activation.
            crate::db::update_auto_lifecycle_state(&db, &id, &due).unwrap();
        }
        let before = service.lookup_sandbox(&id).unwrap();
        assert_eq!(before.current_local_artifact_id, Some(pin));
        assert_eq!(
            service.automatic_suspend_hold(&before).unwrap(),
            Some(CaptureHold::Unconfirmed)
        );
        let prepared: GuestPreparation = Arc::new(|_| Box::pin(async { Ok(()) }));
        GUEST_PREPARATION
            .scope(prepared, service.run_due_auto_lifecycle(&id))
            .await
            .unwrap();
        let row = service.lookup_sandbox(&id).unwrap();
        assert_eq!(service.activation_seal.status().sealed_generation, None);
        if ready {
            assert!(
                row.state.is_unowned(SandboxState::Suspended),
                "{:?}",
                row.state
            );
            assert_ne!(row.current_local_artifact_id, Some(pin));
            assert!(!begun_attempts().is_empty());
        } else {
            assert!(row.state.is_unowned(SandboxState::Started));
            assert_eq!(row.current_local_artifact_id, Some(pin));
            assert_eq!(std::fs::read(dir.join("memory")).unwrap(), b"restored");
            assert!(begun_attempts().is_empty());
        }
        drain(&service).await;
    })
    .await;
}

/// READY ends the upload without waiting for its local bookkeeping. The
/// writer takes its lease before the executor returns, so after the job ends
/// we can join it and check the exact marker the next writer must observe.
async fn completed_capture(
    service: &SandboxManagerService,
    upload: &JobId,
) -> crate::snapshot_upload::SnapshotUploadJobs {
    use pplx_space_common_jobs::JobStatus;
    let job = ended(service, upload, JobStatus::Completed).await;
    let payload = job
        .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        service.wait_for_state_transitions_drained(),
    )
    .await
    .expect("backup bookkeeping must finish");
    let pin = payload.meta.local_artifact_id.unwrap().to_string();
    let db = service.db.lock().unwrap();
    let evidence = crate::db::read::sandbox_view(&db, &payload.meta.sandbox_id)
        .pinned_artifact()
        .owned_evidence(&pin)
        .unwrap();
    assert_eq!(evidence, Some(("full".to_owned(), pin, true)));
    payload
}

/// Stall both staging calls after registration. The caller and the worker
/// it launches share a controlled clock, but not a cancellation scope.
async fn expire_idle_handoff(
    service: &SandboxManagerService,
    id: &str,
    volume: &FakeVolumeManager,
) {
    use crate::service::write_gate::DrainCompatible;
    use tokio::time::{advance, pause, resume, timeout};

    // Separate sockets distinguish the two submissions of the same attempt.
    let mut caller = service.clone();
    let staging = FakeVolumeManager::serve(Transfers::Completed);
    caller.volume_manager_socket_path = staging.socket.clone();
    let (pushing, release) = staging.hold_next_push();
    let (working, finish) = volume.hold_next_push();
    let admission = Arc::new(tokio::sync::Barrier::new(2));
    let slot = &service.auto_lifecycle.backup_admission_barrier;
    *slot.lock().unwrap() = Some(admission.clone());
    let observer = service.clone();
    let id = id.to_owned();
    let exercise = async move {
        let sandbox = id.clone();
        let idle = tokio::spawn(async move { caller.run_due_auto_lifecycle(&sandbox).await });
        let wait = Duration::from_secs(5);
        timeout(wait, admission.wait()).await.unwrap();
        // Neither phase alone consumes the whole attempt budget.
        pause();
        advance(Duration::from_secs(18)).await;
        resume();
        timeout(wait, admission.wait()).await.unwrap();
        timeout(wait, pushing).await.unwrap().unwrap();
        timeout(wait, working).await.unwrap().unwrap();
        pause();
        advance(Duration::from_secs(13)).await;
        let result = timeout(Duration::from_secs(1), idle).await;
        resume();
        let _ = release.send(());
        let error = result
            .expect("idle still holds the locks during staging")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        drop(observer.auto_lifecycle.wake_lock(&id).try_lock().unwrap());
        drop(
            observer
                .write_gate
                .try_lock(&id, DrainCompatible::IdleSuspend)
                .unwrap(),
        );
        let job = uploads(&observer, &id)
            .into_iter()
            .find(|job| !job.is_terminal())
            .unwrap();
        let now = crate::auto_lifecycle::now_secs();
        observer
            .handle_auto_lifecycle_error(&id, id.parse().unwrap(), &error)
            .await;
        let state = observer.lookup_sandbox(&id).unwrap().auto_lifecycle_state;
        assert_eq!(state.auto_error_streak, 2);
        assert!(state.last_auto_error.unwrap().contains(error.message()));
        // The second failure gets the second suspend backoff, not the
        // ordinary hold deferral or a disarmed idle stage.
        assert!(
            (now + 20..=crate::auto_lifecycle::now_secs() + 20)
                .contains(&state.next_auto_event_at.unwrap())
        );
        finish.send(()).unwrap();
        // Join the writer before dropping its controlled runtime.
        completed_capture(&observer, &job.job_id).await;
    };
    // The environment fixture needs a multi-thread runtime to serve RPCs.
    // Only a current-thread runtime can advance Tokio time.
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(exercise)
    })
    .await
    .unwrap();
    *slot.lock().unwrap() = None;
}

#[derive(Clone, Copy)]
enum IdleRetry {
    Unsealed,
    Sealed,
    Unreadable,
    LookupError,
    Timeout,
}

#[rstest::rstest]
#[case::unsealed(IdleRetry::Unsealed)]
#[case::sealed(IdleRetry::Sealed)]
#[case::unreadable(IdleRetry::Unreadable)]
#[case::lookup_error(IdleRetry::LookupError)]
#[case::timeout(IdleRetry::Timeout)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_retries_its_failed_handoff(#[case] retry: IdleRetry) {
    use super::retired_teardown_tests::{drain, with_cluster_api};
    use pplx_space_common_jobs::JobStatus;
    let fault = match retry {
        IdleRetry::LookupError => CaptureFault::StorageLookup(tonic::Code::Aborted),
        IdleRetry::Timeout => CaptureFault::Lapsed,
        _ => CaptureFault::Unregistered,
    };
    let plane = BackupControlPlane {
        capture_fault: Some((fault, Arc::default())),
        ..Default::default()
    };
    with_cluster_api(plane, async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, node, sandbox) =
            due_capture_service(scratch.path(), &volume, SandboxState::Paused);
        let id = sandbox.to_string();
        // Keep the scheduler's large future off the test harness's stack.
        let error = Box::pin(service.run_due_auto_lifecycle(&id))
            .await
            .unwrap_err();
        service
            .handle_auto_lifecycle_error(&id, sandbox, &error)
            .await;
        let first = only_upload(&service, &id);
        ended(&service, &first.job_id, JobStatus::Failed).await;
        let before = service.lookup_sandbox(&id).unwrap();
        let pin = before.current_local_artifact_id.unwrap();
        let dir = canonical_suspend_snapshot_dir(&service.cache_root().join(&id));
        let bytes = std::fs::read(dir.join("memory")).unwrap();
        assert!(
            before.auto_lifecycle_state.next_auto_event_at.is_some(),
            "retry disarmed"
        );
        assert_eq!(before.auto_lifecycle_state.auto_error_streak, 1);
        let service = if matches!(retry, IdleRetry::Unreadable) {
            drain(&service).await;
            service
                .db
                .lock()
                .unwrap()
                .execute_batch("ALTER TABLE activation_seal RENAME TO activation_seal_hidden")
                .unwrap();
            drop(service);
            let service = open_capture_service(scratch.path(), &volume, &node);
            assert!(service.activation_seal.read_error().is_some());
            let now = crate::auto_lifecycle::now_secs();
            Box::pin(service.run_due_auto_lifecycle(&id)).await.unwrap();
            let held = service.lookup_sandbox(&id).unwrap();
            assert_eq!(only_upload(&service, &id).job_id, first.job_id);
            assert_eq!(held.current_local_artifact_id, Some(pin));
            assert_eq!(held.auto_lifecycle_state, before.auto_lifecycle_state);
            assert!(
                (now + 60..=crate::auto_lifecycle::now_secs() + 60)
                    .contains(&held.next_auto_event_at.unwrap())
            );
            service
                .db
                .lock()
                .unwrap()
                .execute_batch("ALTER TABLE activation_seal_hidden RENAME TO activation_seal")
                .unwrap();
            service.activation_seal.unseal(&service.db, 1).unwrap();
            assert!(service.activation_seal.read_error().is_none());
            service
        } else {
            service
        };
        let run_idle = || Box::pin(service.run_due_auto_lifecycle(&id));
        if matches!(retry, IdleRetry::Sealed | IdleRetry::LookupError) {
            let mut idle = run_idle();
            assert!(futures_util::poll!(&mut idle).is_pending());
            assert!(service.write_gate.artifact_lock_handles(&id) > 0);
            service.activation_seal.seal(&service.db, 1).unwrap();
            let outcome = idle.await;
            if let Err(error) = &outcome {
                service
                    .handle_auto_lifecycle_error(&id, sandbox, error)
                    .await;
            }
            let held = service.lookup_sandbox(&id).unwrap();
            assert_eq!(only_upload(&service, &id).job_id, first.job_id);
            assert_eq!(held.current_local_artifact_id, Some(pin));
            if matches!(retry, IdleRetry::Sealed) {
                assert_eq!(
                    held.auto_lifecycle_state.auto_error_streak, 1,
                    "{outcome:?}"
                );
                outcome.unwrap();
                assert!(held.next_auto_event_at > before.next_auto_event_at);
            } else {
                assert_eq!(outcome.unwrap_err().code(), tonic::Code::Internal);
                assert_eq!(held.auto_lifecycle_state.auto_error_streak, 2);
            }
            service.activation_seal.unseal(&service.db, 1).unwrap();
        }
        if matches!(retry, IdleRetry::Timeout) {
            expire_idle_handoff(&service, &id, &volume).await;
            assert_eq!(
                crate::capture_record::superseded_generation(&dir, pin)
                    .unwrap()
                    .unwrap()
                    .get(),
                GENERATION
            );
        } else {
            run_idle().await.unwrap();
        }
        let jobs = uploads(&service, &id);
        assert_eq!(jobs.len(), 2);
        let retry = jobs.iter().find(|j| j.job_id != first.job_id).unwrap();
        let payload = completed_capture(&service, &retry.job_id).await;
        assert_eq!(payload.meta.local_artifact_id, Some(pin));
        assert_eq!(payload.execution_generation.unwrap().get(), GENERATION);
        assert_eq!(std::fs::read(dir.join("memory")).unwrap(), bytes);
        assert_eq!(
            service
                .lookup_sandbox(&id)
                .unwrap()
                .current_local_artifact_id,
            Some(pin)
        );
        run_idle().await.unwrap();
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.state.is_unowned(SandboxState::Suspended));
        assert_eq!(row.auto_lifecycle_state.next_auto_event_at, None);
        assert_eq!(service.activation_seal.status().sealed_generation, None);
        drain(&service).await;
    })
    .await;
}

/// A deferred capture: its rootfs stays with node-manager as a retained btrfs
/// source, which volume-manager streams. Call from an isolated test process.
async fn retained_capture_node() -> crate::node_manager_transport::fake::FakeNodeManager {
    use pplx_space_node_mgr_client::proto as node;

    crate::btrfs_via_nodemgr::answer_volume_manager_streams(true).await;
    capture_node().unary(
        "BtrfsEncodeRootfsSend",
        |request: node::BtrfsEncodeRootfsSendRequest| {
            assert!(request.defer_send);
            let dir = std::path::PathBuf::from(request.dest_dir.unwrap());
            std::fs::remove_file(dir.join("rootfs.ext4")).unwrap();
            Ok(node::BtrfsEncodeRootfsSendResponse {
                stream_bytes: 0,
                source_id: Some(uuid::Uuid::now_v7().to_string()),
                rootfs_bytes: Some(1),
            })
        },
    )
}

/// A filesystem stall longer than the background deadline must not fail an
/// idle suspend's backup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_suspend_waits_out_a_slow_source_inspection() {
    use super::retired_teardown_tests::{drain, with_cluster_api_suspending_as};
    use pplx_space_node_mgr_client::proto as node;
    with_cluster_api_suspending_as("btrfs-send", BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let slow = retained_capture_node().await.unary_async(
            "BtrfsInspectSendSource",
            |_: node::BtrfsInspectSendSourceRequest| async {
                tokio::time::sleep(Duration::from_millis(2_500)).await;
                Ok(node::BtrfsInspectSendSourceResponse { rootfs_bytes: 1 })
            },
        );
        let (service, node, sandbox) =
            due_capture_service_on(slow, scratch.path(), &volume, SandboxState::Paused);
        let id = sandbox.to_string();
        Box::pin(service.run_due_auto_lifecycle(&id)).await.unwrap();
        assert!(node.calls().iter().any(|c| c == "BtrfsInspectSendSource"));
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.state.is_unowned(SandboxState::Suspended));
        assert_eq!(uploads(&service, &id).len(), 1);
        // The upload runs on the worker: the case waits for its end, within
        // this bound. How it ends is not this case's subject.
        service
            .snapshot_upload_worker
            .wait_for_job(&only_upload(&service, &id).job_id, Duration::from_secs(10))
            .await
            .unwrap();
        drain(&service).await;
    })
    .await;
}

/// An unanswered inspection leaves no upload job behind, so the idle suspend
/// must stay armed and back the sandbox up once node-manager answers. A
/// source node-manager calls unusable still waits for new activity.
#[rstest::rstest]
#[case::fresh_capture(false)]
#[case::retained_capture(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_retries_an_unanswered_source_inspection(#[case] retain: bool) {
    use super::retired_teardown_tests::{drain, with_cluster_api_suspending_as};
    use crate::retained_source::{FakeInspector, RetainedSourceCheck};
    with_cluster_api_suspending_as("btrfs-send", BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, _node, sandbox) = due_capture_service_on(
            retained_capture_node().await,
            scratch.path(),
            &volume,
            SandboxState::Paused,
        );
        let inspector = Arc::new(FakeInspector::new(RetainedSourceCheck::Unavailable {
            reason: "node-manager inspection timed out".to_owned(),
        }));
        let mut service = service.with_retained_source_inspector(inspector.clone());
        service.drain_retain_paused_capture = retain;
        let id = sandbox.to_string();

        let now = crate::auto_lifecycle::now_secs();
        let error = Box::pin(service.run_due_auto_lifecycle(&id))
            .await
            .unwrap_err();
        assert!(error.message().contains("cannot be backed up"), "{error:?}");
        service
            .handle_auto_lifecycle_error(&id, sandbox, &error)
            .await;
        let failed = service.lookup_sandbox(&id).unwrap();
        let pin = failed.current_local_artifact_id.unwrap();
        assert!(failed.state.is_unowned(SandboxState::Paused));
        assert!(uploads(&service, &id).is_empty());
        assert_eq!(failed.auto_lifecycle_state.auto_error_streak, 1);
        assert!(
            (now + 10..=crate::auto_lifecycle::now_secs() + 10)
                .contains(&failed.auto_lifecycle_state.next_auto_event_at.unwrap())
        );

        inspector.answer(RetainedSourceCheck::Present { rootfs_bytes: 1 });
        Box::pin(service.run_due_auto_lifecycle(&id)).await.unwrap();
        let row = service.lookup_sandbox(&id).unwrap();
        let payload = only_upload(&service, &id)
            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
            .unwrap();
        if retain {
            // The held capture itself is backed up before a fresh one.
            assert_eq!(payload.meta.local_artifact_id, Some(pin));
            assert_eq!(payload.execution_generation.unwrap().get(), GENERATION);
            assert!(row.auto_lifecycle_state.next_auto_event_at.is_some());
        } else {
            assert_ne!(payload.meta.local_artifact_id, Some(pin));
            assert!(row.state.is_unowned(SandboxState::Suspended));
        }
        drain(&service).await;
    })
    .await;
}

/// Never answers, and reports when it is asked.
struct SilentInspector(std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>);

#[async_trait::async_trait]
impl crate::retained_source::RetainedSourceInspector for SilentInspector {
    async fn inspect(
        &self,
        _: &crate::retained_source::RetainedSource,
        _: crate::retained_source::InspectionLane,
    ) -> crate::retained_source::RetainedSourceCheck {
        if let Some(asked) = self.0.lock().unwrap().take() {
            asked.send(()).unwrap();
        }
        std::future::pending().await
    }
}

/// A slow lookup can leave an inspection less than its own deadline. Running
/// out of time still retries, unless the upload job was already stored.
#[rstest::rstest]
#[case::inspecting(false)]
#[case::submitted(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_retries_a_handoff_timeout_that_submitted_nothing(#[case] submitted: bool) {
    use super::retired_teardown_tests::{drain, with_cluster_api_suspending_as};
    use tokio::time::{advance, pause, resume, timeout};
    let exercise = async move {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (mut service, _node, sandbox) = due_capture_service_on(
            retained_capture_node().await,
            scratch.path(),
            &volume,
            SandboxState::Paused,
        );
        service.drain_retain_paused_capture = false;
        let id = sandbox.to_string();
        // The caller's own socket tells its staging from the worker's.
        let mut caller = service.clone();
        let staging = FakeVolumeManager::serve(Transfers::Completed);
        caller.volume_manager_socket_path = staging.socket.clone();
        let (pushing, _release) = staging.hold_next_push();
        let stalled = if submitted {
            caller = caller.with_retained_source_inspector(Arc::new(
                crate::retained_source::FakeInspector::new(
                    crate::retained_source::RetainedSourceCheck::Present { rootfs_bytes: 1 },
                ),
            ));
            pushing
        } else {
            let (asked, inspecting) = tokio::sync::oneshot::channel();
            caller = caller.with_retained_source_inspector(Arc::new(SilentInspector(
                std::sync::Mutex::new(Some(asked)),
            )));
            inspecting
        };
        let suspending = id.clone();
        let idle = tokio::spawn(async move { caller.run_due_auto_lifecycle(&suspending).await });
        let wait = Duration::from_secs(5);
        timeout(wait, stalled).await.unwrap().unwrap();
        pause();
        advance(Duration::from_secs(31)).await;
        resume();
        let error = timeout(wait, idle).await.unwrap().unwrap().unwrap_err();
        assert!(error.message().contains("timed out"), "{error:?}");
        service
            .handle_auto_lifecycle_error(&id, sandbox, &error)
            .await;
        assert_eq!(uploads(&service, &id).len(), usize::from(submitted));
        let state = service.lookup_sandbox(&id).unwrap().auto_lifecycle_state;
        assert_eq!(state.next_auto_event_at.is_none(), submitted);
        drain(&service).await;
    };
    with_cluster_api_suspending_as("btrfs-send", BackupControlPlane::default(), async || {
        // Only a current-thread runtime can advance Tokio time.
        tokio::task::spawn_blocking(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(exercise);
        })
        .await
        .unwrap();
    })
    .await;
}

/// Jobs are pruned, so a missing one proves nothing about an old capture.
#[test]
fn a_missing_upload_job_is_evidence_only_while_jobs_are_kept() {
    use super::artifact_backup::upload_jobs_kept_since_capture;
    let artifact = LocalArtifactId::new();
    let captured = crate::sandbox_eviction::uuid_v7_epoch_secs(artifact.as_uuid()).unwrap();
    let kept = crate::db::jobs::COMPLETED_JOB_RETENTION.as_secs();
    assert!(upload_jobs_kept_since_capture(
        artifact,
        captured + kept - 1
    ));
    assert!(!upload_jobs_kept_since_capture(artifact, captured + kept));
    let undated = LocalArtifactId::from_uuid(uuid::Uuid::nil());
    assert!(!upload_jobs_kept_since_capture(undated, captured));
}

/// Node-manager's verdict against a source is final for these bytes, so a
/// retry would only take another capture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_does_not_retry_an_unusable_source() {
    use super::retired_teardown_tests::{drain, with_cluster_api_suspending_as};
    use crate::retained_source::{FakeInspector, RetainedSourceCheck};
    with_cluster_api_suspending_as("btrfs-send", BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, _node, sandbox) = due_capture_service_on(
            retained_capture_node().await,
            scratch.path(),
            &volume,
            SandboxState::Paused,
        );
        let mut service = service.with_retained_source_inspector(Arc::new(FakeInspector::new(
            RetainedSourceCheck::Invalid {
                reason: "lineage changed".to_owned(),
            },
        )));
        service.drain_retain_paused_capture = false;
        let id = sandbox.to_string();
        let error = Box::pin(service.run_due_auto_lifecycle(&id))
            .await
            .unwrap_err();
        service
            .handle_auto_lifecycle_error(&id, sandbox, &error)
            .await;
        let state = service.lookup_sandbox(&id).unwrap().auto_lifecycle_state;
        assert_eq!(state.next_auto_event_at, None);
        assert!(state.last_auto_error.unwrap().contains("lineage changed"));
        drain(&service).await;
    })
    .await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Replay {
    StagingFailed,
    LostReply,
    WrongAttempt,
    Legacy,
    RowGone,
}

/// A lapsed refusal admits a new registration. Its reply or staging can
/// still fail before either writer persists a transfer handle.
#[rstest::rstest]
#[case::staging(Replay::StagingFailed)]
#[case::lost_reply(Replay::LostReply)]
#[case::wrong_attempt(Replay::WrongAttempt)]
#[case::legacy(Replay::Legacy)]
#[case::missing_attempt(Replay::RowGone)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registered_attempt_without_transfers_can_retry_after_a_lapsed_refusal(
    #[case] replay: Replay,
) {
    use super::retired_teardown_tests::{drain, finalized_backups, with_cluster_api};
    use pplx_space_common_jobs::JobStatus;
    use pplx_space_node_api_client::proto::SuspendSnapshotTerminalState;
    let plane = BackupControlPlane {
        capture_fault: Some((CaptureFault::Lapsed, Arc::default())),
        replay: Some(replay),
        ..Default::default()
    };
    with_cluster_api(plane, async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Refused);
        let (service, node, sandbox) =
            due_capture_service(scratch.path(), &volume, SandboxState::Paused);
        let id = sandbox.to_string();
        service.refuse_first_drain_suspend(&id).await;
        let first = only_upload(&service, &id);
        ended(&service, &first.job_id, JobStatus::Failed).await;
        let pin = service
            .lookup_sandbox(&id)
            .unwrap()
            .current_local_artifact_id
            .unwrap();
        let dir = canonical_suspend_snapshot_dir(&service.cache_root().join(&id));
        let memory = std::fs::read(dir.join("memory")).unwrap();
        let generation = pplx_space_sandbox_model::ExecutionGeneration::new(GENERATION).unwrap();
        assert_eq!(
            crate::capture_record::superseded_generation(&dir, pin).unwrap(),
            Some(generation)
        );
        service.run_retained_upload_pass().await;
        let second = uploads(&service, &id)
            .into_iter()
            .find(|j| j.job_id != first.job_id)
            .unwrap();
        let failed = ended(&service, &second.job_id, JobStatus::Failed).await;
        assert_eq!(failed.attempts, failed.max_attempts);
        assert_eq!(failed.failure, Some(crate::db::jobs::JobFailure::Retriable));
        let payload = failed
            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
            .unwrap();
        assert!(payload.job_ids.is_empty());
        // The failed row is visible before the executor finishes reporting
        // the exhausted attempt. Let that owner finish before the restart.
        assert!(
            service
                .snapshot_upload_worker
                .yield_for_restart(Duration::from_secs(5))
                .await
        );
        let initial = finalized_backups();
        let failed_state = SuspendSnapshotTerminalState::Failed as i32;
        assert!(
            initial
                .iter()
                .any(|f| f.backup_attempt_id == payload.snapshot_id
                    && f.registered
                    && f.target_state == failed_state
                    && f.failure_reason.is_some())
        );
        // Confirming the same attempt after restart must not overwrite
        // the worker's diagnostic.
        let assert_confirmation = || {
            let calls = finalized_backups();
            let confirmation = calls.get(initial.len()).expect("replayed finalization");
            assert_eq!(confirmation.backup_attempt_id, payload.snapshot_id);
            assert_eq!(confirmation.target_state, failed_state);
            assert_eq!(confirmation.failure_reason, None);
            assert_eq!(confirmation.registered, replay != Replay::RowGone);
        };
        assert_eq!(volume.accepted_pushes(), 0);
        // Reopen the persisted job and seal without any process-local
        // record of which Begin calls reached the control plane.
        drain(&service).await;
        drop(service);
        let service = open_capture_service(scratch.path(), &volume, &node);
        assert_eq!(service.activation_seal.status().sealed_generation, Some(1));
        volume.report(Transfers::Completed);
        service.run_retained_upload_pass().await;
        let jobs = uploads(&service, &id);
        if !matches!(replay, Replay::StagingFailed | Replay::LostReply) {
            if replay == Replay::RowGone {
                assert_confirmation();
            }
            assert_eq!(jobs.len(), 2);
            assert_eq!(volume.accepted_pushes(), 0);
            assert_eq!(
                service
                    .lookup_sandbox(&id)
                    .unwrap()
                    .current_local_artifact_id,
                Some(pin)
            );
            assert_eq!(std::fs::read(dir.join("memory")).unwrap(), memory);
            drain(&service).await;
            return;
        }
        assert_eq!(
            jobs.len(),
            3,
            "a registered attempt is not a new fence refusal"
        );
        let retry = jobs
            .iter()
            .find(|j| j.job_id != first.job_id && j.job_id != second.job_id)
            .unwrap();
        let payload = completed_capture(&service, &retry.job_id).await;
        assert_confirmation();
        assert_eq!(payload.meta.local_artifact_id, Some(pin));
        assert_eq!(payload.execution_generation, Some(generation));
        assert_eq!(std::fs::read(dir.join("memory")).unwrap(), memory);
        assert_eq!(
            crate::capture_record::superseded_generation(&dir, pin).unwrap(),
            Some(generation)
        );
        service.assert_drain_would_suspend();
        drain(&service).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_capture_recovers_a_lost_ready_reply_without_a_destination() {
    use super::retired_teardown_tests::{
        begun_attempts, drain, finalized_backups, with_cluster_api,
    };
    use pplx_space_common_jobs::JobStatus;
    use pplx_space_node_api_client::proto::SuspendSnapshotTerminalState;
    let plane = BackupControlPlane {
        capture_fault: Some((CaptureFault::Lapsed, Arc::default())),
        lost_ready: Some(Arc::default()),
        ..Default::default()
    };
    with_cluster_api(plane, async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, _node, sandbox) =
            due_capture_service(scratch.path(), &volume, SandboxState::Paused);
        let id = sandbox.to_string();
        service.refuse_first_drain_suspend(&id).await;
        let first = only_upload(&service, &id);
        ended(&service, &first.job_id, JobStatus::Failed).await;
        let row = service.lookup_sandbox(&id).unwrap();
        let pin = row.current_local_artifact_id.unwrap();
        let dir = canonical_suspend_snapshot_dir(&service.cache_root().join(&id));
        let bytes = std::fs::read(dir.join("memory")).unwrap();
        service.run_retained_upload_pass().await;
        let retry = uploads(&service, &id)
            .into_iter()
            .find(|j| j.job_id != first.job_id)
            .unwrap();
        let failed = ended(&service, &retry.job_id, JobStatus::Failed).await;
        let payload = failed
            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
            .unwrap();
        assert_eq!(payload.meta.local_artifact_id, Some(pin));
        assert_eq!(payload.execution_generation.unwrap().get(), GENERATION);
        assert!(finalized_backups().iter().any(|f| f.registered
            && f.backup_attempt_id == payload.snapshot_id
            && f.target_state == SuspendSnapshotTerminalState::Ready as i32
            && f.suspend_uncommitted));
        let attempts = begun_attempts();
        let pushes = volume.accepted_pushes();
        assert!(pushes > 0);
        let held = || {
            assert_eq!(
                service.automatic_suspend_hold(&row).unwrap(),
                Some(CaptureHold::Superseded)
            )
        };
        held();
        // Unreadable, then another artifact's READY: neither is proof.
        service.run_retained_upload_pass().await;
        held();
        service.run_retained_upload_pass().await;
        held();
        service.run_retained_upload_pass().await;
        service.assert_drain_would_suspend();
        assert_eq!(begun_attempts(), attempts);
        assert_eq!(volume.accepted_pushes(), pushes);
        assert_eq!(uploads(&service, &id).len(), 2);
        assert_eq!(
            service
                .lookup_sandbox(&id)
                .unwrap()
                .current_local_artifact_id,
            Some(pin)
        );
        assert_eq!(std::fs::read(dir.join("memory")).unwrap(), bytes);
        assert_eq!(
            crate::capture_record::superseded_generation(&dir, pin).unwrap(),
            payload.execution_generation
        );
        drain(&service).await;
    })
    .await;
}

async fn wait_for_teardown_driver(service: &SandboxManagerService, sandbox: SandboxId) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while service.teardown_suspend_drivers.contains_key(&sandbox) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the driver must settle");
}

/// A full set of blocked residents must not monopolize every resumer pass.
/// The skipped teardown can be new, or already waiting out an older retry.
#[rstest::rstest]
#[case::suspending(false)]
#[case::backed_resident(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_resumer_rotates_past_blocked_residents(#[case] backed_resident: bool) {
    use super::retired_teardown_tests::{drain, with_cluster_api};
    use crate::db::test_fixtures::aged::teardown_suspend_backoff_expired;
    use crate::service::tests::service_tests::{insert_platform_owned_sandbox, runtime_fields};
    use pplx_space_sandbox_model::ExecutionGeneration;

    with_cluster_api(BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, _node, later) =
            due_capture_service(scratch.path(), &volume, SandboxState::Paused);
        let generation = ExecutionGeneration::new(GENERATION).unwrap();
        let id = later.to_string();
        let mut blocked = Vec::new();
        let mut held = Vec::new();
        let (original, job) = {
            let db = service.db.lock().unwrap();
            let stage = |sandbox: SandboxId, resident: bool| {
                let id = sandbox.to_string();
                let dir = canonical_suspend_snapshot_dir(&service.cache_root().join(&id));
                let pin = LocalArtifactId::new();
                let path = dir.to_str().unwrap();
                crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
                    &dir,
                    &id,
                    pin,
                    b"original",
                );
                if resident {
                    let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
                    assert!(crate::db::begin_suspend(&db, &id, pin).unwrap());
                    assert!(
                        crate::db::rollback_published_suspend_to_paused(&db, &row, pin, path)
                            .unwrap()
                    );
                    crate::db::begin_teardown_suspend_operation(&db, &id, generation).unwrap();
                } else {
                    crate::db::begin_teardown_suspend(&db, &id, generation, pin).unwrap();
                    crate::db::stage_teardown_suspend_artifact(&db, &id, generation, pin, path)
                        .unwrap();
                }
                let operation = crate::db::latest_teardown_suspend_operation(&db, &id)
                    .unwrap()
                    .unwrap();
                (pin, operation)
            };
            for slot in 1..=4 {
                let early = format!("00000000-0000-7000-8000-{slot:012x}");
                let sandbox = early.parse().unwrap();
                insert_platform_owned_sandbox(&db, &early, SandboxState::Paused, None);
                let mut fields = runtime_fields(generation, slot);
                fields.space_api_route_identity.substrate_kind =
                    Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
                crate::db::update_runtime_fields(&db, sandbox, fields).unwrap();
                held.push(stage(sandbox, true));
                blocked.push(sandbox);
            }
            let (pin, job) = stage(later, backed_resident);
            if backed_resident {
                crate::db::defer_teardown_suspend_retry(&db, &id, generation, "waiting for backup")
                    .unwrap();
                teardown_suspend_backoff_expired(&db, &id, 60);
                crate::db::mark_local_artifact_backup_completed(&db, &pin.to_string()).unwrap();
            }
            (pin, job)
        };

        // Hold every wake lock through admission so no fast failure frees a
        // permit while the same scan is still walking the rows.
        let pass = async || {
            let mut guards = Vec::new();
            for sandbox in blocked.iter().chain([&later]) {
                guards.push(
                    service
                        .auto_lifecycle
                        .wake_lock(&sandbox.to_string())
                        .lock_owned()
                        .await,
                );
            }
            let admitted = service.resume_teardown_suspend_drivers();
            drop(guards);
            for sandbox in &admitted {
                wait_for_teardown_driver(&service, *sandbox).await;
            }
            admitted
        };
        assert_eq!(pass().await, blocked);
        {
            let db = service.db.lock().unwrap();
            for sandbox in &blocked {
                let early = sandbox.to_string();
                assert!(!crate::db::teardown_suspend_retry_due(&db, &early, generation).unwrap());
                teardown_suspend_backoff_expired(&db, &early, 1);
                assert!(crate::db::teardown_suspend_retry_due(&db, &early, generation).unwrap());
            }
        }
        let second = pass().await;
        assert_eq!(second.first(), Some(&later), "second admission: {second:?}");
        let upload = only_upload(&service, &id)
            .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
            .unwrap();
        assert_eq!(upload.execution_generation, Some(generation));
        {
            let db = service.db.lock().unwrap();
            let status = crate::db::teardown_suspend_status(&db, &id)
                .unwrap()
                .unwrap();
            assert!(status.is_durable_for(generation), "{status:?}");
            assert_eq!(status.operation.unwrap().job_id, job.job_id);
            let published = status.artifact.unwrap().local_artifact_id;
            assert_eq!(upload.meta.local_artifact_id, Some(published));
            assert_eq!(published == original, !backed_resident);
            for (sandbox, (pin, operation)) in blocked.iter().zip(held) {
                let status = crate::db::teardown_suspend_status(&db, &sandbox.to_string())
                    .unwrap()
                    .unwrap();
                assert!(status.state.is_unowned(SandboxState::Paused));
                assert_eq!(status.artifact.unwrap().local_artifact_id, pin);
                assert_eq!(status.operation, Some(operation));
                assert!(!status.backup_completed);
            }
        }
        drain(&service).await;
    })
    .await;
}

/// The shim's generation-owned driver waits on the same locks as the
/// publisher. It must not capture again until the original pin is backed.
/// After restart the shim is gone: only the resumer can finish the job.
#[rstest::rstest]
#[case::refused(CaptureFault::Superseded, false)]
#[case::lapsed(CaptureFault::Lapsed, false)]
#[case::resumed(CaptureFault::Superseded, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_teardown_keeps_a_refused_capture(
    #[case] fault: CaptureFault,
    #[case] resumed: bool,
) {
    use super::retired_teardown_tests::{begun_attempts, drain, with_cluster_api};
    use crate::service::activation_support::internal_request;
    use crate::service::tests::service_tests::prepare_teardown_suspend_request;
    use pplx_space_common_jobs::JobStatus;
    let plane = BackupControlPlane {
        capture_fault: Some((fault, Arc::default())),
        ..Default::default()
    };
    with_cluster_api(plane, async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, node, sandbox) =
            due_capture_service(scratch.path(), &volume, SandboxState::Paused);
        let id = sandbox.to_string();
        service.refuse_first_drain_suspend(&id).await;
        let first = only_upload(&service, &id);
        ended(&service, &first.job_id, JobStatus::Failed).await;
        let pin = service
            .lookup_sandbox(&id)
            .unwrap()
            .current_local_artifact_id
            .unwrap();
        let generation = pplx_space_sandbox_model::ExecutionGeneration::new(GENERATION).unwrap();
        let dir = canonical_suspend_snapshot_dir(&service.cache_root().join(&id));
        let memory = std::fs::read(dir.join("memory")).unwrap();
        let attempts = begun_attempts();
        if resumed {
            service.activation_seal.unseal(&service.db, 1).unwrap();
            let policy = service.lookup_sandbox(&id).unwrap().auto_lifecycle;
            let db = service.db.lock().unwrap();
            assert!(
                crate::db::begin_resident_resume_with_policy(&db, &id, Some(generation), &policy)
                    .unwrap()
            );
            assert!(
                crate::db::restore_resident_resume_state(&db, &id, SandboxState::Started).unwrap()
            );
        }
        assert!(service.resume_teardown_suspend_drivers().is_empty());
        crate::db::claim_teardown_suspend_operation(&service.db.lock().unwrap(), &id, generation)
            .unwrap();
        assert!(service.resume_teardown_suspend_drivers().is_empty());
        let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        let response = service
            .prepare_teardown_suspend(internal_request(prepare_teardown_suspend_request(
                id.clone(),
                GENERATION,
                TeardownSuspendAction::BeginOrJoin,
            )))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.outcome(), TeardownSuspendOutcome::Pending);
        assert!(service.teardown_suspend_drivers.contains_key(&sandbox));
        drop(wake);
        wait_for_teardown_driver(&service, sandbox).await;
        let operation =
            crate::db::latest_teardown_suspend_operation(&service.db.lock().unwrap(), &id)
                .unwrap()
                .unwrap();
        assert_eq!(
            operation.status,
            crate::db::TeardownSuspendOperationStatus::Running
        );
        assert_eq!(operation.execution_generation, generation);
        let held = service.lookup_sandbox(&id).unwrap();
        assert_eq!(
            held.current_local_artifact_id,
            Some(pin),
            "state: {:?}",
            held.state
        );
        assert!(held.state.is_unowned(if resumed {
            SandboxState::Started
        } else {
            SandboxState::Paused
        }));
        assert_eq!(std::fs::read(dir.join("memory")).unwrap(), memory);
        assert_eq!(
            crate::capture_record::superseded_generation(&dir, pin).unwrap(),
            Some(generation)
        );
        if fault == CaptureFault::Lapsed {
            let retry = uploads(&service, &id)
                .into_iter()
                .find(|j| j.job_id != first.job_id)
                .unwrap();
            let payload = completed_capture(&service, &retry.job_id).await;
            assert_eq!(payload.meta.local_artifact_id, Some(pin));
            assert_eq!(payload.execution_generation, Some(generation));
        } else {
            assert_eq!(begun_attempts(), attempts);
        }
        drain(&service).await;
        drop(service);
        let mut service = open_capture_service(scratch.path(), &volume, &node);
        let resident = service.lookup_sandbox(&id).unwrap();
        assert_eq!(resident.state, held.state);
        assert_eq!(
            service.automatic_suspend_hold(&resident).unwrap(),
            (fault == CaptureFault::Superseded).then_some(CaptureHold::Superseded)
        );
        assert!(
            service.resume_teardown_suspend_drivers().is_empty(),
            "backoff"
        );
        crate::db::test_fixtures::aged::teardown_suspend_backoff_expired(
            &service.db.lock().unwrap(),
            &id,
            1,
        );
        service.drain_retain_paused_capture = false;
        assert!(service.resume_teardown_suspend_drivers().is_empty());
        service.drain_retain_paused_capture = true;
        // A dangling pointer to another sandbox's capture cannot make a
        // different paused runtime eligible, even with its own running job.
        {
            use crate::service::tests::service_tests::{
                insert_platform_owned_sandbox, runtime_fields,
            };
            let other = SandboxId::new();
            let db = service.db.lock().unwrap();
            insert_platform_owned_sandbox(&db, &other.to_string(), SandboxState::Paused, None);
            crate::db::update_runtime_fields(&db, other, runtime_fields(generation, 9)).unwrap();
            crate::db::begin_teardown_suspend_operation(&db, &other.to_string(), generation)
                .unwrap();
            crate::db::test_fixtures::corrupt::full_suspend_pin_without_artifact_row(
                &db,
                &other.to_string(),
                &pin.to_string(),
            );
        }
        assert_eq!(service.resume_teardown_suspend_drivers(), vec![sandbox]);
        wait_for_teardown_driver(&service, sandbox).await;
        if fault == CaptureFault::Lapsed {
            let db = service.db.lock().unwrap();
            let status = crate::db::teardown_suspend_status(&db, &id)
                .unwrap()
                .unwrap();
            assert!(status.is_durable_for(generation));
            assert_eq!(status.operation.unwrap().job_id, operation.job_id);
            assert_ne!(status.artifact.unwrap().local_artifact_id, pin);
        } else {
            assert_eq!(begun_attempts(), attempts);
            assert_eq!(std::fs::read(dir.join("memory")).unwrap(), memory);
            // Replace the route after selection, while the driver is queued.
            // The stale pass must not even defer its old job, and the next
            // pass must not admit it for the replacement runtime.
            let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
            {
                let db = service.db.lock().unwrap();
                assert_eq!(
                    crate::db::latest_teardown_suspend_operation(&db, &id).unwrap(),
                    Some(operation)
                );
                crate::db::test_fixtures::aged::teardown_suspend_backoff_expired(&db, &id, 1);
            }
            assert_eq!(service.resume_teardown_suspend_drivers(), vec![sandbox]);
            let next = pplx_space_sandbox_model::ExecutionGeneration::new(GENERATION + 1).unwrap();
            let fields = crate::service::tests::service_tests::runtime_fields(next, 8);
            crate::db::update_runtime_fields(&service.db.lock().unwrap(), sandbox, fields).unwrap();
            drop(wake);
            wait_for_teardown_driver(&service, sandbox).await;
            assert!(
                crate::db::teardown_suspend_retry_due(&service.db.lock().unwrap(), &id, generation)
                    .unwrap()
            );
            assert!(
                service.resume_teardown_suspend_drivers().is_empty(),
                "new runtime"
            );
        }
        drain(&service).await;
    })
    .await;
}

/// A drain can roll back to the same paused state without consuming a due
/// idle stage. The idle writer already waiting on its locks must not replace
/// those bytes, even if the next registration would now be accepted.
#[rstest::rstest]
#[case::superseded(CaptureFault::Superseded)]
#[case::lapsed(CaptureFault::Lapsed)]
#[case::superseded_again(CaptureFault::SupersededAgain)]
#[case::unregistered(CaptureFault::Unregistered)]
#[case::superseded_on_retry(CaptureFault::SupersededOnRetry)]
#[case::missing_record(CaptureFault::MissingRecord)]
#[case::storage_unavailable(CaptureFault::StorageLookup(tonic::Code::Unavailable))]
#[case::storage_row_missing(CaptureFault::StorageLookup(tonic::Code::NotFound))]
#[case::storage_changed(CaptureFault::StorageChanged)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_suspend_queued_behind_refused_drain_keeps_the_original_capture(
    #[case] fault: CaptureFault,
) {
    use super::retired_teardown_tests::{begun_attempts, drain, with_cluster_api};
    use pplx_space_sandbox_model::ExecutionGeneration;

    let plane = BackupControlPlane {
        capture_fault: Some((fault, Arc::default())),
        ..Default::default()
    };
    with_cluster_api(plane, async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let (service, node, sandbox_id) =
            due_capture_service(scratch.path(), &volume, SandboxState::Paused);
        let id = sandbox_id.to_string();
        let execution = ExecutionGeneration::new(GENERATION).unwrap();

        // Queue both writers before the first capture, in wake-lock order.
        let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        let mut first = Box::pin(service.refuse_first_drain_suspend(&id));
        let mut idle = Box::pin(service.run_due_auto_lifecycle(&id));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut idle).is_pending());
        drop(wake);
        let error = first.await;
        let superseded = fault.initially_superseded().then_some(execution);
        assert_eq!(
            super::teardown_suspend::teardown_backup_drive_verdict(&error),
            superseded.map(crate::snapshot_upload_jobs::RegistrationProbe::Superseded),
            "drain: {error:?}, node: {:?}",
            node.calls()
        );
        let before = service.lookup_sandbox(&id).unwrap();
        assert!(before.state.is_unowned(SandboxState::Paused), "{error:?}");
        let pin = before
            .current_local_artifact_id
            .expect("drain published a capture");
        let dir = canonical_suspend_snapshot_dir(&service.cache_root().join(&id));
        let memory = std::fs::read(dir.join("memory")).unwrap();
        let original = only_upload(&service, &id);
        ended(
            &service,
            &original.job_id,
            pplx_space_common_jobs::JobStatus::Failed,
        )
        .await;
        if fault == CaptureFault::MissingRecord {
            std::fs::remove_file(dir.join(crate::capture_record::CAPTURE_RECORD_FILENAME)).unwrap();
        }
        let attempts = begun_attempts();
        assert!(!attempts.is_empty());
        assert!(
            attempts
                .iter()
                .all(|attempt| attempt == &backup_attempt(&original))
        );
        assert_eq!(
            crate::capture_record::superseded_generation(&dir, pin).unwrap(),
            superseded
        );

        let default_bucket = &service.snapshot_upload_config.as_ref().unwrap().bucket;
        if matches!(
            fault,
            CaptureFault::Unregistered
                | CaptureFault::StorageLookup(_)
                | CaptureFault::StorageChanged
        ) {
            let payload = original
                .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                .unwrap();
            assert_eq!(payload.config.bucket, "original-bucket");
            assert_ne!(&payload.config.bucket, default_bucket);
        }
        let result = idle.await;
        if let CaptureFault::StorageLookup(_) = fault {
            // Registration would now succeed. Neither the node default nor
            // the previous override is authorized by a failed lookup.
            service.run_retained_upload_pass().await;
        }
        let after = service.lookup_sandbox(&id).unwrap();
        assert_eq!(
            after.current_local_artifact_id,
            Some(pin),
            "idle: {result:?}; begins: {:?}",
            begun_attempts()
        );
        result.unwrap();
        assert!(after.state.is_unowned(SandboxState::Paused));
        assert_eq!(after.auto_lifecycle_state, before.auto_lifecycle_state);
        assert_eq!(std::fs::read(dir.join("memory")).unwrap(), memory);
        assert_eq!(
            crate::capture_record::superseded_generation(&dir, pin).unwrap(),
            superseded
        );
        assert_eq!(begun_attempts(), attempts);
        assert_eq!(only_upload(&service, &id).job_id, original.job_id);
        assert_eq!(volume.accepted_pushes(), 0);

        if !matches!(
            fault,
            CaptureFault::Superseded | CaptureFault::MissingRecord
        ) {
            service.run_retained_upload_pass().await;
            let jobs = uploads(&service, &id);
            assert_eq!(
                jobs.len(),
                2,
                "the refused attempt needs a fresh, fenced upload"
            );
            let retry = jobs
                .iter()
                .find(|job| job.job_id != original.job_id)
                .unwrap();
            let payload = retry
                .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                .unwrap();
            assert_eq!(payload.meta.local_artifact_id, Some(pin));
            assert_eq!(payload.execution_generation, Some(execution));
            assert!(payload.execution_generation_names_capture);
            assert_ne!(backup_attempt(&original), payload.snapshot_id);
            use pplx_space_common_jobs::JobStatus;
            let refused = matches!(
                fault,
                CaptureFault::SupersededAgain | CaptureFault::SupersededOnRetry
            );
            if refused {
                ended(&service, &retry.job_id, JobStatus::Failed).await;
            } else {
                completed_capture(&service, &retry.job_id).await;
            }
            assert_eq!(
                service
                    .lookup_sandbox(&id)
                    .unwrap()
                    .current_local_artifact_id,
                Some(pin)
            );
            assert_eq!(std::fs::read(dir.join("memory")).unwrap(), memory);
            if !refused {
                let expected = match fault {
                    CaptureFault::StorageLookup(_) => "original-bucket",
                    CaptureFault::StorageChanged => "new-bucket",
                    _ => default_bucket,
                };
                assert_eq!(payload.config.bucket, expected);
                assert!(
                    payload
                        .storage_uri
                        .starts_with(&format!("s3://{expected}/"))
                );
                assert_eq!(
                    crate::capture_record::superseded_generation(&dir, pin).unwrap(),
                    superseded
                );
                assert!(volume.accepted_pushes() > 0);
                assert!(
                    super::retired_teardown_tests::finalized_backups()
                        .iter()
                        .any(|f| f.backup_attempt_id == payload.snapshot_id
                            && f.registered
                            && f.suspend_uncommitted)
                );
                service.assert_drain_would_suspend();
                drain(&service).await;
                return;
            }
            assert_eq!(
                crate::capture_record::superseded_generation(&dir, pin).unwrap(),
                Some(execution)
            );
        }
        let settled = begun_attempts();
        service.assert_drain_retains_capture(&id, pin, 1).await;
        assert_eq!(begun_attempts(), settled);
        if fault != CaptureFault::Superseded {
            drain(&service).await;
            return;
        }
        assert_eq!(service.activation_seal.status().sealed_generation, None);
        let fresh = service
            .suspend(crate::service::activation_support::internal_request(
                SuspendRequest {
                    sandbox_id: id.clone(),
                    blocking: true,
                    format: SuspendSnapshotFormat::Full as i32,
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .published_artifact
            .unwrap();
        assert_ne!(fresh.local_artifact_id, pin.to_string());
        assert_ne!(std::fs::read(dir.join("memory")).unwrap(), memory);
        assert_eq!(uploads(&service, &id).len(), 2);
        assert!(begun_attempts().len() > attempts.len());
        assert!(volume.accepted_pushes() > 0);
        assert!(
            service
                .lookup_sandbox(&id)
                .unwrap()
                .state
                .is_unowned(SandboxState::Suspended)
        );
        drain(&service).await;
    })
    .await;
}

/// A node-local suspend of a paused Kubernetes sandbox, up to the result of
/// handing its published capture to an upload. The real worker runs that
/// upload against `volume_manager`.
struct NodeLocalHandoff {
    service: SandboxManagerService,
    artifact_id: LocalArtifactId,
    snapshot_dir: std::path::PathBuf,
    handoff: Result<SubmitSuspendSnapshotOutcome, Status>,
}

/// Suspend `sandbox_id` up to its backup handoff. The runtime probe reads the
/// scratch run directory, where nothing runs, unless `runtime_live`. Uploads
/// retry after `upload_retry_secs`, or after the production backoff.
async fn node_local_handoff(
    sandbox_id: SandboxId,
    volume_manager: &FakeVolumeManager,
    scratch: &std::path::Path,
    runtime_live: bool,
    upload_retry_secs: Option<u64>,
) -> NodeLocalHandoff {
    use crate::service::tests::service_tests::{insert_test_sandbox, runtime_fields};
    use pplx_space_sandbox_model::ExecutionGeneration;

    let conn = crate::db::test_conn();
    let id = sandbox_id.to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Paused);
    let mut fields = runtime_fields(ExecutionGeneration::new(GENERATION).unwrap(), 7);
    fields.space_api_route_identity.substrate_kind =
        Some(pplx_space_node_model::NodeManagedBy::Kubernetes);
    crate::db::update_runtime_fields(&conn, sandbox_id, fields).unwrap();
    assert!(
        crate::db::begin_suspend(
            &conn,
            &id,
            pplx_space_snapshot_model::LocalArtifactId::new()
        )
        .unwrap()
    );
    let mut options = SandboxManagerServiceOptions {
        volume_manager_socket_path: volume_manager.socket.clone(),
        ..SandboxManagerServiceOptions::for_test_in(scratch)
    };
    if runtime_live {
        options.sandbox_runtime_live = std::sync::Arc::new(|_| true);
    }
    options.snapshot_upload_retry_backoff_secs = upload_retry_secs.map(|secs| vec![secs]);
    let service = SandboxManagerService::new_with_options(conn, options);
    let artifact_id = LocalArtifactId::new();
    let snapshot_dir = crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
        &scratch.join(&id),
    );
    crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
        &snapshot_dir,
        &id,
        artifact_id,
        b"node-local-capture",
    );

    let sandbox = service.lookup_sandbox(&id).unwrap();
    let handoff = service
        .enqueue_node_local_suspend_backup(
            &sandbox,
            artifact_id,
            snapshot_dir.to_str().unwrap(),
            Some(SuspendSnapshotFormat::Full),
            0,
        )
        .await
        .map_err(|error| super::artifact_backup_fence_status(error.to_string()));
    NodeLocalHandoff {
        service,
        artifact_id,
        snapshot_dir,
        handoff,
    }
}

async fn suspended_after_node_local_upload(
    upload: NodeLocalUpload,
    volume_manager: &FakeVolumeManager,
    scratch: &std::path::Path,
) -> NodeLocalSuspended {
    use pplx_space_sandbox_model::ExecutionGeneration;

    let sandbox_id = match upload {
        NodeLocalUpload::RegistrationRefused => SandboxId::from_uuid(REFUSED_SANDBOX),
        NodeLocalUpload::RegistrationRecovers => SandboxId::from_uuid(RECOVERING_SANDBOX),
        _ => SandboxId::new(),
    };
    let id = sandbox_id.to_string();
    let generation = ExecutionGeneration::new(GENERATION).unwrap();
    let NodeLocalHandoff {
        service,
        artifact_id,
        snapshot_dir,
        handoff,
    } = node_local_handoff(sandbox_id, volume_manager, scratch, false, None).await;
    match upload {
        // The refusal would roll a real suspend back when the handoff meets
        // it; one only the worker meets leaves the suspend published, which
        // is what the rest of this setup records.
        NodeLocalUpload::RegistrationRefused | NodeLocalUpload::RegistrationRecovers => {
            handoff.expect_err("the control plane refuses the registration");
        }
        _ => {
            handoff.expect("the handoff stages the upload");
        }
    }
    let node_local = only_upload(&service, &id).job_id;
    {
        let db = service.db.lock().unwrap();
        crate::db::complete_row_intent_cleanup_for_job(
            &db,
            &id,
            CleanupCompletion::MarkSuspended,
            Some((artifact_id, snapshot_dir.to_str().unwrap())),
            None,
            None,
        )
        .unwrap();
        crate::db::bind_suspended_teardown_operation(&db, &id, generation).unwrap();
    }
    NodeLocalSuspended {
        service,
        sandbox_id,
        artifact_id,
        node_local,
        cache: tempfile::tempdir().unwrap(),
    }
}

fn uploads(service: &SandboxManagerService, sandbox_id: &str) -> Vec<pplx_space_common_jobs::Job> {
    let db = service.db.lock().unwrap();
    pplx_space_common_jobs::db::list_jobs(db.raw(), Some(sandbox_id), None, 0)
        .unwrap()
        .into_iter()
        .filter(|job| job.kind == crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND)
        .collect()
}

fn only_upload(service: &SandboxManagerService, sandbox_id: &str) -> pplx_space_common_jobs::Job {
    let mut uploads = uploads(service, sandbox_id);
    assert_eq!(uploads.len(), 1, "the artifact has one upload: {uploads:?}");
    uploads.remove(0)
}

/// Wait for the worker to end `upload` with `status`.
async fn ended(
    service: &SandboxManagerService,
    upload: &JobId,
    status: pplx_space_common_jobs::JobStatus,
) -> pplx_space_common_jobs::Job {
    let job = service
        .snapshot_upload_worker
        .wait_for_job(upload, std::time::Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(job.status, status.as_str(), "{job:?}");
    job
}

/// A pod torn down after a node-local suspend binds its generation to the
/// published artifact. The teardown and a backup requested by artifact id
/// share the node-local suspend's upload while it runs, and a joined driver
/// accepts the poll that completed the generation first. Once that upload has
/// failed, an attempt's failure, such as a transfer vol-mgr gave up on or a
/// registration refused for a node the control plane didn't know yet, gets
/// one new attempt unless two uploads of the artifact have already failed. A
/// registration refused for the artifact itself fails the teardown at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_after_node_local_suspend_shares_its_upload_or_settles_its_failure() {
    use super::retired_teardown_tests::with_cluster_api;

    with_cluster_api(BackupControlPlane::default(), async || {
        type Case = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
        let cases = [
            NodeLocalUpload::Running,
            NodeLocalUpload::TransferFailed,
            NodeLocalUpload::TransferFailedTwice,
            NodeLocalUpload::TwoFailedAttempts,
            NodeLocalUpload::RegistrationRecovers,
            NodeLocalUpload::RegistrationRefused,
        ]
        // Each case's future is large; keep them off the test's stack.
        .map(|upload| Box::pin(teardown_after_node_local_upload(upload)) as Case);
        futures_util::future::join_all(
            cases
                .into_iter()
                .chain([Box::pin(captured_upload_failing_twice()) as Case]),
        )
        .await;
    })
    .await;
}

/// A teardown that captured its own artifact, whose upload vol-mgr gives up
/// on twice. The first failure gets a recovery attempt, so the `suspending`
/// row isn't marked as finished failing until that attempt fails too.
async fn captured_upload_failing_twice() {
    use crate::service::tests::service_tests::insert_stranded_teardown_suspend_sandbox;
    use pplx_space_common_jobs::JobStatus;
    use pplx_space_sandbox_model::ExecutionGeneration;

    let generation = ExecutionGeneration::new(GENERATION).unwrap();
    let volume_manager = FakeVolumeManager::serve(Transfers::Failed);
    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let staged = insert_stranded_teardown_suspend_sandbox(&conn, sandbox_id, generation);
    let snapshot_dir = scratch.path().join("suspend");
    crate::service::suspend_snapshot_publication::write_full_suspend_artifact(
        &snapshot_dir,
        &id,
        staged,
        b"teardown-capture",
    );
    // A retried capture stages the same identity again, at the directory it
    // wrote.
    crate::db::stage_teardown_suspend_artifact(
        &conn,
        &id,
        generation,
        staged,
        snapshot_dir.to_str().unwrap(),
    )
    .unwrap();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            volume_manager_socket_path: volume_manager.socket.clone(),
            ..SandboxManagerServiceOptions::for_test_in(scratch.path())
        },
    );
    let cache = tempfile::tempdir().unwrap();
    let drive = || {
        service.drive_teardown_suspend_in(
            sandbox_id,
            generation,
            SandboxEventTrigger::System,
            cache.path(),
            None,
        )
    };
    let ends = std::time::Duration::from_secs(10);
    let marker = || {
        let db = service.db.lock().unwrap();
        crate::db::get_sandbox(&db, &id)
            .unwrap()
            .unwrap()
            .failure_reason
    };

    tokio::time::timeout(ends, drive())
        .await
        .unwrap()
        .expect_err("vol-mgr gives up on the transfer");
    let first = only_upload(&service, &id);
    assert_eq!(first.status, JobStatus::Failed.as_str());
    assert_eq!(marker(), None, "the recovery attempt is still to come");

    tokio::time::timeout(ends, drive())
        .await
        .unwrap()
        .expect_err("vol-mgr gives up on the recovery attempt too");
    let attempts = uploads(&service, &id);
    assert_eq!(attempts.len(), 2, "one recovery attempt");
    assert!(
        attempts
            .iter()
            .all(|job| job.status == JobStatus::Failed.as_str())
    );
    assert_eq!(
        marker().as_deref(),
        Some(pplx_space_sbx_mgr_client::TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON)
    );
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Suspending)
    );
    super::retired_teardown_tests::drain(&service).await;
}

async fn teardown_after_node_local_upload(upload: NodeLocalUpload) {
    use crate::proto::enqueue_artifact_backup_request::Source;
    use crate::service::activation_support::internal_request;
    use crate::service::tests::service_tests::prepare_teardown_suspend_request;
    use pplx_space_common_jobs::JobStatus;
    use pplx_space_sandbox_model::ExecutionGeneration;

    let generation = ExecutionGeneration::new(GENERATION).unwrap();
    let volume_manager = FakeVolumeManager::serve(match upload {
        NodeLocalUpload::Running
        | NodeLocalUpload::RegistrationRecovers
        | NodeLocalUpload::RegistrationRefused => Transfers::Running,
        NodeLocalUpload::TransferFailed
        | NodeLocalUpload::TransferFailedTwice
        | NodeLocalUpload::TwoFailedAttempts => Transfers::Failed,
    });
    let scratch = tempfile::tempdir().unwrap();
    let NodeLocalSuspended {
        service,
        sandbox_id,
        artifact_id,
        node_local,
        cache,
    } = suspended_after_node_local_upload(upload, &volume_manager, scratch.path()).await;
    let id = sandbox_id.to_string();
    let drive = || {
        service.drive_teardown_suspend_in(
            sandbox_id,
            generation,
            SandboxEventTrigger::System,
            cache.path(),
            None,
        )
    };
    let waiting = std::time::Duration::from_millis(250);
    let ends = std::time::Duration::from_secs(10);

    let durable_upload = match upload {
        NodeLocalUpload::Running => {
            // The driver holds the artifact lock while it waits, so the
            // request comes first.
            let response = service
                .enqueue_artifact_backup(internal_request(
                    crate::proto::EnqueueArtifactBackupRequest {
                        sandbox_id: id.clone(),
                        expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                        source: Some(Source::LocalArtifactId(artifact_id.to_string())),
                    },
                ))
                .await
                .expect("a backup requested by artifact id joins the upload")
                .into_inner();
            let joined = only_upload(&service, &id);
            assert_eq!(joined.job_id, node_local);
            assert_eq!(
                response.backup_attempt_id,
                joined
                    .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                    .unwrap()
                    .snapshot_id
            );
            let mut driver = std::pin::pin!(drive());
            tokio::time::timeout(waiting, &mut driver)
                .await
                .expect_err("the driver waits for the node-local upload");
            assert_eq!(only_upload(&service, &id).job_id, node_local);
            // The worker stamps the artifact before its job completes, and a
            // shim poll in between completes the generation first.
            {
                let db = service.db.lock().unwrap();
                crate::db::mark_local_artifact_backup_completed(&db, &artifact_id.to_string())
                    .unwrap();
            }
            let response = service
                .prepare_teardown_suspend(internal_request(prepare_teardown_suspend_request(
                    id.clone(),
                    generation.get(),
                    crate::proto::TeardownSuspendAction::BeginOrJoin,
                )))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(
                crate::proto::TeardownSuspendOutcome::try_from(response.outcome).unwrap(),
                crate::proto::TeardownSuspendOutcome::Durable
            );
            volume_manager.report(Transfers::Completed);
            tokio::time::timeout(ends, driver)
                .await
                .unwrap()
                .unwrap_or_else(|error| panic!("the joined suspend is durable: {error}"));
            Some(node_local)
        }
        NodeLocalUpload::TransferFailed
        | NodeLocalUpload::TransferFailedTwice
        | NodeLocalUpload::RegistrationRecovers => {
            ended(&service, &node_local, JobStatus::Failed).await;
            let recovers = !matches!(upload, NodeLocalUpload::TransferFailedTwice);
            if recovers {
                volume_manager.report(Transfers::Running);
            }
            let mut driver = std::pin::pin!(drive());
            if recovers {
                tokio::time::timeout(waiting, &mut driver)
                    .await
                    .expect_err("the driver waits for its new attempt");
                volume_manager.report(Transfers::Completed);
            }
            let result = tokio::time::timeout(ends, driver).await.unwrap();
            let retry = uploads(&service, &id)
                .into_iter()
                .find(|job| job.job_id != node_local)
                .expect("a new attempt replaces the failed upload");
            assert_eq!(uploads(&service, &id).len(), 2, "exactly one new attempt");
            match upload {
                NodeLocalUpload::TransferFailed | NodeLocalUpload::RegistrationRecovers => {
                    result
                        .unwrap_or_else(|error| panic!("the retried suspend is durable: {error}"));
                    Some(retry.job_id)
                }
                _ => {
                    result.expect_err("the new attempt fails too");
                    // Two uploads of the artifact have failed now: the next
                    // drive reports the failure rather than uploading again.
                    let error = tokio::time::timeout(ends, drive())
                        .await
                        .expect("the driver must not wait on a dead upload")
                        .expect_err("no further attempt");
                    let retry = ended(&service, &retry.job_id, JobStatus::Failed).await;
                    assert_eq!(Some(error.message()), retry.error.as_deref());
                    assert_eq!(uploads(&service, &id).len(), 2, "no further attempt");
                    None
                }
            }
        }
        NodeLocalUpload::TwoFailedAttempts => {
            ended(&service, &node_local, JobStatus::Failed).await;
            let response = service
                .enqueue_artifact_backup(internal_request(
                    crate::proto::EnqueueArtifactBackupRequest {
                        sandbox_id: id.clone(),
                        expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                        source: Some(Source::LocalArtifactId(artifact_id.to_string())),
                    },
                ))
                .await
                .expect("a backup requested by artifact id starts a new attempt")
                .into_inner();
            let requested = uploads(&service, &id)
                .into_iter()
                .find(|job| job.job_id != node_local)
                .expect("the request starts a new attempt");
            assert_eq!(
                response.backup_attempt_id,
                requested
                    .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                    .unwrap()
                    .snapshot_id
            );
            let requested = ended(&service, &requested.job_id, JobStatus::Failed).await;
            let error = tokio::time::timeout(ends, drive())
                .await
                .expect("the driver must not wait on a dead upload")
                .expect_err("no further attempt");
            assert_eq!(Some(error.message()), requested.error.as_deref());
            assert_eq!(uploads(&service, &id).len(), 2, "no further attempt");
            None
        }
        NodeLocalUpload::RegistrationRefused => {
            let refused = ended(&service, &node_local, JobStatus::Failed).await;
            let error = tokio::time::timeout(ends, drive())
                .await
                .expect("the driver must not wait on a dead upload")
                .expect_err("no new attempt can make the suspend durable");
            assert_eq!(Some(error.message()), refused.error.as_deref());
            assert_eq!(only_upload(&service, &id).job_id, node_local);
            None
        }
    };
    if let Some(durable_upload) = durable_upload {
        ended(&service, &durable_upload, JobStatus::Completed).await;
    }
    {
        let db = service.db.lock().unwrap();
        let status = crate::db::teardown_suspend_status(&db, &id)
            .unwrap()
            .unwrap();
        assert_eq!(
            status.is_durable_for(generation),
            durable_upload.is_some(),
            "{upload:?}"
        );
        if durable_upload.is_some() {
            assert_eq!(
                status.operation.unwrap().published_artifact_id,
                Some(artifact_id)
            );
        }
    }
    super::retired_teardown_tests::drain(&service).await;
}

/// The backup attempt an upload job carries.
fn backup_attempt(job: &pplx_space_common_jobs::Job) -> String {
    job.payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
        .unwrap()
        .snapshot_id
}

/// How a node-local suspend whose backup handoff vol-mgr refused stands when
/// the upload it persisted finalizes.
#[derive(Clone, Copy, Debug)]
enum AfterRefusedHandoff {
    /// Rolled back to `paused` with its runtime live, and still there.
    Paused,
    /// Rolled back to `paused`, then another suspend of it began.
    Resuspends,
    /// Quarantined, because no runtime was live to roll back to.
    Quarantined,
    /// Quarantined over its live runtime, as the failure is when rolling it
    /// back to `paused` fails.
    QuarantinedLive,
}

/// Refuse a node-local suspend's handoff, let `after` happen, and return the
/// backup attempt of the upload that then finalizes.
async fn upload_after_refused_handoff(after: AfterRefusedHandoff) -> String {
    use pplx_space_common_jobs::JobStatus;

    let volume_manager = FakeVolumeManager::serve(Transfers::Refused);
    let scratch = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let runtime_live = !matches!(after, AfterRefusedHandoff::Quarantined);
    let NodeLocalHandoff {
        service, handoff, ..
    } = node_local_handoff(
        sandbox_id,
        &volume_manager,
        scratch.path(),
        runtime_live,
        // The retry must find vol-mgr taking pushes again, which the test
        // arranges within milliseconds of the refusal. An immediate retry
        // could spend every attempt before then; the queue's whole-second
        // granularity makes one second the shortest delay that can't.
        Some(1),
    )
    .await;
    handoff.expect_err("vol-mgr refuses the handoff's pushes");
    // Exercise historical/superseded lifecycle outcomes explicitly. Handoff
    // refusal itself now preserves the publication owner for reconciliation.
    {
        let db = service.db.lock().unwrap();
        match after {
            AfterRefusedHandoff::Paused | AfterRefusedHandoff::Resuspends => {
                assert!(crate::db::rollback_suspending_to_paused(&db, &id).unwrap());
            }
            AfterRefusedHandoff::Quarantined | AfterRefusedHandoff::QuarantinedLive => {
                assert!(
                    crate::db::mark_suspending_quarantined(
                        &db,
                        &id,
                        "synthetic historical failure"
                    )
                    .unwrap()
                );
            }
        }
    }
    let expected = match after {
        AfterRefusedHandoff::Paused => SandboxState::Paused,
        AfterRefusedHandoff::Resuspends => {
            let db = service.db.lock().unwrap();
            assert!(
                crate::db::begin_suspend(
                    &db,
                    &id,
                    pplx_space_snapshot_model::LocalArtifactId::new()
                )
                .unwrap()
            );
            SandboxState::Suspending
        }
        AfterRefusedHandoff::Quarantined | AfterRefusedHandoff::QuarantinedLive => {
            SandboxState::Quarantined
        }
    };

    // vol-mgr takes the pushes again; the upload's retry stages and
    // completes the capture.
    volume_manager.report(Transfers::Completed);
    let upload = only_upload(&service, &id);
    let completed = ended(&service, &upload.job_id, JobStatus::Completed).await;
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(expected)
    );
    super::retired_teardown_tests::drain(&service).await;
    backup_attempt(&completed)
}

/// A node-local suspend whose backup handoff meets a vol-mgr refusing pushes
/// rolls back to `paused` with its runtime resident, while the upload it
/// persisted goes on. When vol-mgr takes the pushes again, that upload
/// finalizes ready and reports the suspend uncommitted, so the control plane
/// doesn't project the row `suspended` over the runtime. It does so whether the
/// sandbox stayed paused or another suspend has begun since, and when the
/// suspend was quarantined instead, with its runtime live or not, since nothing
/// on the node settles a quarantined VM. An upload whose suspend committed
/// finalizes without that report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_of_a_rolled_back_suspend_reports_it_uncommitted() {
    use super::retired_teardown_tests::{FinalizedBackup, finalized_backups, with_cluster_api};
    use pplx_space_common_jobs::JobStatus;

    with_cluster_api(BackupControlPlane::default(), async || {
        let committed = async {
            let scratch = tempfile::tempdir().unwrap();
            let volume_manager = FakeVolumeManager::serve(Transfers::Running);
            let suspended = suspended_after_node_local_upload(
                NodeLocalUpload::Running,
                &volume_manager,
                scratch.path(),
            )
            .await;
            volume_manager.report(Transfers::Completed);
            let completed = ended(
                &suspended.service,
                &suspended.node_local,
                JobStatus::Completed,
            )
            .await;
            super::retired_teardown_tests::drain(&suspended.service).await;
            backup_attempt(&completed)
        };
        // Each refused handoff's upload waits out a retry backoff; run the
        // cases side by side.
        let ((paused, resuspended), (quarantined, quarantined_live), committed) =
            futures_util::future::join3(
                futures_util::future::join(
                    Box::pin(upload_after_refused_handoff(AfterRefusedHandoff::Paused)),
                    Box::pin(upload_after_refused_handoff(
                        AfterRefusedHandoff::Resuspends,
                    )),
                ),
                futures_util::future::join(
                    Box::pin(upload_after_refused_handoff(
                        AfterRefusedHandoff::Quarantined,
                    )),
                    Box::pin(upload_after_refused_handoff(
                        AfterRefusedHandoff::QuarantinedLive,
                    )),
                ),
                Box::pin(committed),
            )
            .await;

        let mut finalized = finalized_backups();
        finalized.sort_by(|a, b| a.backup_attempt_id.cmp(&b.backup_attempt_id));
        let mut expected = [
            (paused, true),
            (resuspended, true),
            (quarantined, true),
            (quarantined_live, true),
            (committed, false),
        ]
        .map(|(backup_attempt_id, suspend_uncommitted)| FinalizedBackup {
            backup_attempt_id,
            target_state: pplx_space_node_api_client::proto::SuspendSnapshotTerminalState::Ready
                as i32,
            failure_reason: None,
            suspend_uncommitted,
            registered: true,
        });
        expected.sort_by(|a, b| a.backup_attempt_id.cmp(&b.backup_attempt_id));
        assert_eq!(finalized, expected);
    })
    .await;
}

/// Wait for `upload`'s first attempt to fail and its retry to be scheduled.
async fn retrying(service: &SandboxManagerService, upload: &JobId) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let job = service
                .snapshot_upload_worker
                .get_job(upload)
                .unwrap()
                .unwrap();
            if job.attempts == 1
                && job.status == pplx_space_common_jobs::JobStatus::Pending.as_str()
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the upload's first attempt fails and retries");
}

/// Publish a newer capture of `sandbox_id` over its canonical snapshot
/// directory, `snapshot_dir`, as a later suspend does, retiring the one there.
fn publish_newer_capture(snapshot_dir: &std::path::Path, sandbox_id: &str) {
    use crate::service::suspend_snapshot_publication as publication;
    let newer = LocalArtifactId::new();
    let staging = publication::suspend_snapshot_staging_dir(snapshot_dir.parent().unwrap(), newer);
    publication::write_full_suspend_artifact(&staging, sandbox_id, newer, b"a-newer-capture");
    publication::publish_suspend_snapshot_dir(
        &staging,
        snapshot_dir,
        newer,
        &crate::retained_source::RetainedSourceVerdicts::default(),
    )
    .unwrap();
}

/// Let `upload`'s scheduled retry run now. The tests that call this schedule
/// retries an hour out, so that a retry runs only once the test has set up
/// what it meets. The worker sleeps out a retry's delay in memory, so it is
/// woken through startup recovery, which spawns every pending job again with
/// the delay left on it.
fn release_retry(service: &SandboxManagerService, upload: &JobId) {
    let changed = crate::db::test_fixtures::aged::pending_job_retry_due(
        &service.db.lock().unwrap(),
        &upload.to_string(),
    );
    assert_eq!(changed, 1, "the upload waits for its retry");
    assert_eq!(
        service.snapshot_upload_worker.recover_and_log("test"),
        [*upload]
    );
}

/// When, against a node-local suspend's upload, a later suspend publishes a
/// newer capture over the sandbox's snapshot directory.
#[derive(Clone, Copy, Debug)]
enum Publication {
    /// Before the upload registered: the control plane was unavailable to the
    /// handoff's registration and the upload's first attempt's.
    BeforeRegistering,
    /// As [`Self::BeforeRegistering`], and another handoff of the upload reads
    /// it before the upload's next attempt ends it, and registers it after
    /// that attempt's finalize found no row.
    BeforeALateHandoffRegisters,
    /// As [`Self::BeforeALateHandoffRegisters`], with the canonical sidecar
    /// gone after that finalize and before the handoff registers.
    BeforeALateHandoffRegistersOverAGoneSidecar,
    /// Before the upload submitted anything: vol-mgr refused the handoff's
    /// pushes and the upload's first attempt.
    BeforePushes,
    /// While the upload's next attempt submits, at its first push.
    AtFirstPush,
    /// After the handoff staged the upload's transfers, once an attempt
    /// polling them failed in a way the upload retries past.
    AfterStaging,
}

/// A suspend whose backup handoff failed rolls back keeping its capture
/// pinned, its upload live, and a later suspend publishes over the sandbox's
/// snapshot directory. An upload that hadn't staged its transfers by then ends
/// for good on its next attempt, its row finalized failed: before it submits
/// anything, it submits nothing more to a vol-mgr that would take every
/// push, and one the publication meets mid-submit doesn't register its
/// pushes, which carry another capture's files. One that never registered
/// doesn't register now, and its finalize finds no row; a handoff that
/// registers it after that finalize still fails, and finalizes the row it
/// registered failed as the attempt would have, from the job's own record of
/// its supersession, even once the directory's sidecar is gone. One whose
/// transfers were already staged keeps their bytes and completes on its next
/// attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_a_later_publication_supersedes_ends_unless_its_transfers_were_staged() {
    use super::retired_teardown_tests::{
        FinalizedBackup, begun_attempts, finalized_backups, with_cluster_api,
    };
    use pplx_space_common_jobs::{JobFailure, JobStatus};
    use pplx_space_node_api_client::proto::SuspendSnapshotTerminalState;

    with_cluster_api(BackupControlPlane::default(), async || {
        let case = async |publication: Publication| {
            let volume_manager = FakeVolumeManager::serve(match publication {
                Publication::BeforeRegistering
                | Publication::BeforeALateHandoffRegisters
                | Publication::BeforeALateHandoffRegistersOverAGoneSidecar
                | Publication::BeforePushes
                | Publication::AtFirstPush => Transfers::Refused,
                Publication::AfterStaging => Transfers::Running,
            });
            let scratch = tempfile::tempdir().unwrap();
            let sandbox_id = match publication {
                Publication::BeforeRegistering => SandboxId::from_uuid(UNAVAILABLE_SANDBOX),
                Publication::BeforeALateHandoffRegisters => {
                    SandboxId::from_uuid(LATE_REGISTERING_SANDBOX)
                }
                Publication::BeforeALateHandoffRegistersOverAGoneSidecar => {
                    SandboxId::from_uuid(TOUCH_RELEASED_SANDBOX)
                }
                _ => SandboxId::new(),
            };
            let id = sandbox_id.to_string();
            let NodeLocalHandoff {
                service,
                snapshot_dir,
                handoff,
                ..
            } = node_local_handoff(
                sandbox_id,
                &volume_manager,
                scratch.path(),
                true,
                Some(3600),
            )
            .await;
            match publication {
                Publication::BeforeRegistering
                | Publication::BeforeALateHandoffRegisters
                | Publication::BeforeALateHandoffRegistersOverAGoneSidecar => {
                    handoff.expect_err("the control plane is unavailable to the registration");
                }
                Publication::BeforePushes | Publication::AtFirstPush => {
                    handoff.expect_err("vol-mgr refuses the handoff's pushes");
                }
                Publication::AfterStaging => {
                    handoff.expect("the handoff stages the upload");
                    volume_manager.report(Transfers::Unreadable);
                }
            }
            assert!(
                crate::db::rollback_suspending_to_paused(&service.db.lock().unwrap(), &id).unwrap()
            );
            let upload = only_upload(&service, &id).job_id;
            retrying(&service, &upload).await;
            let pushed = volume_manager.accepted_pushes();

            match publication {
                Publication::AtFirstPush => {
                    let (snapshot_dir, id) = (snapshot_dir.clone(), id.clone());
                    volume_manager
                        .on_next_push(Box::new(move || publish_newer_capture(&snapshot_dir, &id)));
                }
                Publication::BeforeRegistering
                | Publication::BeforeALateHandoffRegisters
                | Publication::BeforeALateHandoffRegistersOverAGoneSidecar
                | Publication::BeforePushes
                | Publication::AfterStaging => {
                    publish_newer_capture(&snapshot_dir, &id);
                }
            }
            volume_manager.report(Transfers::Completed);
            let attempt = backup_attempt(&only_upload(&service, &id));
            let begun = || {
                begun_attempts()
                    .iter()
                    .filter(|begun| **begun == attempt)
                    .count()
            };
            match publication {
                Publication::BeforeALateHandoffRegisters
                | Publication::BeforeALateHandoffRegistersOverAGoneSidecar => {
                    let (late_handoff, ()) = futures_util::future::join(
                        service.establish_restore_visible_artifact_backup(&upload),
                        async {
                            // The handoff asks to register once it has read
                            // the job, which the attempt then ends.
                            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                                while begun() == UNAVAILABLE_BEGINS {
                                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                                }
                            })
                            .await
                            .expect("the handoff asks to register");
                            release_retry(&service, &upload);
                            if matches!(
                                publication,
                                Publication::BeforeALateHandoffRegistersOverAGoneSidecar
                            ) {
                                // The attempt's finalize finds no row; then
                                // the sidecar goes, and the registration lands.
                                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                                    while !finalized_backups().iter().any(|finalized| {
                                        finalized.backup_attempt_id == attempt
                                            && !finalized.registered
                                    }) {
                                        tokio::time::sleep(std::time::Duration::from_millis(10))
                                            .await;
                                    }
                                })
                                .await
                                .expect("the attempt finalizes its unregistered row");
                                std::fs::remove_file(
                                    snapshot_dir
                                        .join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME),
                                )
                                .unwrap();
                                pplx_space_node_api_client::cluster::connect_from_env()
                                    .await
                                    .unwrap()
                                    .touch_artifact_backup(
                                        pplx_space_node_api_client::proto::TouchArtifactBackupRequest {
                                            backup_attempt_id: attempt.clone(),
                                        },
                                    )
                                    .await
                                    .unwrap();
                            }
                        },
                    )
                    .await;
                    late_handoff.expect_err("the handoff can't stage a superseded upload");
                }
                Publication::BeforeRegistering
                | Publication::BeforePushes
                | Publication::AtFirstPush
                | Publication::AfterStaging => release_retry(&service, &upload),
            }
            let ended = service
                .snapshot_upload_worker
                .wait_for_job(&upload, std::time::Duration::from_secs(10))
                .await
                .unwrap();

            assert_eq!(ended.attempts, 2, "{publication:?}: {ended:?}");
            let marked_superseded = ended
                .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                .unwrap()
                .superseded;
            match publication {
                Publication::BeforeRegistering
                | Publication::BeforeALateHandoffRegisters
                | Publication::BeforeALateHandoffRegistersOverAGoneSidecar
                | Publication::BeforePushes
                | Publication::AtFirstPush => {
                    assert!(marked_superseded, "{publication:?}: {ended:?}");
                    assert_eq!(
                        ended.status,
                        JobStatus::Failed.as_str(),
                        "{publication:?}: {ended:?}"
                    );
                    assert!(
                        matches!(ended.failure, Some(JobFailure::Permanent { .. })),
                        "{publication:?}: {ended:?}"
                    );
                }
                Publication::AfterStaging => {
                    assert!(!marked_superseded, "{publication:?}: {ended:?}");
                    assert_eq!(
                        ended.status,
                        JobStatus::Completed.as_str(),
                        "{publication:?}: {ended:?}"
                    );
                }
            }
            if matches!(
                publication,
                Publication::BeforeRegistering
                    | Publication::BeforeALateHandoffRegisters
                    | Publication::BeforePushes
            ) {
                assert_eq!(volume_manager.accepted_pushes(), pushed);
            }
            match publication {
                Publication::BeforeRegistering => assert_eq!(
                    begun(),
                    UNAVAILABLE_BEGINS,
                    "the superseded upload's retry registers nothing"
                ),
                Publication::BeforeALateHandoffRegisters
                | Publication::BeforeALateHandoffRegistersOverAGoneSidecar => assert_eq!(
                    begun(),
                    UNAVAILABLE_BEGINS + 1,
                    "only the late handoff registers"
                ),
                Publication::BeforePushes
                | Publication::AtFirstPush
                | Publication::AfterStaging => {}
            }
            super::retired_teardown_tests::drain(&service).await;
            (publication, backup_attempt(&ended))
        };
        let ends = futures_util::future::join_all(
            [
                Publication::BeforeRegistering,
                Publication::BeforeALateHandoffRegisters,
                Publication::BeforeALateHandoffRegistersOverAGoneSidecar,
                Publication::BeforePushes,
                Publication::AtFirstPush,
                Publication::AfterStaging,
            ]
            .map(|publication| Box::pin(case(publication))),
        )
        .await;

        let by_attempt = |a: &FinalizedBackup, b: &FinalizedBackup| {
            (&a.backup_attempt_id, a.registered).cmp(&(&b.backup_attempt_id, b.registered))
        };
        let mut finalized = finalized_backups();
        finalized.sort_by(by_attempt);
        let mut expected = ends
            .into_iter()
            .flat_map(|(publication, backup_attempt_id)| {
                let (target_state, failure_reason) = match publication {
                    Publication::BeforeRegistering
                    | Publication::BeforeALateHandoffRegisters
                    | Publication::BeforeALateHandoffRegistersOverAGoneSidecar
                    | Publication::BeforePushes
                    | Publication::AtFirstPush => (
                        SuspendSnapshotTerminalState::Failed,
                        Some(
                            "a later suspend superseded the artifact before its upload finished"
                                .to_owned(),
                        ),
                    ),
                    Publication::AfterStaging => (SuspendSnapshotTerminalState::Ready, None),
                };
                let finalized = |registered| FinalizedBackup {
                    backup_attempt_id: backup_attempt_id.clone(),
                    target_state: target_state as i32,
                    failure_reason: failure_reason.clone(),
                    // The ready backup is of a suspend that rolled back to `paused`.
                    suspend_uncommitted: matches!(publication, Publication::AfterStaging),
                    registered,
                };
                match publication {
                    Publication::BeforeRegistering => vec![finalized(false)],
                    // The attempt's finalize finds no row; the handoff's
                    // finalizes the one it registered, as the attempt's would.
                    Publication::BeforeALateHandoffRegisters
                    | Publication::BeforeALateHandoffRegistersOverAGoneSidecar => {
                        vec![finalized(false), finalized(true)]
                    }
                    Publication::BeforePushes
                    | Publication::AtFirstPush
                    | Publication::AfterStaging => vec![finalized(true)],
                }
            })
            .collect::<Vec<_>>();
        expected.sort_by(by_attempt);
        assert_eq!(finalized, expected);
    })
    .await;
}

/// How a handoff of a node-local suspend's upload, running beside an attempt
/// of the upload, stages its transfers before a later suspend publishes.
#[derive(Clone, Copy, Debug)]
enum ConcurrentHandoff {
    /// While the attempt's first push is in flight, so the attempt meets the
    /// publication once its pushes are submitted.
    WhileTheAttemptPushes,
    /// Before the attempt, which read its payload earlier, checks the
    /// directory ahead of registering.
    BeforeTheAttemptRegisters,
}

/// A handoff can register and submit an upload while an attempt of the upload
/// does. Once the handoff persisted its transfers, a later publication over
/// the snapshot directory doesn't end the upload: the transfers hold the
/// capture's staged bytes, so the attempt polls them and completes ready,
/// whether it meets the publication after its own pushes or before it
/// registers, and nothing finalizes the attempt failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_polls_the_transfers_a_concurrent_handoff_staged_before_a_publication() {
    use super::retired_teardown_tests::{FinalizedBackup, finalized_backups, with_cluster_api};
    use crate::db::jobs::JobExecutor as _;
    use pplx_space_common_jobs::JobStatus;
    use pplx_space_node_api_client::proto::SuspendSnapshotTerminalState;

    with_cluster_api(BackupControlPlane::default(), async || {
        let case = async |concurrent: ConcurrentHandoff| {
            let volume_manager = FakeVolumeManager::serve(Transfers::Refused);
            let scratch = tempfile::tempdir().unwrap();
            let sandbox_id = SandboxId::new();
            let id = sandbox_id.to_string();
            let NodeLocalHandoff {
                service,
                snapshot_dir,
                handoff,
                ..
            } = node_local_handoff(
                sandbox_id,
                &volume_manager,
                scratch.path(),
                true,
                Some(3600),
            )
            .await;
            handoff.expect_err("vol-mgr refuses the first handoff's pushes");
            assert!(
                crate::db::rollback_suspending_to_paused(&service.db.lock().unwrap(), &id).unwrap()
            );
            let upload = only_upload(&service, &id).job_id;
            retrying(&service, &upload).await;
            volume_manager.report(Transfers::Running);
            let unstaged = service
                .snapshot_upload_worker
                .get_job(&upload)
                .unwrap()
                .unwrap();
            let held_push = match concurrent {
                ConcurrentHandoff::WhileTheAttemptPushes => {
                    let (arrived, release) = volume_manager.hold_next_push();
                    release_retry(&service, &upload);
                    tokio::time::timeout(std::time::Duration::from_secs(10), arrived)
                        .await
                        .expect("the attempt pushes")
                        .unwrap();
                    Some(release)
                }
                ConcurrentHandoff::BeforeTheAttemptRegisters => None,
            };

            let staged = service
                .establish_restore_visible_artifact_backup(&upload)
                .await
                .expect("the handoff stages the upload");
            assert!(!staged.job_ids.is_empty());
            publish_newer_capture(&snapshot_dir, &id);
            volume_manager.report(Transfers::Completed);
            let ended = match held_push {
                Some(release) => {
                    release.send(()).unwrap();
                    ended(&service, &upload, JobStatus::Completed).await
                }
                None => {
                    // The worker claims the retry having read the job before
                    // the handoff persisted its transfers.
                    let claimed = pplx_space_common_jobs::db::mark_job_running(
                        service.db.lock().unwrap().raw(),
                        &upload,
                    )
                    .unwrap();
                    assert!(claimed);
                    let executor = crate::snapshot_upload_jobs::tests::executor_for_test(
                        service.db.clone(),
                        std::sync::Arc::clone(&service.drain_state),
                        service.node_manager.clone(),
                        volume_manager.socket.clone(),
                    );
                    executor
                        .execute(&unstaged, tokio_util::sync::CancellationToken::new())
                        .await
                        .expect("the attempt polls the handoff's transfers");
                    service
                        .snapshot_upload_worker
                        .get_job(&upload)
                        .unwrap()
                        .unwrap()
                }
            };
            assert_eq!(
                ended
                    .payload_as::<crate::snapshot_upload::SnapshotUploadJobs>()
                    .unwrap()
                    .job_ids,
                staged.job_ids,
                "{concurrent:?}: the upload keeps the handoff's transfers"
            );
            let staged_transfers: std::collections::HashSet<_> =
                staged.job_ids.iter().copied().collect();
            assert_eq!(
                volume_manager.polled_transfers(),
                staged_transfers,
                "{concurrent:?}: the attempt polls the handoff's transfers, and only those"
            );
            // The attempt's own pushes, which it discards.
            let discarded = volume_manager
                .started_transfers()
                .difference(&staged_transfers)
                .count();
            match concurrent {
                ConcurrentHandoff::WhileTheAttemptPushes => assert!(discarded > 0),
                ConcurrentHandoff::BeforeTheAttemptRegisters => assert_eq!(discarded, 0),
            }
            super::retired_teardown_tests::drain(&service).await;
            backup_attempt(&ended)
        };
        let ends = futures_util::future::join(
            Box::pin(case(ConcurrentHandoff::WhileTheAttemptPushes)),
            Box::pin(case(ConcurrentHandoff::BeforeTheAttemptRegisters)),
        )
        .await;

        let mut finalized = finalized_backups();
        finalized.sort_by(|a, b| a.backup_attempt_id.cmp(&b.backup_attempt_id));
        let mut expected = [ends.0, ends.1].map(|backup_attempt_id| FinalizedBackup {
            backup_attempt_id,
            target_state: SuspendSnapshotTerminalState::Ready as i32,
            failure_reason: None,
            // Of a suspend that rolled back to `paused`.
            suspend_uncommitted: true,
            registered: true,
        });
        expected.sort_by(|a, b| a.backup_attempt_id.cmp(&b.backup_attempt_id));
        assert_eq!(finalized, expected);
    })
    .await;
}

/// A suspend reads the record again for the slot count its snapshot records.
/// One lost since the first look refuses before the capture, where the VM can
/// stay paused. One lost during the capture changes nothing: the count was read
/// before it. Neither is a count of zero.
#[rstest::rstest]
#[case::before_the_capture("SyncGuest", 2, None)]
#[case::during_the_capture("CaptureVmState", 2, Some(2))]
#[case::no_slot_given("SyncGuest", 0, Some(0))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspend_never_records_no_slots_for_a_lost_record(
    #[case] lost_at: &'static str,
    #[case] setting: u8,
    #[case] recorded: Option<u8>,
) {
    use super::retired_teardown_tests::{drain, with_cluster_api};
    use pplx_space_execution_spec::EmptyDiskSlots;
    use pplx_space_node_mgr_client::proto as node;

    with_cluster_api(BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let record = Arc::new(std::sync::OnceLock::<std::path::PathBuf>::new());
        let lose = {
            let record = Arc::clone(&record);
            move |at: &str| {
                if at == lost_at {
                    std::fs::remove_file(record.get().unwrap()).unwrap();
                }
            }
        };
        let lose_at_sync = lose.clone();
        let fake = capture_node()
            .unary("SyncGuest", move |_: node::SyncGuestRequest| {
                lose_at_sync("SyncGuest");
                Ok(node::SyncGuestResponse {})
            })
            .unary(
                "CaptureVmState",
                move |request: node::CaptureVmStateRequest| {
                    let dir = std::path::PathBuf::from(request.storage.unwrap().directory.unwrap());
                    for file in ["memory", "vmstate", "rootfs.ext4"] {
                        std::fs::write(dir.join(file), file).unwrap();
                    }
                    lose("CaptureVmState");
                    Ok(node::CaptureVmStateResponse {})
                },
            );
        let (mut service, node, sandbox) =
            due_capture_service_on(fake, scratch.path(), &volume, SandboxState::Paused);
        service.config.empty_disk_slots = EmptyDiskSlots::new(setting).unwrap();
        let id = sandbox.to_string();
        // Where the node gives slots, no launch recorded the count of the VM.
        if setting > 0 {
            crate::db::forget_launched_empty_disk_slots(&service.db_conn().unwrap(), &id).unwrap();
        }
        let sandbox_dir = service.cache_root().join(&id);
        std::fs::create_dir_all(&sandbox_dir).unwrap();
        let mut metadata = pplx_space_artifact_model::SandboxArtifactMetadata::new(
            sandbox,
            pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
                pplx_space_cpu_arch::Arch::X86_64,
                vec![],
            ),
            "seed".parse().unwrap(),
            None,
        );
        metadata.empty_disk_slots = EmptyDiskSlots::new(2).unwrap();
        std::fs::write(
            sandbox_dir.join("metadata.json"),
            serde_json::to_vec(&metadata).unwrap(),
        )
        .unwrap();
        record.set(sandbox_dir.join("metadata.json")).unwrap();

        let outcome = Box::pin(service.run_due_auto_lifecycle(&id)).await;

        let snapshot = canonical_suspend_snapshot_dir(&sandbox_dir).join("snapshot.json");
        let row = service.lookup_sandbox(&id).unwrap();
        match recorded {
            None => {
                assert!(
                    !node.calls().iter().any(|call| call == "CaptureVmState"),
                    "{outcome:?}: {:?}",
                    node.calls()
                );
                assert!(!snapshot.exists(), "{outcome:?}");
                assert!(
                    row.state.is_unowned(SandboxState::Paused),
                    "{:?}",
                    row.state
                );
            }
            Some(count) => {
                let written: crate::snapshot_upload::SnapshotMeta =
                    serde_json::from_slice(&std::fs::read(&snapshot).unwrap()).unwrap();
                assert_eq!(
                    written.execution.unwrap().empty_disk_slots(),
                    EmptyDiskSlots::new(count).unwrap(),
                    "{outcome:?}"
                );
            }
        }
        drain(&service).await;
    })
    .await;
}

/// A record that is lost before a suspend does not keep a VM whose jail holds
/// no slot file from being suspended, on a node that gives slots too. Slot
/// files there refuse the suspend before the capture. A node that gives no
/// slot, of a VM with none recorded, looks at neither.
#[rstest::rstest]
#[case::no_slot_file(2, &[], true)]
#[case::no_slot_file_and_none_given(0, &[], true)]
#[case::slot_files(2, &["slot_0.img", "slot_1.img"], false)]
#[case::slot_files_and_none_given(0, &["slot_0.img", "slot_1.img"], true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspend_with_a_lost_record_looks_at_the_jail(
    #[case] setting: u8,
    #[case] files: &'static [&'static str],
    #[case] suspended: bool,
) {
    use super::retired_teardown_tests::{drain, with_cluster_api};
    use pplx_space_execution_spec::EmptyDiskSlots;
    use pplx_space_node_mgr_client::proto as node;

    with_cluster_api(BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let fake =
            capture_node().unary("CaptureVmState", |request: node::CaptureVmStateRequest| {
                let dir = std::path::PathBuf::from(request.storage.unwrap().directory.unwrap());
                for file in ["memory", "vmstate", "rootfs.ext4"] {
                    std::fs::write(dir.join(file), file).unwrap();
                }
                Ok(node::CaptureVmStateResponse {})
            });
        let (mut service, node, sandbox) =
            due_capture_service_on(fake, scratch.path(), &volume, SandboxState::Paused);
        service.config.empty_disk_slots = EmptyDiskSlots::new(setting).unwrap();
        let id = sandbox.to_string();
        let sandbox_dir = service.cache_root().join(&id);
        std::fs::create_dir_all(&sandbox_dir).unwrap();
        std::fs::write(sandbox_dir.join("metadata.json"), b"{").unwrap();
        let jail = service.cache_root().join("jails").join(&id);
        std::fs::create_dir_all(&jail).unwrap();
        for file in files {
            std::fs::write(jail.join(file), b"").unwrap();
        }

        let outcome = Box::pin(service.run_due_auto_lifecycle(&id)).await;

        let snapshot = canonical_suspend_snapshot_dir(&sandbox_dir).join("snapshot.json");
        if suspended {
            assert!(outcome.is_ok(), "{outcome:?}");
            let written: crate::snapshot_upload::SnapshotMeta =
                serde_json::from_slice(&std::fs::read(&snapshot).unwrap()).unwrap();
            assert_eq!(
                written.execution.unwrap().empty_disk_slots(),
                EmptyDiskSlots::default(),
                "{outcome:?}"
            );
        } else {
            let refused = format!("{:?}", outcome.unwrap_err());
            assert!(refused.contains(&files.join(", ")), "{refused}");
            assert!(
                !node.calls().iter().any(|call| call == "CaptureVmState"),
                "{:?}",
                node.calls()
            );
            assert!(!snapshot.exists());
            let row = service.lookup_sandbox(&id).unwrap();
            assert!(
                row.state.is_unowned(SandboxState::Paused),
                "{:?}",
                row.state
            );
        }
        drain(&service).await;
    })
    .await;
}

/// A VM whose record is lost and whose jail cannot be looked at has the
/// slots it was launched with, on a node that gives none now too: a suspend
/// records that count. A VM without slots is suspended as before.
#[rstest::rstest]
#[case::a_vm_with_two_slots(Some(2))]
#[case::a_vm_without_slots(Some(0))]
#[case::a_vm_with_no_recorded_count(None)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspend_with_a_lost_record_and_an_unseen_jail_records_the_launched_count(
    #[case] recorded: Option<u8>,
) {
    use super::retired_teardown_tests::{drain, with_cluster_api};
    use pplx_space_execution_spec::EmptyDiskSlots;
    use pplx_space_node_mgr_client::proto as node;

    with_cluster_api(BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let fake =
            capture_node().unary("CaptureVmState", |request: node::CaptureVmStateRequest| {
                let dir = std::path::PathBuf::from(request.storage.unwrap().directory.unwrap());
                for file in ["memory", "vmstate", "rootfs.ext4"] {
                    std::fs::write(dir.join(file), file).unwrap();
                }
                Ok(node::CaptureVmStateResponse {})
            });
        let (service, _node, sandbox) =
            due_capture_service_on(fake, scratch.path(), &volume, SandboxState::Paused);
        assert!(service.config.empty_disk_slots.is_zero());
        let id = sandbox.to_string();
        let launched = EmptyDiskSlots::new(recorded.unwrap_or(0)).unwrap();
        match recorded {
            Some(_) => {
                crate::db::set_launched_empty_disk_slots(&service.db_conn().unwrap(), &id, launched)
            }
            None => crate::db::forget_launched_empty_disk_slots(&service.db_conn().unwrap(), &id),
        }
        .unwrap();
        let sandbox_dir = service.cache_root().join(&id);
        std::fs::create_dir_all(&sandbox_dir).unwrap();
        // A file where the jails' directory belongs fails every look.
        std::fs::write(service.cache_root().join("jails"), b"").unwrap();

        let outcome = Box::pin(service.run_due_auto_lifecycle(&id)).await;

        assert!(outcome.is_ok(), "{outcome:?}");
        let snapshot = canonical_suspend_snapshot_dir(&sandbox_dir).join("snapshot.json");
        let written: crate::snapshot_upload::SnapshotMeta =
            serde_json::from_slice(&std::fs::read(&snapshot).unwrap()).unwrap();
        assert_eq!(
            written.execution.unwrap().empty_disk_slots(),
            launched,
            "{outcome:?}"
        );
        drain(&service).await;
    })
    .await;
}

/// The text says that the sandbox is paused and that Resume takes it back, and
/// says it before the way out that loses its memory.
#[track_caller]
fn assert_says_resume_first(text: &str) {
    let paused = text.find("the sandbox is left paused: Resume brings it back on the same VM");
    let stop = text.find("a stop ends the VM");
    assert!(
        matches!((paused, stop), (Some(paused), Some(stop)) if paused < stop),
        "{text}"
    );
    assert_eq!(text.matches("left paused").count(), 1, "{text}");
    assert!(
        text.contains("on a draining node, cancel the drain first"),
        "{text}"
    );
    assert!(text.contains("a next suspend is refused"), "{text}");
}

/// One due pass as the scheduler runs it: the pass is refused and the refusal
/// recorded.
async fn idle_pass(service: &SandboxManagerService, sandbox: SandboxId) {
    let id = sandbox.to_string();
    let refused = Box::pin(service.run_due_auto_lifecycle(&id))
        .await
        .unwrap_err();
    service
        .handle_auto_lifecycle_error(&id, sandbox, &refused)
        .await;
}

fn idle_suspend_error(service: &SandboxManagerService, id: &str) -> String {
    let row = service.lookup_sandbox(id).unwrap();
    row.auto_lifecycle_state.last_auto_error.unwrap()
}

/// What the pod-end suspend's job keeps of its last failure.
fn teardown_job_error(service: &SandboxManagerService, id: &str) -> String {
    let db = service.db.lock().unwrap();
    db.query_row(
        "SELECT error FROM jobs WHERE kind = 'teardown_suspend' AND subject_id = ?1",
        [id],
        |row| row.get(0),
    )
    .unwrap()
}

/// The record can go between a suspend's two looks, after the pause. The
/// refusal then leaves the sandbox paused, whichever road asked, and Resume
/// takes it back: no node-manager call ends or replaces its VM. The host's
/// net-gateway and guest are stood in for, so this shows neither.
#[rstest::rstest]
#[case::suspend_rpc("rpc")]
#[case::idle_suspend("idle")]
#[case::pod_end_suspend("pod_end")]
#[case::drain("drain")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspend_refused_after_the_pause_leaves_a_sandbox_resume_takes_back(
    #[case] road: &'static str,
) {
    use super::pause_resume::GUEST_PREPARATION;
    use super::retired_teardown_tests::{drain, with_cluster_api};
    use crate::service::activation_support::internal_request;
    use crate::service::auth_lookup::RESUME_HOST_ANSWERS;
    use pplx_space_execution_spec::EmptyDiskSlots;
    use pplx_space_node_mgr_client::proto as node;

    let guest_flushes: super::pause_resume::GuestPreparation =
        Arc::new(|_| Box::pin(async { Ok(()) }));
    let cluster = with_cluster_api(BackupControlPlane::default(), async || {
        let scratch = tempfile::tempdir().unwrap();
        let volume = FakeVolumeManager::serve(Transfers::Completed);
        let record = Arc::new(std::sync::OnceLock::<std::path::PathBuf>::new());
        let fences = Arc::new(std::sync::Mutex::new(Vec::new()));
        let at_pause = (Arc::clone(&record), Arc::clone(&fences));
        let at_resume = Arc::clone(&fences);
        let fake = capture_node()
            .unary("PauseSandbox", move |request: node::PauseSandboxRequest| {
                // The first look passed and the second has not run yet.
                std::fs::remove_file(at_pause.0.get().unwrap()).unwrap();
                at_pause.1.lock().unwrap().push(request.execution_fence);
                Ok(node::PauseSandboxResponse {})
            })
            .unary(
                "ResumeSandbox",
                move |request: node::ResumeSandboxRequest| {
                    at_resume.lock().unwrap().push(request.execution_fence);
                    Ok(node::ResumeSandboxResponse {})
                },
            );
        let (mut service, node, sandbox) =
            due_capture_service_on(fake, scratch.path(), &volume, SandboxState::Started);
        service.config.empty_disk_slots = EmptyDiskSlots::new(2).unwrap();
        let id = sandbox.to_string();
        // No launch recorded the count of this VM.
        crate::db::forget_launched_empty_disk_slots(&service.db_conn().unwrap(), &id).unwrap();
        let sandbox_dir = service.cache_root().join(&id);
        std::fs::create_dir_all(&sandbox_dir).unwrap();
        let mut metadata = pplx_space_artifact_model::SandboxArtifactMetadata::new(
            sandbox,
            pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
                pplx_space_cpu_arch::Arch::X86_64,
                vec![],
            ),
            "seed".parse().unwrap(),
            None,
        );
        metadata.empty_disk_slots = EmptyDiskSlots::new(2).unwrap();
        std::fs::write(
            sandbox_dir.join("metadata.json"),
            serde_json::to_vec(&metadata).unwrap(),
        )
        .unwrap();
        record.set(sandbox_dir.join("metadata.json")).unwrap();
        let suspend = || {
            service.suspend(internal_request(crate::proto::SuspendRequest {
                sandbox_id: id.clone(),
                blocking: true,
                format: 0,
            }))
        };
        let resume = || {
            service.resume(internal_request(crate::proto::ResumeRequest {
                sandbox_id: id.clone(),
                blocking: true,
                ready_timeout_secs: Some(1),
                ..Default::default()
            }))
        };

        let refused = match road {
            "rpc" => Some(suspend().await.unwrap_err()),
            "idle" => {
                idle_pass(&service, sandbox).await;
                None
            }
            "pod_end" => {
                let generation =
                    pplx_space_sandbox_model::ExecutionGeneration::new(GENERATION).unwrap();
                crate::db::begin_teardown_suspend_operation(
                    &service.db.lock().unwrap(),
                    &id,
                    generation,
                )
                .unwrap();
                Some(
                    service
                        .drive_teardown_suspend(sandbox, generation, SandboxEventTrigger::System)
                        .await
                        .unwrap_err(),
                )
            }
            "drain" => Some(service.refuse_first_drain_suspend(&id).await),
            other => panic!("{other}"),
        };
        if let Some(refused) = refused {
            assert!(
                refused
                    .message()
                    .contains("cannot read the recorded empty disk slots"),
                "{refused:?}"
            );
            assert_says_resume_first(refused.message());
        }
        // What a later look shows, of a sandbox that is by now paused: the
        // drain report, and the record a retry writes over the first one.
        match road {
            "idle" => {
                assert_says_resume_first(&idle_suspend_error(&service, &id));
                let db = service.db.lock().unwrap();
                let mut state = crate::db::read::sandbox(&db, &id)
                    .unwrap()
                    .unwrap()
                    .auto_lifecycle_state;
                state.last_auto_error = None;
                state.next_auto_event_at = Some(0);
                crate::db::update_auto_lifecycle_state(&db, &id, &state).unwrap();
                drop(db);
                idle_pass(&service, sandbox).await;
                assert_says_resume_first(&idle_suspend_error(&service, &id));
            }
            "pod_end" => {
                assert_says_resume_first(&teardown_job_error(&service, &id));
                let generation =
                    pplx_space_sandbox_model::ExecutionGeneration::new(GENERATION).unwrap();
                let again = service
                    .drive_teardown_suspend(sandbox, generation, SandboxEventTrigger::System)
                    .await
                    .unwrap_err();
                assert_says_resume_first(again.message());
                assert_says_resume_first(&teardown_job_error(&service, &id));
            }
            "drain" => assert_says_resume_first(&service.drain_report_reason(&id)),
            _ => {}
        }
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(
            row.state.is_unowned(SandboxState::Paused),
            "{:?}",
            row.state
        );
        assert!(
            !node.calls().iter().any(|call| call == "CaptureVmState"),
            "{:?}",
            node.calls()
        );

        // A drain seals the node: no road back until it is cancelled.
        if road == "drain" {
            let sealed = resume().await.unwrap_err();
            assert!(
                sealed
                    .message()
                    .contains(crate::activation_seal::ACTIVATIONS_SEALED_MARKER),
                "{sealed:?}"
            );
            service.activation_seal.unseal(&service.db, 1).unwrap();
        }
        resume().await.unwrap();

        let row = service.lookup_sandbox(&id).unwrap();
        assert!(
            row.state.is_unowned(SandboxState::Started),
            "{:?}",
            row.state
        );
        let calls = node.calls();
        assert_eq!(
            calls,
            [
                "PauseSandbox",
                "SyncGuest",
                "PrepareSandboxArtifactDir",
                "ResumeSandbox"
            ]
        );
        {
            let fences = fences.lock().unwrap();
            assert_eq!(fences.len(), 2, "{calls:?}");
            assert_eq!(fences[0], fences[1], "resume must address the paused VM");
        }

        // The record is still lost: the next suspend stops before the pause.
        let again = suspend().await.unwrap_err();
        assert!(
            again
                .message()
                .contains("cannot read the recorded empty disk slots"),
            "{again:?}"
        );
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(
            row.state.is_unowned(SandboxState::Started),
            "{:?}",
            row.state
        );
        assert_eq!(fences.lock().unwrap().len(), 2);
        drain(&service).await;
    });
    GUEST_PREPARATION
        .scope(
            guest_flushes,
            RESUME_HOST_ANSWERS.scope((), Box::pin(cluster)),
        )
        .await;
}
