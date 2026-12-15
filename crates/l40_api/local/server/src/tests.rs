use super::*;
use pplx_space_local_client::LocalClient;
use tonic::{Request, Response, Status};

#[cfg(target_os = "macos")]
#[tokio::test]
async fn vm_readiness_reconnects_when_the_first_bridge_connection_stalls() {
    use pplx_space_spaced_guest_execution::ExecutionService;

    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("bridge.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let server = tokio::spawn(async move {
        // Keep the first stream open and unanswered, as a booting vsock bridge can.
        let (_stalled, _) = listener.accept().await.unwrap();
        let execution = ExecutionService::with_config(token.clone(), Default::default()).unwrap();
        pplx_space_grpc_server::grpc_server_builder()
            .add_service(execution.process_grpc_service(execution.clone()))
            .serve_with_incoming_shutdown(UnixListenerStream::new(listener), token.cancelled())
            .await
            .unwrap();
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        manager::wait_for_worker_endpoint(LocalRuntime::Libkrun, &socket),
    )
    .await
    .expect("a fresh connection must reach the guest process service");
    shutdown.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn unavailable_runtime_preserves_admitted_create_replays() {
    use pplx_space_public_api::{
        IdempotencyKey, OperationKind, PublicSandboxId, SandboxLifecycleState,
    };
    use sha2::{Digest, Sha256};
    let directory = tempfile::tempdir().unwrap();
    let store = pplx_space_local_store::Store::open(&directory.path().join("local.sqlite"))
        .await
        .unwrap();
    let key = IdempotencyKey::parse_header(b"existing").unwrap();
    let fingerprint: String = Sha256::digest(b"libkrun:linux:local")
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let op = store
        .admit(
            OperationKind::CreateSandbox,
            PublicSandboxId::new(),
            Some(pplx_space_local_store::CreateIntent {
                network: pplx_space_local_store::NetworkIntent::Offline,
                activation_mode: pplx_space_local_store::ActivationMode::ExplicitStart,
                template: "linux:local",
                runtime: "libkrun",
                autostart: true,
            }),
            &key,
            &fingerprint,
        )
        .await
        .unwrap();
    store
        .finish(&op, SandboxLifecycleState::Running, None)
        .await
        .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(1);
    let api = api::LocalApi {
        inventory: Default::default(),
        sender,
        store,
        runtimes: Arc::new(
            runtimes::Runtimes::discover(
                vec![LocalRuntime::Libkrun],
                Some(directory.path().join("absent")),
                directory.path(),
            )
            .await
            .unwrap(),
        ),
        tasks: tokio_util::task::TaskTracker::new(),
        shutdown: CancellationToken::new(),
    };
    let request = proto::CreateSandboxRequest {
        activation_mode: 0,
        autostart: None,
        template: "linux:local".into(),
        runtime: "libkrun".into(),
        idempotency_key: "existing".into(),
    };
    let replay = api
        .create_sandbox(Request::new(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay.operation.unwrap().operation_id, op.id.to_string());
    let error = api
        .create_sandbox(Request::new(proto::CreateSandboxRequest {
            idempotency_key: "new".into(),
            ..request
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

fn deployment() -> (tempfile::TempDir, LocalRunConfig) {
    // macOS pathname sockets have a smaller limit than the usual TMPDIR path.
    let directory = tempfile::Builder::new()
        .prefix("space-local-")
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let socket = UnixSocketPath::parse(directory.path().join("api.sock")).unwrap();
    (directory, LocalRunConfig::new(socket))
}

#[tokio::test]
async fn client_connects_exclusive_owner_shuts_down_and_successor_reuses_deployment() {
    let (_directory, config) = deployment();
    let shutdown = CancellationToken::new();
    let service = BoundLocalService::bind(config.clone(), &shutdown)
        .await
        .unwrap();
    let permissions = tokio::fs::metadata(config.socket.as_path())
        .await
        .unwrap()
        .permissions();
    assert_eq!(permissions.mode() & 0o777, 0o600);
    let task = tokio::spawn(service.serve(api::UnconfiguredLocalApi, shutdown.clone()));

    let client = LocalClient::connect(&config.socket).await.unwrap();
    assert!(client.is_serving().await.unwrap());
    let second = BoundLocalService::bind(config.clone(), &CancellationToken::new()).await;
    assert!(matches!(
        second,
        Err(RunLocalError::Ownership(
            pplx_space_service_mutex::AcquireError::Timeout { .. }
        ))
    ));
    // A rejected second process must not replace the first process's endpoint.
    assert!(
        LocalClient::connect(&config.socket)
            .await
            .unwrap()
            .is_serving()
            .await
            .unwrap()
    );
    drop(client);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!config.socket.as_path().exists());

    // Simulate an unclean exit by dropping a bound instance without serving.
    let abandoned = BoundLocalService::bind(config.clone(), &CancellationToken::new())
        .await
        .unwrap();
    drop(abandoned);
    assert!(config.socket.as_path().exists());
    let shutdown = CancellationToken::new();
    let successor = BoundLocalService::bind(config.clone(), &shutdown)
        .await
        .unwrap();
    let task = tokio::spawn(successor.serve(api::UnconfiguredLocalApi, shutdown.clone()));
    assert!(
        LocalClient::connect(&config.socket)
            .await
            .unwrap()
            .is_serving()
            .await
            .unwrap()
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!config.socket.as_path().exists());
}

#[tokio::test]
async fn distinct_state_directories_cannot_share_an_endpoint_directory() {
    let (endpoint, base) = deployment();
    let (state, _) = deployment();
    let split = base.clone().with_state_directory(Some(state.path().into()));
    let shutdown = CancellationToken::new();
    for (first, other) in [(split.clone(), base.clone()), (base.clone(), split)] {
        let service = BoundLocalService::bind(first, &shutdown).await.unwrap();
        let before = std::fs::symlink_metadata(base.socket.as_path())
            .unwrap()
            .ino();
        assert!(matches!(
            BoundLocalService::bind(other, &shutdown).await,
            Err(RunLocalError::Ownership(
                pplx_space_service_mutex::AcquireError::Timeout { .. }
            ))
        ));
        assert_eq!(
            before,
            std::fs::symlink_metadata(base.socket.as_path())
                .unwrap()
                .ino()
        );
        drop(service);
    }
    assert!(endpoint.path().join("space-local.lock").is_file());
}

#[tokio::test]
async fn leaves_a_live_legacy_listener_alone_and_reclaims_its_stale_path() {
    let (_dir, cfg) = deployment();
    let listener = UnixListener::bind(cfg.socket.as_path()).unwrap();
    let shutdown = CancellationToken::new();
    assert!(matches!(
        BoundLocalService::bind(cfg.clone(), &shutdown).await,
        Err(RunLocalError::SocketInUse(_))
    ));
    drop(listener);
    // Establish the stale-path precondition before testing reclamation. A
    // concurrent fork can briefly hold a listener reference until exec, even
    // with CLOEXEC. While a connection still succeeds, refusing to bind is
    // correct; the service must never unlink a live listener.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match tokio::net::UnixStream::connect(cfg.socket.as_path()).await {
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => break,
                Ok(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(e) => panic!("unexpected error probing legacy listener: {e}"),
            }
        }
    })
    .await
    .expect("legacy socket must become stale without unlinking");
    let _successor = BoundLocalService::bind(cfg, &shutdown).await.unwrap();
}

#[tokio::test]
async fn refuses_public_or_symlinked_deployment_and_preserves_non_socket_files() {
    let (directory, config) = deployment();
    for mode in [0o755, 0o750, 0o707] {
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(mode)).unwrap();
        assert!(matches!(
            BoundLocalService::bind(config.clone(), &CancellationToken::new()).await,
            Err(RunLocalError::PrivateDirectoryRequired)
        ));
    }
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let alias = directory.path().join("alias");
    std::os::unix::fs::symlink(directory.path(), &alias).unwrap();
    let aliased = LocalRunConfig::new(UnixSocketPath::parse(alias.join("api.sock")).unwrap());
    assert!(matches!(
        BoundLocalService::bind(aliased, &CancellationToken::new()).await,
        Err(RunLocalError::PrivateDirectoryRequired)
    ));

    tokio::fs::write(config.socket.as_path(), b"keep this file")
        .await
        .unwrap();
    assert!(matches!(
        BoundLocalService::bind(config.clone(), &CancellationToken::new()).await,
        Err(RunLocalError::Bind(
            BindUnixSocketError::ExistingPathIsNotSocket { .. }
        ))
    ));
    assert_eq!(
        tokio::fs::read(config.socket.as_path()).await.unwrap(),
        b"keep this file"
    );
}

// This fixture implements only command transport. It never spawns a process
// and makes no claim about sandbox lifecycle or confinement.
struct CommandTransport;

#[tonic::async_trait]
impl LocalService for CommandTransport {
    async fn resolve_ssh_endpoint(
        &self,
        _: Request<proto::ResolveSshEndpointRequest>,
    ) -> Result<Response<proto::ResolveSshEndpointResponse>, Status> {
        Err(Status::unimplemented("test transport"))
    }
    async fn create_sandbox_with_network_policy(
        &self,
        _: Request<proto::CreateSandboxWithNetworkPolicyRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        Err(Status::unimplemented("sandbox policy is not configured"))
    }
    async fn get_network_policy(
        &self,
        _: Request<proto::NetworkPolicyTarget>,
    ) -> Result<Response<proto::NetworkPolicyView>, Status> {
        Err(Status::unimplemented("sandbox policy is not configured"))
    }
    async fn set_network_policy(
        &self,
        _: Request<proto::SetNetworkPolicyRequest>,
    ) -> Result<Response<proto::NetworkPolicyView>, Status> {
        Err(Status::unimplemented("sandbox policy is not configured"))
    }
    type ConnectExecStream = Self::ExecStream;
    async fn connect_exec(
        &self,
        _: Request<proto::ConnectExecRequest>,
    ) -> Result<Response<Self::ConnectExecStream>, Status> {
        Err(Status::unimplemented("test transport"))
    }
    async fn list_sandboxes(
        &self,
        request: Request<proto::ListSandboxesRequest>,
    ) -> Result<Response<proto::ListSandboxesResponse>, Status> {
        api::UnconfiguredLocalApi.list_sandboxes(request).await
    }

    async fn create_sandbox(
        &self,
        request: Request<proto::CreateSandboxRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        api::UnconfiguredLocalApi.create_sandbox(request).await
    }
    async fn get_sandbox(
        &self,
        _: Request<proto::GetSandboxRequest>,
    ) -> Result<Response<proto::Sandbox>, Status> {
        Err(Status::not_found("sandbox does not exist"))
    }
    async fn delete_sandbox(
        &self,
        request: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        api::UnconfiguredLocalApi.delete_sandbox(request).await
    }
    async fn start_sandbox(
        &self,
        request: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        api::UnconfiguredLocalApi.start_sandbox(request).await
    }
    async fn stop_sandbox(
        &self,
        request: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        api::UnconfiguredLocalApi.stop_sandbox(request).await
    }
    async fn get_operation(
        &self,
        request: Request<proto::GetOperationRequest>,
    ) -> Result<Response<proto::Operation>, Status> {
        api::UnconfiguredLocalApi.get_operation(request).await
    }
    async fn list_runtimes(
        &self,
        request: Request<proto::ListRuntimesRequest>,
    ) -> Result<Response<proto::ListRuntimesResponse>, Status> {
        api::UnconfiguredLocalApi.list_runtimes(request).await
    }
    type ExecStream = <api::UnconfiguredLocalApi as LocalService>::ExecStream;
    async fn exec(
        &self,
        request: Request<proto::ExecRequest>,
    ) -> Result<Response<Self::ExecStream>, Status> {
        let output = request.into_inner().argv.join(" ").into_bytes();
        Ok(Response::new(Box::pin(tokio_stream::iter([
            Ok(proto::ExecEvent {
                next_output_cursor: None,
                event: Some(proto::exec_event::Event::Stdout(output)),
            }),
            Ok(proto::ExecEvent {
                next_output_cursor: None,
                event: Some(proto::exec_event::Event::Stderr(vec![0xff, 0])),
            }),
            Ok(proto::ExecEvent {
                next_output_cursor: None,
                event: Some(proto::exec_event::Event::Exit(proto::ExecExit {
                    outcome: Some(proto::exec_exit::Outcome::ExitCode(7)),
                    output_truncated: false,
                })),
            }),
        ]))))
    }
}

#[tokio::test]
async fn application_client_preserves_stream_order_binary_output_exit_and_rpc_errors() {
    let (_directory, config) = deployment();
    let shutdown = CancellationToken::new();
    let service = BoundLocalService::bind(config.clone(), &shutdown)
        .await
        .unwrap();
    let task = tokio::spawn(service.serve(CommandTransport, shutdown.clone()));
    let client = LocalClient::connect(&config.socket).await.unwrap();
    let mut api = client.api();
    let mut events = api
        .exec(proto::ExecRequest {
            sandbox_id: "sbx_00000000-0000-7000-8000-000000000001".to_owned(),
            argv: vec!["printf".to_owned(), "hello".to_owned()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        events.message().await.unwrap().unwrap().event,
        Some(proto::exec_event::Event::Stdout(b"printf hello".to_vec()))
    );
    assert_eq!(
        events.message().await.unwrap().unwrap().event,
        Some(proto::exec_event::Event::Stderr(vec![0xff, 0]))
    );
    assert_eq!(
        events.message().await.unwrap().unwrap().event,
        Some(proto::exec_event::Event::Exit(proto::ExecExit {
            outcome: Some(proto::exec_exit::Outcome::ExitCode(7)),
            output_truncated: false,
        }))
    );
    assert!(events.message().await.unwrap().is_none());
    let error = api
        .get_sandbox(proto::GetSandboxRequest {
            include_processes: false,
            sandbox_id: "sbx_00000000-0000-7000-8000-000000000002".to_owned(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    drop(events);
    drop(api);
    drop(client);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
