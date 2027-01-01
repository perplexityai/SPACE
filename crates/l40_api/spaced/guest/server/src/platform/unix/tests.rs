use super::*;
use tokio::sync::Notify;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn managed_guest_publishes_only_after_access_settings_succeed() {
    use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
        ConfinementProfile, GuestAccessConfig, GuestConfig, LaunchConfinement,
    };
    if !pplx_space_test_env::root_or_skip("managed guest confinement") {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let user = GuestUserName::parse("nobody").unwrap();
    let mut service = SpacedGuestService::with_launch_config(
        CancellationToken::new(),
        SpacedGuestServiceConfig {
            default_operation_user: user.clone(),
            ..Default::default()
        },
        ConfinementMode::HostManaged,
    )
    .unwrap();
    let inner = Arc::get_mut(&mut service.inner).unwrap();
    let sudoers = temp.path().join("sudoers");
    inner.guest_config =
        guest_config::GuestConfigController::with_paths(sudoers.clone(), vec![], user);
    inner.ssh = Arc::new(ssh::SshRuntime::with_host_key_path(
        temp.path().join("key"),
        ssh::SshLauncher {
            execution: inner.execution.clone(),
            sftp_worker: None,
        },
    ));
    service.ready();
    let discover = BridgeGuestMeta::discover(&service, Request::new(Default::default()))
        .await
        .unwrap()
        .into_inner();
    let ready = BridgeGuestMeta::wait_ready(
        &service,
        Request::new(BridgeGuestWaitReadyRequest {
            host_contract_revision:
                pplx_space_spaced_guest_protocol::platform::HOST_CONTRACT_REVISION,
            timeout: Some(std::time::Duration::from_secs(1).try_into().unwrap()),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(discover.platform, ready.platform);
    let apply = |generation, confinement| {
        BridgeGuestMeta::configure_guest(
            &service,
            Request::new(ConfigureGuestRequest {
                config: Some(GuestConfig {
                    access: Some(GuestAccessConfig {
                        privilege_elevation: ProtoPrivilegeElevation::Disabled as i32,
                        ssh: None,
                    }),
                    confinement,
                    maximum_confinement: None,
                }),
                generation,
            }),
        )
    };
    let profile = Some(ConfinementProfile {
        allow_rpc_only: true,
        ..Default::default()
    });
    let access = apply(9, None).await.unwrap().into_inner();
    assert_eq!(access.applied_generation, 9);
    assert!(access.confinement.is_none());
    assert!(service.inner.execution.confinement_ack().unwrap().is_none());
    std::fs::write(&sudoers, b"not a directory").unwrap();
    assert_eq!(
        apply(7, profile.clone()).await.unwrap_err().code(),
        tonic::Code::Internal
    );
    assert!(service.inner.execution.confinement_ack().unwrap().is_none());
    std::fs::remove_file(sudoers).unwrap();
    let result = apply(7, profile.clone()).await.unwrap().into_inner();
    assert_eq!(result.applied_generation, 7);
    assert_eq!(
        result.confinement.as_ref().unwrap().service_generation,
        result.service_generation
    );
    assert_eq!(
        apply(8, profile.clone()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let access = apply(10, None).await.unwrap().into_inner();
    assert_eq!(access.applied_generation, 10);
    assert!(access.confinement.is_none());
    assert_eq!(
        apply(9, None).await.unwrap_err().code(),
        tonic::Code::Aborted
    );
    assert_eq!(
        apply(7, profile).await.unwrap().into_inner().confinement,
        result.confinement
    );
    let request = Request::new(StartRequest {
        confinement: Some(LaunchConfinement {
            dispatch: None,
            expected: result.confinement,
            limits: None,
        }),
        command: vec!["/bin/true".into()],
        cwd: Some("/".into()),
        idempotency_key: Some("blocked".into()),
        ..Default::default()
    });
    assert!(
        matches!(service.start(request).await, Err(e) if e.code() == tonic::Code::PermissionDenied)
    );
}

#[tokio::test]
async fn listener_failures_preserve_drain_and_initial_error_priority() {
    use futures_util::FutureExt;
    use pplx_space_spaced_client::BindUdsError;
    use std::sync::atomic::{AtomicBool, Ordering};

    for initial_failure in [false, true] {
        for fail_local in [false, true] {
            let shutdown = CancellationToken::new();
            let service = SpacedGuestService::with_config(
                shutdown.clone(),
                SpacedGuestServiceConfig::default(),
            )
            .expect("guest service");
            if !initial_failure {
                shutdown.cancel();
            }
            let drained = AtomicBool::new(false);
            let listener = |fails_first: bool| {
                let shutdown = &shutdown;
                let drained = &drained;
                async move {
                    if !initial_failure || !fails_first {
                        shutdown.cancelled().await;
                        // Let shutdown win the initial select for drain failures.
                        tokio::task::yield_now().await;
                    }
                    if !fails_first {
                        drained.store(true, Ordering::Relaxed);
                    }
                    if fails_first || initial_failure {
                        Err(BindUdsError::Bind {
                            path: PathBuf::from("failed.sock"),
                            source: std::io::ErrorKind::BrokenPipe.into(),
                        })
                    } else {
                        Ok(())
                    }
                }
            };
            let result = service
                .serve_until_shutdown(
                    listener(fail_local).map(|r| r.map_err(RunLocalGuestServerError::Bind)),
                    listener(!fail_local).map(|r| r.map_err(RunBridgeGuestServerError::BindUds)),
                )
                .await;
            assert!(
                drained.load(Ordering::Relaxed),
                "sibling must finish draining"
            );
            assert!(match result {
                Err(RunGuestServerError::Local(_)) => fail_local,
                Err(RunGuestServerError::Bridge(_)) => !fail_local,
                Ok(()) | Err(RunGuestServerError::Update(_)) => false,
            });
        }
    }
}

#[tokio::test(start_paused = true)]
async fn local_metadata_admission_bounds_rates_and_reserves_health() {
    use tonic::{body::Body, codegen::http};
    use tower::Service;
    let mut server = SpacedGuestService::with_config(
        CancellationToken::new(),
        SpacedGuestServiceConfig::default(),
    )
    .expect("guest service")
    .local_grpc_service();
    let request = |method| {
        http::Request::builder()
            .uri(format!("/space.spaced.guest.v1.Meta/{method}"))
            .header("content-type", "application/grpc")
            .body(Body::empty())
            .unwrap()
    };
    // Hold signal bodies before decoding, across rate windows. Health must
    // have separate admission even when forwarding work stops progressing.
    let mut pending = Vec::new();
    for _ in 0..7 {
        pending.push(server.call(request("SetActivityState")));
        tokio::time::advance(Duration::from_millis(250)).await;
    }
    let response = server.call(request("Ping")).await.unwrap();
    assert_ne!(response.headers()["grpc-status"], "8", "health reserved");
    let response = server.call(request("RequestShutdown")).await.unwrap();
    assert_eq!(response.headers()["grpc-status"], "8", "signal capacity");
    drop(pending);
    // Malformed requests spend rate budget before decoding, shared by clones.
    // Separate windows prove recovery without spawning a reset timer.
    for (methods, limit) in [
        (&["Ping"][..], 16),
        (
            &["SetActivityState", "RequestActiveFor", "RequestShutdown"][..],
            5,
        ),
    ] {
        tokio::time::advance(Duration::from_secs(1)).await;
        for index in 0..=limit {
            let response = server
                .clone()
                .call(request(methods[index % methods.len()]))
                .await
                .unwrap();
            assert_eq!(
                response.headers()["grpc-status"] == "8",
                index == limit,
                "{methods:?}: request {index} of {limit}"
            );
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        let response = server.call(request(methods[0])).await.unwrap();
        assert_ne!(response.headers()["grpc-status"], "8", "window recovered");
    }
}

#[tokio::test(start_paused = true)]
async fn disabled_listeners_observe_shutdown() {
    let shutdown = CancellationToken::new();
    let service = SpacedGuestService::with_config(
        shutdown.clone(),
        SpacedGuestServiceConfig {
            host_connector_type: HostConnectorType::Uds(PathBuf::from("unused.sock")),
            local_socket_path: None,
            bridge_socket_path: None,
            ..Default::default()
        },
    )
    .expect("guest service");
    shutdown.cancel();
    // Test the disabled listeners directly, without unrelated tests' shared
    // process-start gate advancing this runtime's paused clock.
    let (local, bridge) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            service.clone().run_local_server(),
            service.run_bridge_guest_server()
        )
    })
    .await
    .unwrap();
    local.unwrap();
    bridge.unwrap();
}

#[tokio::test]
async fn bridge_host_retries_preserve_generation_and_do_not_retry_overload() {
    let mut service = SpacedGuestService::with_config(
        CancellationToken::new(),
        SpacedGuestServiceConfig {
            host_connector_type: HostConnectorType::Uds(PathBuf::from("unused-test-host.sock")),
            ..Default::default()
        },
    )
    .expect("guest service");
    Arc::get_mut(&mut service.inner)
        .unwrap()
        .bridge_retry_policy
        .max_retry_count = 0;
    let make_client = || async {
        Ok::<_, Status>(BridgeHostClient::new(
            tonic::transport::Endpoint::from_static("http://[::]:50051").connect_lazy(),
        ))
    };
    let first = service
        .inner
        .bridge_host_client
        .get_or_connect_with_generation(make_client)
        .await
        .unwrap();
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let caller = service.clone();
    let called = entered.clone();
    let reply = resume.clone();
    let stale = tokio::spawn(async move {
        caller
            .call_bridge_host_response("stale-test", move |_| {
                let called = called.clone();
                let reply = reply.clone();
                async move {
                    called.notify_one();
                    reply.notified().await;
                    Err::<Response<()>, _>(Status::unavailable("old channel failed"))
                }
            })
            .await
    });
    entered.notified().await;
    service
        .inner
        .bridge_host_client
        .clear_if_generation(first.generation())
        .await;
    let replacement = service
        .inner
        .bridge_host_client
        .get_or_connect_with_generation(make_client)
        .await
        .unwrap();
    resume.notify_one();
    stale
        .await
        .unwrap()
        .expect_err("stale host generation fails");
    let current = service
        .inner
        .bridge_host_client
        .get_or_connect_with_generation(make_client)
        .await
        .unwrap();
    assert_eq!(current.generation(), replacement.generation());
    Arc::get_mut(&mut service.inner)
        .unwrap()
        .bridge_retry_policy = DEFAULT_COMMAND_RETRY_POLICY;
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let error = service
        .call_bridge_host_response("overload", |_| {
            attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async { Err::<Response<()>, _>(Status::resource_exhausted("host busy")) }
        })
        .await
        .expect_err("host overload remains visible");
    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[tokio::test]
async fn process_adapter_requires_guest_readiness_and_observes_shutdown() {
    let shutdown = CancellationToken::new();
    let service = SpacedGuestService::new(shutdown.clone()).expect("guest service");
    let request = || Request::new(ListProcessesRequest::default());
    assert_eq!(
        Process::list_processes(&service, request())
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::FailedPrecondition,
    );
    service.ready();
    let mut processes = Process::list_processes(&service, request())
        .await
        .unwrap()
        .into_inner();
    use futures_util::StreamExt;
    assert!(processes.next().await.is_none());
    shutdown.cancel();
    assert_eq!(
        Process::list_processes(&service, request())
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::Unavailable,
    );
}

#[tokio::test]
async fn daemon_payload_adapters_reuse_transport_admission() {
    use pplx_space_spaced_guest_execution::FilesystemExecutionMode;
    use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
        RenameRequest, WriteBatchRequest, WriteOpen, WriteRequest,
        filesystem_client::FilesystemClient, process_client::ProcessClient, write_request::Message,
    };
    use tonic::{body::Body, codegen::http};
    use tower::Service;

    let shutdown = CancellationToken::new();
    let service = SpacedGuestService::with_config(
        shutdown.clone(),
        SpacedGuestServiceConfig {
            filesystem_execution: FilesystemExecutionMode::Direct,
            ..Default::default()
        },
    )
    .unwrap();
    service.inner.ready.send_replace(true);
    let execution = &service.inner.execution;
    let mut processes = execution.process_grpc_service(service.clone());
    let mut files = execution.filesystem_grpc_service();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(processes.clone())
            .add_service(files.clone())
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                shutdown.clone().cancelled_owned(),
            ),
    );
    let endpoint = format!("http://{address}");
    let mut process_client = ProcessClient::connect(endpoint.clone()).await.unwrap();
    let mut file_client = FilesystemClient::connect(endpoint).await.unwrap();
    let pending = |service: &str, method: &str| {
        http::Request::builder()
            .uri(format!("/space.spaced.bridge.guest.v1.{service}/{method}"))
            .header("content-type", "application/grpc")
            .body(Body::empty())
            .unwrap()
    };

    // Unpolled transport calls own capacity before decoding. Leave exactly the
    // tested method's weight: losing its permit in any adapter would force a
    // second acquisition and return ResourceExhausted instead of input validation.
    for (method, weight) in [("Start", 4), ("SendInput", 1)] {
        let held: Vec<_> = (weight..8)
            .map(|_| processes.call(pending("Process", "SendInput")))
            .collect();
        let code = match method {
            "Start" => process_client
                .start(StartRequest {
                    command: vec!["/bin/true".into()],
                    user: Some("space-no-such-user".into()),
                    ..Default::default()
                })
                .await
                .err()
                .unwrap()
                .code(),
            _ => process_client
                .send_input(SendInputRequest {
                    process_id: String::new(),
                    data: vec![],
                })
                .await
                .unwrap_err()
                .code(),
        };
        assert_eq!(
            code,
            tonic::Code::InvalidArgument,
            "{method} must reuse admission"
        );
        drop(held);
    }
    for (method, weight) in [("Write", 1), ("WriteBatch", 4), ("Rename", 1)] {
        let held: Vec<_> = (weight..8)
            .map(|_| files.call(pending("Filesystem", "Write")))
            .collect();
        let code = match method {
            "Write" => file_client
                .write(tokio_stream::iter([WriteRequest {
                    message: Some(Message::Open(WriteOpen {
                        user: Some("invalid/user".into()),
                        ..Default::default()
                    })),
                }]))
                .await
                .unwrap_err()
                .code(),
            "WriteBatch" => file_client
                .write_batch(WriteBatchRequest {
                    user: Some("invalid/user".into()),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            _ => file_client
                .rename(RenameRequest {
                    idempotency_key: Some("admission-guard".into()),
                    user: Some("invalid/user".into()),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
        };
        assert_eq!(
            code,
            tonic::Code::InvalidArgument,
            "{method} must reuse admission"
        );
        drop(held);
    }
    shutdown.cancel();
    server.await.unwrap().unwrap();
    execution.drain().await.expect("complete drain");
}
