use super::*;
use std::io::ErrorKind;
use tokio_stream::wrappers::UnixListenerStream;

#[test]
fn sandbox_manager_capability_retry_delay_increases_and_caps() {
    let delays = (0..6)
        .map(sandbox_manager_capability_retry_delay)
        .collect::<Vec<_>>();

    assert_eq!(
        delays,
        [1, 2, 4, 8, 15, 15]
            .map(std::time::Duration::from_secs)
            .to_vec()
    );
}

pub(crate) async fn spawn_sandbox_manager_health(
    socket_path: &Path,
    advertise_output_cursor: bool,
    advertise_operation_receipt: bool,
) -> (HealthReporter, CancellationToken, JoinHandle<()>) {
    let listener = pplx_space_unix_socket_bind::bind_unix_socket(
        socket_path,
        pplx_space_unix_socket_bind::UnixSocketOptions::new(0o600),
    )
    .unwrap();
    let (reporter, health) = pplx_space_grpc_server::grpc_health_service();
    reporter
        .set_service_status("", ReporterServingStatus::Serving)
        .await;
    if advertise_output_cursor {
        reporter
            .set_service_status(
                pplx_space_sbx_mgr_client::PROCESS_OUTPUT_CURSOR_HEALTH_SERVICE,
                ReporterServingStatus::Serving,
            )
            .await;
    }
    if advertise_operation_receipt {
        reporter
            .set_service_status(
                pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
                ReporterServingStatus::Serving,
            )
            .await;
    }
    let shutdown_token = CancellationToken::new();
    let server_shutdown = shutdown_token.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(health)
            .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async move {
                server_shutdown.cancelled().await
            })
            .await
            .unwrap();
    });
    (reporter, shutdown_token, server)
}

#[tokio::test]
async fn node_api_waits_only_for_required_sandbox_manager_capabilities() {
    let dir = tempfile::tempdir().unwrap();
    let sandbox_manager_socket = dir.path().join("sandbox-manager.sock");
    let (reporter, shutdown_token, server) =
        spawn_sandbox_manager_health(&sandbox_manager_socket, false, false).await;
    let health_socket = dir.path().join("node-api-health.sock");
    let node_api_shutdown_token = CancellationToken::new();
    let startup_health_socket = health_socket.clone();
    let startup_sandbox_manager_socket = sandbox_manager_socket.clone();
    let startup_shutdown_token = node_api_shutdown_token.clone();
    let mut startup = tokio::spawn(async move {
        start_local_health_and_await_capabilities(
            auth::NodeRole::Worker,
            Some(&startup_health_socket),
            &startup_sandbox_manager_socket,
            startup_shutdown_token,
        )
        .await
    });

    let early_result =
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut startup).await;

    assert!(
        early_result.is_err(),
        "node-api capability gate exited while an older sandbox-manager was serving"
    );
    assert_eq!(
        local_health_status(&health_socket, LIVENESS_SERVICE).await,
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
    assert_eq!(
        local_health_status(&health_socket, READINESS_SERVICE).await,
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    );

    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::PROCESS_OUTPUT_CURSOR_HEALTH_SERVICE,
            ReporterServingStatus::Serving,
        )
        .await;
    let startup = tokio::time::timeout(std::time::Duration::from_secs(10), startup)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let StartupPrelude::Started { health_server } = startup else {
        panic!("node-api startup should complete after the capability appears");
    };
    set_local_readiness(health_server.as_ref(), ReporterServingStatus::Serving).await;

    assert_eq!(
        local_health_status(&health_socket, READINESS_SERVICE).await,
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
    node_api_shutdown_token.cancel();
    stop_local_health(health_server).await;
    shutdown_token.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn shutdown_cancels_worker_capability_wait() {
    let dir = tempfile::tempdir().unwrap();
    let sandbox_manager_socket = dir.path().join("sandbox-manager.sock");
    let (_reporter, sandbox_manager_shutdown, sandbox_manager) =
        spawn_sandbox_manager_health(&sandbox_manager_socket, false, false).await;
    let health_socket = dir.path().join("node-api-health.sock");
    let node_api_shutdown = CancellationToken::new();
    let startup_health_socket = health_socket.clone();
    let startup_sandbox_manager_socket = sandbox_manager_socket.clone();
    let startup_shutdown = node_api_shutdown.clone();
    let startup = tokio::spawn(async move {
        start_local_health_and_await_capabilities(
            auth::NodeRole::Worker,
            Some(&startup_health_socket),
            &startup_sandbox_manager_socket,
            startup_shutdown,
        )
        .await
    });

    assert_eq!(
        wait_for_local_health_status(&health_socket, LIVENESS_SERVICE).await,
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
    node_api_shutdown.cancel();

    let result = tokio::time::timeout(std::time::Duration::from_secs(1), startup)
        .await
        .expect("shutdown should cancel the capability wait")
        .unwrap()
        .unwrap();
    assert!(matches!(result, StartupPrelude::Shutdown));

    sandbox_manager_shutdown.cancel();
    sandbox_manager.await.unwrap();
}

#[tokio::test]
async fn builder_startup_does_not_wait_for_worker_capability() {
    let dir = tempfile::tempdir().unwrap();
    let sandbox_manager_socket = dir.path().join("sandbox-manager.sock");
    let (_reporter, sandbox_manager_shutdown, sandbox_manager) =
        spawn_sandbox_manager_health(&sandbox_manager_socket, false, false).await;
    let health_socket = dir.path().join("node-api-health.sock");
    let node_api_shutdown = CancellationToken::new();

    let startup = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        start_local_health_and_await_capabilities(
            auth::NodeRole::Builder,
            Some(&health_socket),
            &sandbox_manager_socket,
            node_api_shutdown.clone(),
        ),
    )
    .await
    .expect("builder startup should not wait for the worker capability")
    .unwrap();
    let StartupPrelude::Started { health_server } = startup else {
        panic!("builder startup should complete without the worker capability");
    };

    node_api_shutdown.cancel();
    stop_local_health(health_server).await;
    sandbox_manager_shutdown.cancel();
    sandbox_manager.await.unwrap();
}

#[tokio::test]
async fn node_api_accepts_sandbox_manager_with_required_capabilities() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("sandbox-manager.sock");
    let (_reporter, shutdown_token, server) =
        spawn_sandbox_manager_health(&socket_path, true, true).await;

    let result = check_sandbox_manager_capabilities(&socket_path).await;

    result.unwrap();
    shutdown_token.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn node_api_startup_accepts_sandbox_manager_without_operation_receipt_capability() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("sandbox-manager.sock");
    let (_reporter, shutdown_token, server) =
        spawn_sandbox_manager_health(&socket_path, true, false).await;

    let result = check_sandbox_manager_capabilities(&socket_path).await;

    result.expect("optional receipt support must not withhold the worker listener");
    shutdown_token.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn node_api_receipt_capability_tracks_sandbox_manager_support() {
    let dir = tempfile::tempdir().unwrap();
    let sandbox_manager_socket = dir.path().join("sandbox-manager.sock");
    let (manager_reporter, manager_shutdown, manager_server) =
        spawn_sandbox_manager_health(&sandbox_manager_socket, true, false).await;
    let node_health_socket = dir.path().join("node-api-health.sock");
    let node_shutdown = CancellationToken::new();
    let node_health = spawn_local_health(Some(&node_health_socket), node_shutdown.clone())
        .await
        .unwrap();
    let node_reporter = node_health.as_ref().unwrap().0.clone();
    node_reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
            ReporterServingStatus::NotServing,
        )
        .await;
    let bridge = spawn_sandbox_manager_capability_bridge(
        pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
        node_reporter,
        sandbox_manager_socket,
        node_shutdown.clone(),
    );

    assert_eq!(
        local_health_status(
            &node_health_socket,
            pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
        )
        .await,
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    );
    manager_reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
            ReporterServingStatus::Serving,
        )
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if local_health_status(
                &node_health_socket,
                pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
            )
            .await
                == tonic_health::pb::health_check_response::ServingStatus::Serving
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("node-api must advertise receipt support after sandbox-manager does");

    node_shutdown.cancel();
    bridge.await.unwrap();
    stop_local_health(node_health).await;
    manager_shutdown.cancel();
    manager_server.await.unwrap();
}

#[test]
fn builder_does_not_require_sandbox_manager_capabilities() {
    assert!(!role_requires_sandbox_manager_capabilities(
        auth::NodeRole::Builder
    ));
}

#[test]
fn builder_node_id_preserves_direct_node_uuid() {
    let expected = NodeId::new();

    let actual = builder_node_id(&expected.to_string()).unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn builder_node_id_canonicalizes_kubernetes_node_name() {
    let node_name = "ip-192-0-2-94.ec2.internal";

    let actual = builder_node_id(node_name).unwrap();

    assert_eq!(
        actual,
        space_node_id(node_name, SpaceNodeRole::Builder).unwrap()
    );
}

#[test]
fn invalid_listen_address_fails() {
    let err = bind_node_api_listener("not-an-address").unwrap_err();

    assert!(err.to_string().contains("invalid node-api listen address"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_reuseport_allows_two_node_api_listeners_on_same_addr() {
    let first = bind_node_api_listener_addr("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = first.local_addr().unwrap();
    let second = bind_node_api_listener_addr(addr).unwrap();

    assert_eq!(second.local_addr().unwrap(), addr);
}

async fn local_health_status(
    socket_path: &Path,
    service: &str,
) -> tonic_health::pb::health_check_response::ServingStatus {
    let channel = pplx_space_common_grpc::connect_uds_channel(SERVICE_NAME, socket_path)
        .await
        .unwrap();
    let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
    let response = client
        .check(tonic_health::pb::HealthCheckRequest {
            service: service.to_string(),
        })
        .await
        .unwrap();
    tonic_health::pb::health_check_response::ServingStatus::try_from(response.into_inner().status)
        .unwrap()
}

async fn wait_for_local_health_status(
    socket_path: &Path,
    service: &str,
) -> tonic_health::pb::health_check_response::ServingStatus {
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if socket_path.exists() {
                return local_health_status(socket_path, service).await;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("local health server should start")
}

#[tokio::test]
async fn local_health_readiness_requires_explicit_activation() {
    let dir = tempfile::tempdir().unwrap();
    let health_socket = dir.path().join("probe.sock");
    let shutdown_token = CancellationToken::new();
    let health_server = spawn_local_health(Some(&health_socket), shutdown_token.clone())
        .await
        .unwrap();

    assert_eq!(
        local_health_status(&health_socket, "").await,
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    );
    assert_eq!(
        local_health_status(&health_socket, READINESS_SERVICE).await,
        tonic_health::pb::health_check_response::ServingStatus::NotServing
    );
    assert_eq!(
        local_health_status(&health_socket, LIVENESS_SERVICE).await,
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );

    set_local_readiness(health_server.as_ref(), ReporterServingStatus::Serving).await;

    assert_eq!(
        local_health_status(&health_socket, "").await,
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
    assert_eq!(
        local_health_status(&health_socket, READINESS_SERVICE).await,
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );

    shutdown_token.cancel();
    stop_local_health(health_server).await;
}

fn bind_without_reuse_port(addr: SocketAddr) -> std::io::Result<socket2::Socket> {
    let domain = if addr.is_ipv4() {
        socket2::Domain::IPV4
    } else {
        socket2::Domain::IPV6
    };
    let socket = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1)?;
    Ok(socket)
}

#[tokio::test]
async fn shutdown_releases_listener_while_accepted_connections_drain() {
    let listener = bind_node_api_listener_addr("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown_token = CancellationToken::new();
    let server_shutdown = shutdown_token.clone();
    let (_, health_service) = pplx_space_grpc_server::grpc_health_service();
    struct PlaintextDev;
    impl pplx_space_env_vars::Environment for PlaintextDev {
        fn var_os(&self, name: &str) -> Option<std::ffi::OsString> {
            (name == pplx_space_common_grpc::internal_transport::INSECURE_DEV_ENV)
                .then(|| "true".into())
        }
    }
    let mut builder =
        pplx_space_common_grpc::internal_transport::server_builder_from_environment(&PlaintextDev)
            .unwrap();
    // Use the same incoming stream as `run` so shutdown releases the listener before draining.
    let server = tokio::spawn(async move {
        builder
            .add_service(health_service)
            .serve_with_incoming_shutdown(
                pplx_space_common_grpc::internal_transport::Incoming::new(
                    TcpIncoming::from(listener).with_nodelay(Some(true)),
                    server_shutdown,
                ),
                std::future::pending(),
            )
            .await
            .unwrap();
    });
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
    let mut watch = client
        .watch(tonic_health::pb::HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    watch.message().await.unwrap().unwrap();

    shutdown_token.cancel();

    assert!(!server.is_finished());
    let rebound = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            match bind_without_reuse_port(addr) {
                Ok(listener) => break listener,
                Err(error) if error.kind() == ErrorKind::AddrInUse => {
                    tokio::task::yield_now().await;
                }
                Err(error) => panic!("failed to bind replacement listener: {error}"),
            }
        }
    })
    .await
    .expect("shutdown should release the listener before accepted connections drain");

    drop(watch);
    drop(client);
    drop(rebound);
    tokio::time::timeout(std::time::Duration::from_secs(1), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn open_stream_drain_starts_its_grace_at_shutdown() {
    let shutdown_token = CancellationToken::new();
    let grace = std::time::Duration::from_secs(10);
    let drain = open_stream_drain_token(&shutdown_token, Some(grace));

    tokio::time::sleep(grace * 2).await;
    assert!(
        !drain.is_cancelled(),
        "the grace runs from shutdown, not from start"
    );

    shutdown_token.cancel();
    tokio::time::sleep(grace - std::time::Duration::from_millis(1)).await;
    assert!(
        !drain.is_cancelled(),
        "streams keep their grace after shutdown"
    );
    tokio::time::timeout(std::time::Duration::from_millis(2), drain.cancelled())
        .await
        .expect("the drain fires once the grace has passed");
}

#[tokio::test(start_paused = true)]
async fn open_streams_keep_the_whole_drain_without_a_grace() {
    let shutdown_token = CancellationToken::new();
    let drain = open_stream_drain_token(&shutdown_token, None);

    shutdown_token.cancel();
    tokio::time::sleep(std::time::Duration::from_secs(
        DEFAULT_SHUTDOWN_GRACE_SECS * 2,
    ))
    .await;
    assert!(!drain.is_cancelled());
}

/// node-api passes a policy with egress forward rules to Sandbox Manager only
/// while it advertises enforcing them; a rule-free policy is never checked.
#[tokio::test]
async fn forward_rules_need_sandbox_manager_to_accept_them() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("sandbox-manager.sock");
    let (reporter, shutdown_token, server) =
        spawn_sandbox_manager_health(&socket_path, true, true).await;

    require_forward_rules_capability(&dir.path().join("absent.sock"), false)
        .await
        .expect("a rule-free policy is not checked");
    let unregistered = require_forward_rules_capability(&socket_path, true)
        .await
        .expect_err("an older Sandbox Manager doesn't advertise it");
    assert_eq!(unregistered.code(), tonic::Code::FailedPrecondition);

    // Whether the gateway enforces them is Sandbox Manager's per-sandbox
    // answer, not node-api's: enforcing alone doesn't let rules through.
    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_HEALTH_SERVICE,
            ReporterServingStatus::Serving,
        )
        .await;
    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
            ReporterServingStatus::NotServing,
        )
        .await;
    let refused = require_forward_rules_capability(&socket_path, true)
        .await
        .expect_err("not accepted");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);

    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_HEALTH_SERVICE,
            ReporterServingStatus::NotServing,
        )
        .await;
    reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
            ReporterServingStatus::Serving,
        )
        .await;
    require_forward_rules_capability(&socket_path, true)
        .await
        .expect("accepted, even while the gateway can't enforce them");

    shutdown_token.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn node_api_suspend_restore_pin_capability_requires_both_shim_and_manager() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let sandbox_manager_socket = dir.path().join("sandbox-manager.sock");
    let (manager_reporter, manager_shutdown, manager_server) =
        spawn_sandbox_manager_health(&sandbox_manager_socket, true, false).await;
    let node_health_socket = dir.path().join("node-api-health.sock");
    let node_shutdown = CancellationToken::new();
    let node_health = spawn_local_health(Some(&node_health_socket), node_shutdown.clone())
        .await
        .unwrap();
    let node_reporter = node_health.as_ref().unwrap().0.clone();
    let cap = pplx_space_sbx_mgr_client::SUSPEND_RESTORE_ARTIFACT_PIN_HEALTH_SERVICE;
    node_reporter
        .set_service_status(cap, ReporterServingStatus::NotServing)
        .await;

    // Order 1: new manager + old shim (exits non-zero on --print-capabilities).
    let shim_bin = dir.path().join("containerd-shim-space-v2");
    let write_shim = |script: &str| {
        let tmp = dir.path().join("shim.tmp");
        std::fs::write(&tmp, script).unwrap();
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::rename(&tmp, &shim_bin).unwrap();
    };
    write_shim("#!/bin/sh\nexit 2\n");
    manager_reporter
        .set_service_status(cap, ReporterServingStatus::Serving)
        .await;

    let bridge = spawn_shim_and_sandbox_manager_capability_bridge(
        cap,
        node_reporter,
        sandbox_manager_socket,
        shim_bin.clone(),
        node_shutdown.clone(),
    );
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert_eq!(
        local_health_status(&node_health_socket, cap).await,
        tonic_health::pb::health_check_response::ServingStatus::NotServing,
        "new manager with old shim must not advertise pod-path pin capability"
    );

    // Order 2: old manager + new shim (shim advertises capability, manager does not).
    write_shim(&format!(
        "#!/bin/sh\n[ \"$1\" = \"--print-capabilities\" ] && printf '{{\"capabilities\":[\"{cap}\"]}}\\n'\n"
    ));
    manager_reporter
        .set_service_status(cap, ReporterServingStatus::NotServing)
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert_eq!(
        local_health_status(&node_health_socket, cap).await,
        tonic_health::pb::health_check_response::ServingStatus::NotServing,
        "old manager with new shim must not advertise pod-path pin capability"
    );

    // Both upgraded: node-api advertises SERVING.
    manager_reporter
        .set_service_status(cap, ReporterServingStatus::Serving)
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(6), async {
        loop {
            if local_health_status(&node_health_socket, cap).await
                == tonic_health::pb::health_check_response::ServingStatus::Serving
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("upgraded shim and manager must advertise pod-path pin capability");

    node_shutdown.cancel();
    bridge.await.unwrap();
    stop_local_health(node_health).await;
    manager_shutdown.cancel();
    manager_server.await.unwrap();
}
