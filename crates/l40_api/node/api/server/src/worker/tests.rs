use super::*;
use pplx_space_sbx_mgr_client::proto;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
#[test]
fn wait_ready_policy_requires_authenticated_authority_and_lifecycle_purpose() {
    for (authority, purpose, expected) in [
        (
            Some(WaitReadyLifecycleAuthority::Granted),
            WaitReadyCallPurpose::LifecycleProbe,
            SpaceApiBridgeCallerPolicy::TrustedLifecycle,
        ),
        (
            Some(WaitReadyLifecycleAuthority::Granted),
            WaitReadyCallPurpose::PublicBridge,
            SpaceApiBridgeCallerPolicy::RouteTokenRequired,
        ),
        (
            Some(WaitReadyLifecycleAuthority::Denied),
            WaitReadyCallPurpose::LifecycleProbe,
            SpaceApiBridgeCallerPolicy::RouteTokenRequired,
        ),
        (
            None,
            WaitReadyCallPurpose::LifecycleProbe,
            SpaceApiBridgeCallerPolicy::RouteTokenRequired,
        ),
    ] {
        assert_eq!(classify_wait_ready_policy(authority, purpose), expected);
    }
}

#[test]
fn wait_ready_forward_replaces_caller_supplied_policy() {
    let mut request = pplx_space_api_route::wait_ready_lifecycle_request(());
    set_space_api_bridge_caller_policy(
        request.metadata_mut(),
        SpaceApiBridgeCallerPolicy::TrustedLifecycle,
    );

    prepare_wait_ready_forward(&mut request);

    assert_eq!(
        pplx_space_api_route::space_api_bridge_caller_policy(request.metadata()).unwrap(),
        Some(SpaceApiBridgeCallerPolicy::RouteTokenRequired)
    );
    assert_eq!(
        wait_ready_call_purpose(request.metadata()),
        WaitReadyCallPurpose::PublicBridge
    );
}

#[test]
fn public_worker_api_rejects_explicit_netns_path() {
    let netns_path = Some("/run/netns/not-public".to_string());
    let error = reject_public_netns_path("StartSandbox", &netns_path).unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("internal-only"));
}

#[test]
fn public_worker_api_rejects_explicit_suspend_restore_storage_uri() {
    let storage_uri = Some("s3://space/snapshot?region=us-east-1".to_string());
    let error =
        reject_public_suspend_restore_context("StartSandbox", &storage_uri, &None).unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("internal-only"));
}

#[test]
fn public_worker_api_rejects_explicit_suspend_restore_source_node() {
    let source_node = Some("space-worker-a".to_string());
    assert!(reject_public_suspend_restore_context("StartSandbox", &None, &source_node).is_err());
}

#[test]
fn public_worker_api_accepts_absent_netns_path() {
    reject_public_netns_path("StartSandbox", &None).unwrap();
}

#[test]
fn public_worker_api_accepts_absent_suspend_restore_context() {
    reject_public_suspend_restore_context("StartSandbox", &None, &None).unwrap();
}

#[test]
fn public_worker_api_never_accepts_an_explicit_operation_owner() {
    for operation in [
        None,
        Some(String::new()),
        Some(uuid::Uuid::now_v7().to_string()),
    ] {
        let result = reject_public_operation_activation_attempt(&operation);
        match operation {
            None => assert!(result.is_ok()),
            Some(_) => assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument),
        }
    }
}

#[test]
fn public_worker_api_never_accepts_cold_boot_restore_selectors() {
    reject_public_cold_boot_restore(&None, &None).unwrap();
    reject_public_cold_boot_restore(&Some("suspend".to_string()), &None).unwrap();
    assert_eq!(
        reject_public_cold_boot_restore(&Some("suspend-cold-boot".to_string()), &None)
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        reject_public_cold_boot_restore(&None, &Some("sha256:1111".to_string()))
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        reject_public_cold_boot_restore(
            &Some("suspend-cold-boot".to_string()),
            &Some("sha256:1111".to_string()),
        )
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
}

#[tokio::test]
async fn service_port_ingress_first_frame_wait_is_bounded() {
    let error = read_service_port_ingress_first_frame(
        std::future::pending::<Result<Option<ServicePortIngressFrame>, Status>>(),
        Duration::from_millis(1),
    )
    .await
    .expect_err("idle service-port ingress stream should time out");

    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(error.message().contains("timed out"));
}

#[tokio::test]
async fn service_port_ingress_guarded_response_holds_permit_until_stream_dropped() {
    let limiter = UdsPerSandboxLimiter::service_port_ingress_for_tests(1, 1);
    let sandbox_id = SandboxId::new().to_string();
    let permit = limiter
        .acquire("ServicePortIngress", &sandbox_id)
        .await
        .expect("first ingress stream acquires permit");
    let response_stream = tokio_stream::iter([Err::<ServicePortIngressFrame, Status>(
        Status::deadline_exceeded("service port ingress stream idle timed out"),
    )]);
    let mut guarded = guard_stream(response_stream, permit);

    let rejected_while_guarded = limiter.acquire("ServicePortIngress", &sandbox_id).await;
    let Err(error) = rejected_while_guarded else {
        panic!("guarded stream should hold permit");
    };
    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    let error = guarded
        .next()
        .await
        .expect("guarded stream yields idle timeout")
        .expect_err("idle timeout propagates through guarded stream");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    drop(guarded);

    let _permit = limiter
        .acquire("ServicePortIngress", &sandbox_id)
        .await
        .expect("dropping closed guarded stream releases permit");
}

#[test]
fn policy_mutation_requires_control_plane_authority() {
    // Only a caller node-api classified as control-plane (Granted) may reach the
    // sbx-mgr policy-mutation RPCs. A data-plane token (Denied) is refused; an
    // unauthenticated request (auth layer off, local dev) forwards as before.
    check_policy_mutation_authority(Some(NetworkPolicyMutationAuthority::Granted))
        .expect("granted caller may mutate policy");
    check_policy_mutation_authority(None).expect("no auth layer forwards as before");
    let denied = check_policy_mutation_authority(Some(NetworkPolicyMutationAuthority::Denied))
        .expect_err("denied caller is refused");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn worker_refuses_durable_snapshot_copy_from_denied_caller() {
    use proto::create_snapshot_source::Source;
    let copy = proto::CreateSnapshotRequest {
        sandbox_id: SandboxId::new().to_string(),
        source: Some(proto::CreateSnapshotSource {
            source: Some(Source::DurableArtifact(Default::default())),
        }),
        ..Default::default()
    };
    check_snapshot_source_authority(&copy, Some(NetworkPolicyMutationAuthority::Granted))
        .expect("the control plane may copy a durable artifact");

    let (channel, backend_calls) = answering_sandbox_manager(tonic::Code::Unimplemented, "").await;
    let worker = WorkerApiService::new(crate::clients::BackendClients::with_channel(channel));
    let mut denied = Request::new(copy);
    denied
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    let rejected = worker.create_sandbox_snapshot(denied).await.unwrap_err();
    assert_eq!(rejected.code(), tonic::Code::PermissionDenied);
    assert_eq!(backend_calls.load(Ordering::SeqCst), 0);
}

/// A backend that answers every call with `Unimplemented`, so a call node-api
/// forwarded is told apart from one it refused at admission.
fn unimplemented_backend() -> axum::Router {
    axum::Router::new().fallback(|| async {
        http::Response::builder()
            .header("content-type", "application/grpc")
            .header(
                "grpc-status",
                (tonic::Code::Unimplemented as i32).to_string(),
            )
            .body(axum::body::Body::empty())
            .unwrap()
    })
}

/// A sandbox-manager that answers every call with `Unimplemented`, so a call
/// node-api forwarded is told apart from one it refused at admission.
async fn unimplemented_sandbox_manager() -> crate::clients::BackendClients {
    let (channel, _) = answering_sandbox_manager(tonic::Code::Unimplemented, "").await;
    crate::clients::BackendClients::with_channel(channel)
}

/// A sandbox-manager that answers every call with `code` and `message`, and
/// counts the calls that reach it.
async fn answering_sandbox_manager(
    code: tonic::Code,
    message: &'static str,
) -> (tonic::transport::Channel, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let backend = axum::Router::new().fallback(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        async move {
            http::Response::builder()
                .header("content-type", "application/grpc")
                .header("grpc-status", (code as i32).to_string())
                .header("grpc-message", message)
                .body(axum::body::Body::empty())
                .unwrap()
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    (channel, calls)
}

/// A sandbox-manager that opens every response stream and never sends on it,
/// as an idle file watch or a long-running process does. A file read sends
/// one empty message first: node-api holds a read's open until its first item.
async fn silent_stream_sandbox_manager() -> crate::clients::BackendClients {
    let backend = axum::Router::new().fallback(|uri: http::Uri| async move {
        // An empty message: uncompressed, zero length.
        let first = uri
            .path()
            .ends_with("/SpacedRead")
            .then(|| Ok(bytes::Bytes::from_static(&[0, 0, 0, 0, 0])));
        http::Response::builder()
            .header("content-type", "application/grpc")
            .body(axum::body::Body::from_stream(
                futures_util::stream::iter(first).chain(futures_util::stream::pending::<
                    Result<bytes::Bytes, std::io::Error>,
                >()),
            ))
            .unwrap()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    crate::clients::BackendClients::with_channel(channel)
}

async fn assert_open<T: std::fmt::Debug>(method: &str, stream: &mut PinnedResponseStream<T>) {
    let next = tokio::time::timeout(Duration::from_millis(100), stream.next()).await;
    assert!(next.is_err(), "{method} ended early: {next:?}");
}

async fn assert_ended_by_drain<T: std::fmt::Debug>(
    method: &str,
    stream: &mut PinnedResponseStream<T>,
) {
    let status = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap_or_else(|_| panic!("{method} stayed open after the drain"))
        .unwrap_or_else(|| panic!("{method} ended without the drain status"))
        .expect_err("the drain ends the stream with a status");
    assert!(
        pplx_space_node_api_client::is_node_api_draining_status(&status),
        "{method}: {status:?}"
    );
    assert!(
        stream.next().await.is_none(),
        "{method} continued after the drain status"
    );
}

// Watches and process event streams have no natural end, so one held open
// would keep node-api draining, refusing every new call on the node, until
// its whole shutdown budget ran out. Bounded streams such as reads keep that
// budget to finish.
#[tokio::test]
async fn open_ended_streams_end_with_the_drain_status_once_drained() {
    let drain = CancellationToken::new();
    let service = WorkerApiService::new(silent_stream_sandbox_manager().await)
        .with_open_stream_drain_token(drain.clone());
    let mut watch = service
        .spaced_watch(Request::new(proto::SpacedWatchRequest {
            sandbox_id: SandboxId::new().to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let mut start = service
        .spaced_start_process(Request::new(proto::SpacedStartProcessRequest {
            sandbox_id: SandboxId::new().to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let mut connect = service
        .spaced_connect_process(Request::new(proto::SpacedConnectProcessRequest {
            sandbox_id: SandboxId::new().to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let mut read = service
        .spaced_read(Request::new(proto::SpacedReadRequest {
            sandbox_id: SandboxId::new().to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    read.next()
        .await
        .expect("SpacedRead delivers its first message")
        .expect("the first message is not an error");
    assert_open("SpacedWatch", &mut watch).await;
    assert_open("SpacedStartProcess", &mut start).await;
    assert_open("SpacedConnectProcess", &mut connect).await;

    drain.cancel();

    assert_ended_by_drain("SpacedWatch", &mut watch).await;
    assert_ended_by_drain("SpacedStartProcess", &mut start).await;
    assert_ended_by_drain("SpacedConnectProcess", &mut connect).await;
    assert_open("SpacedRead", &mut read).await;
}

/// A sandbox-manager that keeps the path and message of each request it is
/// sent and answers each with the supplied wire message or status.
async fn recording_sandbox_manager(
    answer: Result<Vec<u8>, Status>,
) -> (
    crate::clients::BackendClients,
    std::sync::Arc<std::sync::Mutex<Vec<(String, bytes::Bytes)>>>,
) {
    let received = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let backend = axum::Router::new().fallback({
        let received = std::sync::Arc::clone(&received);
        move |uri: http::Uri, body: bytes::Bytes| {
            let answer = answer.clone();
            async move {
                // A gRPC frame: a compression flag and a 4-byte length, then
                // the message.
                received
                    .lock()
                    .unwrap()
                    .push((uri.path().to_owned(), body.slice(5..)));
                match answer {
                    Err(status) => status.into_http::<axum::body::Body>(),
                    Ok(message) => {
                        let mut framed = vec![0];
                        framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
                        framed.extend(message);
                        http::Response::builder()
                            .header("content-type", "application/grpc")
                            .header("grpc-status", "0")
                            .body(axum::body::Body::from(framed))
                            .unwrap()
                    }
                }
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    (
        crate::clients::BackendClients::with_channel(channel.clone()).with_sbx_successor(channel),
        received,
    )
}

async fn service_with_limiter(limiter: UdsPerSandboxLimiter) -> WorkerApiService {
    WorkerApiService {
        clients: unimplemented_sandbox_manager().await,
        uds_per_sandbox_limiter: limiter,
        service_port_ingress_limiter: shared_service_port_ingress_limiter(),
        resource_status_reader: NodeResourceStatusReader::new(),
        shutdown_token: CancellationToken::new(),
        open_stream_drain_token: CancellationToken::new(),
    }
}

#[tokio::test]
async fn process_control_is_admitted_while_streams_hold_every_shared_permit() {
    let limiter = UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8);
    let service = service_with_limiter(limiter.clone()).await;
    let sandbox_id = SandboxId::new().to_string();
    let _stream = limiter
        .acquire("SpacedConnectProcess", &sandbox_id)
        .await
        .unwrap();

    let list = service
        .spaced_list_processes(Request::new(proto::SpacedListProcessesRequest {
            sandbox_id: sandbox_id.clone(),
            ..Default::default()
        }))
        .await;
    let signal = service
        .spaced_send_signal(Request::new(proto::SpacedSendSignalRequest {
            sandbox_id: sandbox_id.clone(),
            ..Default::default()
        }))
        .await;
    let kill = service
        .spaced_kill_process(Request::new(proto::SpacedKillProcessRequest {
            sandbox_id: sandbox_id.clone(),
            ..Default::default()
        }))
        .await;
    for (method, code) in [
        ("SpacedListProcesses", list.unwrap_err().code()),
        ("SpacedSendSignal", signal.unwrap_err().code()),
        ("SpacedKillProcess", kill.unwrap_err().code()),
    ] {
        assert_eq!(
            code,
            tonic::Code::Unimplemented,
            "{method} was not forwarded"
        );
    }

    let stat = service
        .spaced_stat(Request::new(proto::SpacedStatRequest {
            sandbox_id,
            ..Default::default()
        }))
        .await;
    assert_eq!(stat.unwrap_err().code(), tonic::Code::ResourceExhausted);
}

// Sandbox kill stops the VM from the host and never waits on the guest, so it
// must not queue behind process calls a hung guest holds.
#[tokio::test]
async fn sandbox_kill_is_admitted_while_every_sandbox_permit_is_held() {
    let limiter = UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8);
    let service = service_with_limiter(limiter.clone()).await;
    let sandbox_id = SandboxId::new().to_string();
    let _held = [
        limiter
            .acquire("SpacedConnectProcess", &sandbox_id)
            .await
            .unwrap(),
        limiter
            .acquire_in(SandboxBudget::Reserved, "SpacedListProcesses", &sandbox_id)
            .await
            .unwrap(),
    ];

    let process_kill = service
        .spaced_kill_process(Request::new(proto::SpacedKillProcessRequest {
            sandbox_id: sandbox_id.clone(),
            ..Default::default()
        }))
        .await;
    assert_eq!(
        process_kill.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );

    let sandbox_kill = service
        .kill_sandbox(Request::new(proto::KillRequest {
            sandbox_id,
            signal: 9,
            ..Default::default()
        }))
        .await;
    assert_eq!(sandbox_kill.unwrap_err().code(), tonic::Code::Unimplemented);
}

/// Sandbox-manager authorizes an upgrade by its caller, which is node-api, so
/// node-api's internal Wake forwards one only for the control plane.
#[tokio::test]
async fn the_internal_wake_forwards_a_runtime_upgrade_only_for_the_control_plane() {
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal;
    let service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await;
    let wake = || {
        Request::new(proto::WakeRequest {
            sandbox_id: SandboxId::new().to_string(),
            blocking: true,
            runtime_upgrade: Some(proto::WakeRuntimeUpgrade::default()),
            ..Default::default()
        })
    };

    let mut unprivileged = wake();
    unprivileged
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    let denied = WorkerApiInternal::wake_sandbox(&service, unprivileged)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied, "{denied}");

    // The fake sandbox-manager answers whatever reaches it with Unimplemented.
    let forwarded = WorkerApiInternal::wake_sandbox(&service, wake())
        .await
        .unwrap_err();
    assert_eq!(forwarded.code(), tonic::Code::Unimplemented, "{forwarded}");
}

/// A drain seals the node and evacuates it, so node-api relays one only for
/// the control plane.
#[tokio::test]
async fn the_internal_drain_is_forwarded_only_for_the_control_plane() {
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal;
    let service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await;
    let drain = || {
        Request::new(proto::DrainNodeRequest {
            generation: 7,
            // Suspend the running sandboxes now.
            op: Some(proto::drain_node_request::Op::Drain(
                proto::drain_node_request::Drain { evacuate: true },
            )),
        })
    };

    let mut unprivileged = drain();
    unprivileged
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    let denied = WorkerApiInternal::drain_node(&service, unprivileged)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied, "{denied}");
    assert_eq!(
        denied.message(),
        "caller is not authorized to call DrainNode: only the control plane drains a node"
    );

    let forwarded = WorkerApiInternal::drain_node(&service, drain())
        .await
        .unwrap_err();
    assert_eq!(forwarded.code(), tonic::Code::Unimplemented, "{forwarded}");
}

/// A drain preview answers what a drain would find on the whole node, so
/// node-api relays one only for the control plane, to sandbox-manager's own
/// `PreviewDrainNode`, and hands back what sandbox-manager answers: an older
/// one's `Unimplemented` stays `Unimplemented`, which the admin API reports
/// as a node too old to preview.
#[tokio::test]
async fn the_internal_preview_is_relayed_only_for_the_control_plane() {
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal;
    use prost::Message as _;
    let (clients, received) =
        recording_sandbox_manager(Err(Status::unimplemented("old server"))).await;
    let service = WorkerApiService {
        clients,
        ..service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await
    };

    let mut unprivileged = Request::new(proto::PreviewDrainNodeRequest {
        include_orphan_inventory: true,
    });
    unprivileged
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    let denied = WorkerApiInternal::preview_drain_node(&service, unprivileged)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied, "{denied}");
    assert_eq!(
        denied.message(),
        "caller is not authorized to call PreviewDrainNode: only the control plane drains a node"
    );
    assert!(received.lock().unwrap().is_empty());

    let forwarded = WorkerApiInternal::preview_drain_node(
        &service,
        Request::new(proto::PreviewDrainNodeRequest {
            include_orphan_inventory: true,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(forwarded.code(), tonic::Code::Unimplemented, "{forwarded}");
    let received = received.lock().unwrap().clone();
    assert_eq!(received.len(), 1, "{received:?}");
    assert_eq!(
        received[0].0,
        "/space.sandbox.manager.v1.SandboxManager/PreviewDrainNode"
    );
    assert_eq!(
        proto::PreviewDrainNodeRequest::decode(received[0].1.clone()).unwrap(),
        proto::PreviewDrainNodeRequest {
            include_orphan_inventory: true
        }
    );
}

/// The outcome of a runtime upgrade a pod's shim ran is the control plane's
/// to read, as the upgrade was its to request.
#[tokio::test]
async fn the_internal_runtime_upgrade_report_is_forwarded_only_for_the_control_plane() {
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal;
    let service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await;
    let read = || {
        Request::new(proto::GetRuntimeUpgradeRequest {
            sandbox_id: SandboxId::new().to_string(),
            operation_id: uuid::Uuid::now_v7().to_string(),
            attempt_id: None,
        })
    };

    let mut unprivileged = read();
    unprivileged
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    let denied = WorkerApiInternal::get_runtime_upgrade(&service, unprivileged)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied, "{denied}");

    let forwarded = WorkerApiInternal::get_runtime_upgrade(&service, read())
        .await
        .unwrap_err();
    assert_eq!(forwarded.code(), tonic::Code::Unimplemented, "{forwarded}");
}

/// Sandbox-manager keeps serving guest reads while it drains, then ends every
/// call still in flight when it hands its socket to the successor. The status
/// carries no drain marker, as the call may have run, so only a call that is
/// safe to run twice may be replayed on the successor.
#[tokio::test]
async fn guest_reads_interrupted_by_a_handoff_are_answered_by_the_successor() {
    let (predecessor, _) = answering_sandbox_manager(
        tonic::Code::Unavailable,
        "sandbox-manager handoff interrupted an in-flight RPC",
    )
    .await;
    let (successor, successor_calls) =
        answering_sandbox_manager(tonic::Code::NotFound, "answered by the successor").await;
    let mut service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(8, 8, 64)).await;
    service.clients =
        crate::clients::BackendClients::with_channel(predecessor).with_sbx_successor(successor);
    let sandbox_id = || SandboxId::new().to_string();

    let reads = [
        (
            "SpacedStat",
            service
                .spaced_stat(Request::new(proto::SpacedStatRequest {
                    sandbox_id: sandbox_id(),
                    ..Default::default()
                }))
                .await
                .map(drop),
        ),
        (
            "SpacedListProcesses",
            service
                .spaced_list_processes(Request::new(proto::SpacedListProcessesRequest {
                    sandbox_id: sandbox_id(),
                    ..Default::default()
                }))
                .await
                .map(drop),
        ),
        (
            "SpacedNormalizeWatchRoot",
            service
                .spaced_normalize_watch_root(Request::new(proto::SpacedNormalizeWatchRootRequest {
                    sandbox_id: sandbox_id(),
                    ..Default::default()
                }))
                .await
                .map(drop),
        ),
        (
            "SpacedGetModifiedFiles",
            service
                .spaced_get_modified_files(Request::new(proto::SpacedGetModifiedFilesRequest {
                    sandbox_id: sandbox_id(),
                    ..Default::default()
                }))
                .await
                .map(drop),
        ),
    ];
    for (method, result) in reads {
        let status = result.unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (tonic::Code::NotFound, "answered by the successor"),
            "{method} was not replayed on the successor"
        );
    }
    assert_eq!(successor_calls.load(Ordering::SeqCst), 4);

    // Calls that change or consume guest state may already have run.
    let writes = [
        (
            "SpacedWriteBatch",
            service
                .spaced_write_batch(Request::new(proto::SpacedWriteBatchRequest {
                    sandbox_id: sandbox_id(),
                    ..Default::default()
                }))
                .await
                .map(drop),
        ),
        (
            "SpacedSendSignal",
            service
                .spaced_send_signal(Request::new(proto::SpacedSendSignalRequest {
                    sandbox_id: sandbox_id(),
                    ..Default::default()
                }))
                .await
                .map(drop),
        ),
        (
            "SpacedGetWatcherEvents",
            service
                .spaced_get_watcher_events(Request::new(proto::SpacedGetWatcherEventsRequest {
                    sandbox_id: sandbox_id(),
                    ..Default::default()
                }))
                .await
                .map(drop),
        ),
    ];
    for (method, result) in writes {
        let status = result.unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (
                tonic::Code::Unavailable,
                "sandbox-manager handoff interrupted an in-flight RPC"
            ),
            "{method} must surface the interruption unchanged"
        );
    }
    assert_eq!(successor_calls.load(Ordering::SeqCst), 4);
}

/// A sandbox-manager whose streams send `items` empty messages and then end
/// with `code` and `message`, as its handoff ends a stream it already
/// answered.
async fn streaming_sandbox_manager(
    items: usize,
    code: tonic::Code,
    message: &'static str,
) -> tonic::transport::Channel {
    struct Frames(std::collections::VecDeque<http_body::Frame<bytes::Bytes>>);
    impl http_body::Body for Frames {
        type Data = bytes::Bytes;
        type Error = std::convert::Infallible;
        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            std::task::Poll::Ready(self.get_mut().0.pop_front().map(Ok))
        }
    }
    let backend = axum::Router::new().fallback(move || async move {
        // An empty message: no compression, zero length.
        let mut frames: std::collections::VecDeque<_> = (0..items)
            .map(|_| http_body::Frame::data(bytes::Bytes::from_static(&[0; 5])))
            .collect();
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", (code as i32).to_string().parse().unwrap());
        trailers.insert("grpc-message", message.parse().unwrap());
        frames.push_back(http_body::Frame::trailers(trailers));
        http::Response::builder()
            .header("content-type", "application/grpc")
            .body(axum::body::Body::new(Frames(frames)))
            .unwrap()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap()
}

/// Sandbox-manager ends the streams it is serving when it hands its socket to
/// the successor, after it already sent their response headers. A listing or
/// a file read that has delivered nothing yet is replayed on the successor.
/// Streams whose first item may take long, or that have side effects, are not.
#[tokio::test]
async fn guest_read_streams_interrupted_before_their_first_item_reach_the_successor() {
    const INTERRUPTED: &str = "sandbox-manager handoff interrupted an in-flight RPC";
    let predecessor = streaming_sandbox_manager(0, tonic::Code::Unavailable, INTERRUPTED).await;
    let (successor, successor_calls) =
        answering_sandbox_manager(tonic::Code::NotFound, "answered by the successor").await;
    let mut service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(8, 8, 64)).await;
    service.clients =
        crate::clients::BackendClients::with_channel(predecessor).with_sbx_successor(successor);
    let sandbox_id = || SandboxId::new().to_string();

    let list = service
        .spaced_list(Request::new(proto::SpacedListRequest {
            sandbox_id: sandbox_id(),
            ..Default::default()
        }))
        .await;
    let read = service
        .spaced_read(Request::new(proto::SpacedReadRequest {
            sandbox_id: sandbox_id(),
            ..Default::default()
        }))
        .await;
    for (method, status) in [
        ("SpacedList", list.map(drop).unwrap_err()),
        ("SpacedRead", read.map(drop).unwrap_err()),
    ] {
        assert_eq!(
            (status.code(), status.message()),
            (tonic::Code::NotFound, "answered by the successor"),
            "{method} was not replayed on the successor"
        );
    }
    assert_eq!(successor_calls.load(Ordering::SeqCst), 2);

    let watch = service
        .spaced_watch(Request::new(proto::SpacedWatchRequest {
            sandbox_id: sandbox_id(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .next()
        .await;
    let connect = service
        .spaced_connect_process(Request::new(proto::SpacedConnectProcessRequest {
            sandbox_id: sandbox_id(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .next()
        .await;
    let start = service
        .spaced_start_process(Request::new(proto::SpacedStartProcessRequest {
            sandbox_id: sandbox_id(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .next()
        .await;
    for (method, first) in [
        ("SpacedWatch", watch.map(|item| item.map(drop))),
        ("SpacedConnectProcess", connect.map(|item| item.map(drop))),
        ("SpacedStartProcess", start.map(|item| item.map(drop))),
    ] {
        let status = first.unwrap().unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (tonic::Code::Unavailable, INTERRUPTED),
            "{method} must surface the interruption unchanged"
        );
    }
    assert_eq!(successor_calls.load(Ordering::SeqCst), 2);
}

/// The guest read streams `rpc` names, on `service`, as streams of unit items.
async fn open_guest_read_stream(
    service: &WorkerApiService,
    rpc: &str,
) -> Result<PinnedResponseStream<()>, Status> {
    let sandbox_id = SandboxId::new().to_string();
    Ok(match rpc {
        "SpacedList" => pin_stream(
            service
                .spaced_list(Request::new(proto::SpacedListRequest {
                    sandbox_id,
                    ..Default::default()
                }))
                .await?
                .into_inner()
                .map(|item| item.map(drop)),
        ),
        "SpacedRead" => pin_stream(
            service
                .spaced_read(Request::new(proto::SpacedReadRequest {
                    sandbox_id,
                    ..Default::default()
                }))
                .await?
                .into_inner()
                .map(|item| item.map(drop)),
        ),
        _ => unreachable!("not a guest read stream: {rpc}"),
    })
}

/// A guest read stream whose predecessor sends `items` items and then ends
/// with `code`, behind a successor that answers every call `NotFound`.
async fn guest_read_stream_service(
    items: usize,
    code: tonic::Code,
    message: &'static str,
) -> (WorkerApiService, Arc<AtomicUsize>) {
    let predecessor = streaming_sandbox_manager(items, code, message).await;
    let (successor, successor_calls) =
        answering_sandbox_manager(tonic::Code::NotFound, "answered by the successor").await;
    let mut service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(8, 8, 64)).await;
    service.clients =
        crate::clients::BackendClients::with_channel(predecessor).with_sbx_successor(successor);
    (service, successor_calls)
}

/// Once a listing or a file read delivered an item, the successor would
/// deliver it again, so an interruption after it reaches the caller unchanged.
#[tokio::test]
async fn a_guest_read_stream_that_delivered_an_item_is_never_replayed() {
    const INTERRUPTED: &str = "sandbox-manager handoff interrupted an in-flight RPC";
    for rpc in ["SpacedList", "SpacedRead"] {
        let (service, successor_calls) =
            guest_read_stream_service(1, tonic::Code::Unavailable, INTERRUPTED).await;

        let mut items = open_guest_read_stream(&service, rpc).await.unwrap();
        items.next().await.unwrap().unwrap();
        let status = items.next().await.unwrap().unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (tonic::Code::Unavailable, INTERRUPTED),
            "{rpc}"
        );
        assert!(items.next().await.is_none(), "{rpc}");
        assert_eq!(successor_calls.load(Ordering::SeqCst), 0, "{rpc}");
    }
}

/// A first item the read probe would not replay reaches the caller as the
/// stream's first item, and a stream that ends with no items stays empty.
#[tokio::test]
async fn guest_read_streams_pass_through_first_items_that_are_not_replayed() {
    for rpc in ["SpacedList", "SpacedRead"] {
        let (service, successor_calls) =
            guest_read_stream_service(0, tonic::Code::NotFound, "no such file").await;
        let mut items = open_guest_read_stream(&service, rpc).await.unwrap();
        let status = items.next().await.unwrap().unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (tonic::Code::NotFound, "no such file"),
            "{rpc}"
        );
        assert_eq!(successor_calls.load(Ordering::SeqCst), 0, "{rpc}");

        let (service, successor_calls) = guest_read_stream_service(0, tonic::Code::Ok, "").await;
        let mut items = open_guest_read_stream(&service, rpc).await.unwrap();
        assert!(items.next().await.is_none(), "{rpc} is not empty");
        assert_eq!(successor_calls.load(Ordering::SeqCst), 0, "{rpc}");
    }
}

fn service_with_clients(clients: crate::clients::BackendClients) -> WorkerApiService {
    WorkerApiService {
        clients,
        uds_per_sandbox_limiter: UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8),
        service_port_ingress_limiter: shared_service_port_ingress_limiter(),
        resource_status_reader: NodeResourceStatusReader::new(),
        shutdown_token: CancellationToken::new(),
        open_stream_drain_token: CancellationToken::new(),
    }
}

/// A fake node-manager on a Unix socket: holds the socket directory and the
/// server task.
struct FakeNodeManager {
    _dir: tempfile::TempDir,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for FakeNodeManager {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// A node-manager client built as production builds it
/// (`pplx_space_node_mgr_client::connect()`), so a refused redial is retried
/// by the channel itself before node-api's own retry sees it.
async fn node_manager_clients(socket: &std::path::Path) -> crate::clients::BackendClients {
    crate::clients::BackendClients::with_channel(
        pplx_space_common_grpc::connect_uds_channel_with_retrying_redials(
            "node-manager",
            socket,
            tonic::transport::Endpoint::from_static("http://[::]:50051"),
            pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY,
        )
        .await
        .unwrap(),
    )
}

/// Reads HTTP/2 frames from `stream` until the client has sent the headers of
/// a call.
async fn read_until_call_headers(stream: &tokio::net::UnixStream) {
    const PREFACE_LEN: usize = 24;
    const FRAME_HEADER_LEN: usize = 9;
    const HEADERS_FRAME: u8 = 0x1;
    let mut received = Vec::new();
    loop {
        let mut frame = PREFACE_LEN;
        while received.len() >= frame + FRAME_HEADER_LEN {
            if received[frame + 3] == HEADERS_FRAME {
                return;
            }
            let length =
                u32::from_be_bytes([0, received[frame], received[frame + 1], received[frame + 2]])
                    as usize;
            frame += FRAME_HEADER_LEN + length;
        }
        stream.readable().await.unwrap();
        let mut chunk = [0; 4096];
        match stream.try_read(&mut chunk) {
            Ok(0) => panic!("the client closed the connection before calling"),
            Ok(read) => received.extend_from_slice(&chunk[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("reading the call: {error}"),
        }
    }
}

/// A node-manager listener whose first connection is cut once a call arrives
/// on it, as the draining predecessor's connection closes under a call. Every
/// later connection is served. Counts the connections accepted.
struct CuttingFirstConnection {
    listener: tokio::net::UnixListener,
    accepted: Arc<AtomicUsize>,
}

impl axum::serve::Listener for CuttingFirstConnection {
    type Io = tokio::net::UnixStream;
    type Addr = tokio::net::unix::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, addr) = self.listener.accept().await.unwrap();
            if self.accepted.fetch_add(1, Ordering::SeqCst) > 0 {
                return (stream, addr);
            }
            tokio::spawn(async move {
                read_until_call_headers(&stream).await;
                drop(stream);
            });
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

/// A running node-manager that answers its first call with `code` and
/// `message`, and every later one with `Unimplemented`. Counts the calls.
async fn node_manager_answering_once(
    code: tonic::Code,
    message: &'static str,
) -> (
    WorkerApiService,
    FakeNodeManager,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("node-manager.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let clients = node_manager_clients(&socket).await;
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = calls.clone();
    let backend = axum::Router::new().fallback(move || {
        let call = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async move {
            let (code, message) = if call == 0 {
                (code, message)
            } else {
                (tonic::Code::Unimplemented, "")
            };
            http::Response::builder()
                .header("content-type", "application/grpc")
                .header("grpc-status", (code as i32).to_string())
                .header("grpc-message", message)
                .body(axum::body::Body::empty())
                .unwrap()
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    (
        service_with_clients(clients),
        FakeNodeManager { _dir: dir, server },
        calls,
    )
}

fn allow_port_request() -> Request<pplx_space_node_mgr_client::proto::AllowPortRequest> {
    Request::new(pplx_space_node_mgr_client::proto::AllowPortRequest {
        sandbox_id: SandboxId::new().to_string(),
        port: 8080,
        protocol: pplx_space_node_mgr_client::proto::NetworkProtocol::Tcp as i32,
    })
}

// An `Unavailable` that node-manager answers for a reason of its own goes back
// to the caller as sent, not replayed until the restart budget runs out.
#[tokio::test]
async fn a_port_call_returns_an_unavailable_answer_after_one_attempt() {
    const BUSY: &str = "sandbox cleanup or reset is in progress; retry";
    let (service, _node_manager, calls) =
        node_manager_answering_once(tonic::Code::Unavailable, BUSY).await;

    let status = service.allow_port(allow_port_request()).await.unwrap_err();

    assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
    assert_eq!(status.message(), BUSY);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// A draining node-manager's refusal is the restart, so the call is replayed.
#[tokio::test]
async fn a_port_call_retries_a_shutting_down_node_manager() {
    let (service, _node_manager, calls) = node_manager_answering_once(
        tonic::Code::Unavailable,
        pplx_space_node_mgr_client::SHUTTING_DOWN_MESSAGE,
    )
    .await;

    let status = service.allow_port(allow_port_request()).await.unwrap_err();

    assert_eq!(status.code(), tonic::Code::Unimplemented, "{status}");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

// A call cut when the draining node-manager closes its connection is replayed
// on the channel's next connection.
#[tokio::test]
async fn expose_port_replays_a_call_cut_by_a_restarting_node_manager() {
    use pplx_space_node_mgr_client::proto::{ExposePortRequest, NetworkProtocol};
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("node-manager.sock");
    let accepted = Arc::new(AtomicUsize::new(0));
    let listener = CuttingFirstConnection {
        listener: tokio::net::UnixListener::bind(&socket).unwrap(),
        accepted: accepted.clone(),
    };
    let server = tokio::spawn(async move {
        axum::serve(listener, unimplemented_backend())
            .await
            .unwrap()
    });
    let service = service_with_clients(node_manager_clients(&socket).await);
    let _node_manager = FakeNodeManager { _dir: dir, server };

    let forwarded = service
        .expose_port(Request::new(ExposePortRequest {
            sandbox_id: SandboxId::new().to_string(),
            port: 8080,
            protocol: NetworkProtocol::Tcp as i32,
            guest_port: None,
        }))
        .await
        .unwrap_err();

    assert_eq!(forwarded.code(), tonic::Code::Unimplemented, "{forwarded}");
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}

// A port call waits for node-manager's successor even when the socket stays
// unbound for longer than the channel's own redial budget.
#[tokio::test(start_paused = true)]
async fn allow_port_waits_out_an_unbound_window_longer_than_the_redial_budget() {
    let unbound_for = Duration::from_secs(15);
    assert!(unbound_for > pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY.max_elapsed);
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("node-manager.sock");
    let predecessor = tokio::net::UnixListener::bind(&socket).unwrap();
    let service = service_with_clients(node_manager_clients(&socket).await);
    // The predecessor closes its connection and its listener, leaving the
    // socket file refusing dials until the successor replaces it.
    let (connection, _) = predecessor.accept().await.unwrap();
    drop(predecessor);
    drop(connection);
    // Let the channel see its connection close, so the call starts on a redial.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let started_at = tokio::time::Instant::now();
    let successor_socket = socket.clone();
    let server = tokio::spawn(async move {
        tokio::time::sleep(unbound_for).await;
        std::fs::remove_file(&successor_socket).unwrap();
        let listener = tokio::net::UnixListener::bind(&successor_socket).unwrap();
        axum::serve(listener, unimplemented_backend())
            .await
            .unwrap();
    });
    let _node_manager = FakeNodeManager { _dir: dir, server };

    let forwarded = service.allow_port(allow_port_request()).await.unwrap_err();

    assert_eq!(forwarded.code(), tonic::Code::Unimplemented, "{forwarded}");
    assert!(
        started_at.elapsed() >= unbound_for
            && started_at.elapsed() < PEER_RESTART_RETRY_POLICY.max_elapsed,
        "answered after {:?}",
        started_at.elapsed()
    );
}

// An attempt that stalls after refused dials gives up when the restart budget
// runs out, not at a longer caller deadline.
#[tokio::test(start_paused = true)]
async fn a_stalled_port_call_is_bounded_by_the_restart_budget() {
    let mut request = Request::new(());
    request
        .metadata_mut()
        .insert("grpc-timeout", "120S".parse().unwrap());
    let started_at = tokio::time::Instant::now();
    let refused_until = started_at + Duration::from_secs(20);

    let status =
        forward_port_rpc_through_node_manager_restart("allow_port", request, |_| async move {
            if tokio::time::Instant::now() < refused_until {
                let mut refused = Status::unknown("transport error");
                refused.set_source(std::sync::Arc::new(std::io::Error::from(
                    std::io::ErrorKind::ConnectionRefused,
                )));
                return Err(refused);
            }
            std::future::pending::<Result<Response<()>, Status>>().await
        })
        .await
        .unwrap_err();

    assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");
    assert!(
        started_at.elapsed() <= PEER_RESTART_RETRY_POLICY.max_elapsed,
        "gave up after {:?}",
        started_at.elapsed()
    );
}

/// Abandoning an upgrade refuses every later call for it, so only the control
/// plane that requested the upgrade may abandon it.
#[tokio::test]
async fn the_internal_runtime_upgrade_abandon_is_forwarded_only_for_the_control_plane() {
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal;
    let service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await;
    let abandon = || {
        Request::new(proto::AbandonRuntimeUpgradeRequest {
            sandbox_id: SandboxId::new().to_string(),
            operation_id: uuid::Uuid::now_v7().to_string(),
        })
    };

    let mut unprivileged = abandon();
    unprivileged
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
    let denied = WorkerApiInternal::abandon_runtime_upgrade(&service, unprivileged)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied, "{denied}");

    // The fake sandbox-manager answers whatever reaches it with Unimplemented.
    let forwarded = WorkerApiInternal::abandon_runtime_upgrade(&service, abandon())
        .await
        .unwrap_err();
    assert_eq!(forwarded.code(), tonic::Code::Unimplemented, "{forwarded}");
}

#[tokio::test]
async fn preview_receipt_presence_survives_forwarding_and_old_decoders_drop_it() {
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal;
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct OldRequest {}
    #[derive(Clone, PartialEq, Message)]
    struct OldResponse {
        #[prost(message, optional, tag = "1")]
        report: Option<proto::DrainReport>,
    }
    let flagged = proto::PreviewDrainNodeRequest {
        include_orphan_inventory: true,
    };
    let old_forwarded = OldRequest::decode(flagged.encode_to_vec().as_slice())
        .unwrap()
        .encode_to_vec();
    assert!(
        !proto::PreviewDrainNodeRequest::decode(old_forwarded.as_slice())
            .unwrap()
            .include_orphan_inventory
    );
    for full_evidence in [
        None,
        Some(proto::DrainPreviewEvidence {
            orphan_inventory_coverage: Some(proto::DrainOrphanInventoryCoverage {
                gateway_run_dirs: proto::DrainOrphanResourceState::Enumerated.into(),
                root_forward_chain: proto::DrainOrphanResourceState::Absent.into(),
            }),
            ..Default::default()
        }),
    ] {
        let answer = proto::PreviewDrainNodeResponse {
            report: Some(proto::DrainReport::default()),
            full_evidence,
        };
        let (clients, received) = recording_sandbox_manager(Ok(answer.encode_to_vec())).await;
        let service = WorkerApiService {
            clients,
            ..service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await
        };
        let forwarded = WorkerApiInternal::preview_drain_node(&service, Request::new(flagged))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(forwarded, answer);
        assert_eq!(
            proto::PreviewDrainNodeRequest::decode(received.lock().unwrap()[0].1.clone()).unwrap(),
            flagged
        );
        let old = OldResponse::decode(answer.encode_to_vec().as_slice()).unwrap();
        assert_eq!(old.report, answer.report);
        assert!(
            proto::PreviewDrainNodeResponse::decode(old.encode_to_vec().as_slice())
                .unwrap()
                .full_evidence
                .is_none()
        );
    }
}

#[tokio::test]
async fn full_preview_failure_metadata_survives_node_api_forwarding() {
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal;
    use pplx_space_rpc_contracts::drain_node_signals::*;
    for (code, value) in [
        (
            tonic::Code::Unavailable,
            PREVIEW_ORPHAN_INVENTORY_INCOMPLETE,
        ),
        (tonic::Code::Internal, PREVIEW_NODE_READ_FAILED),
        (tonic::Code::Aborted, PREVIEW_RECHECK_REQUIRED),
    ] {
        let mut status = Status::new(code, "preview evidence unavailable");
        status.metadata_mut().insert(
            PREVIEW_EVIDENCE_ERROR_METADATA,
            tonic::metadata::MetadataValue::from_static(value),
        );
        let (clients, received) = recording_sandbox_manager(Err(status)).await;
        let service = WorkerApiService {
            clients,
            ..service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await
        };
        let error = WorkerApiInternal::preview_drain_node(
            &service,
            Request::new(proto::PreviewDrainNodeRequest {
                include_orphan_inventory: true,
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), code);
        assert_eq!(
            received.lock().unwrap().len(),
            1,
            "a marked application failure is not replayed"
        );
        assert_eq!(
            error
                .metadata()
                .get(PREVIEW_EVIDENCE_ERROR_METADATA)
                .unwrap(),
            value
        );
    }
}

/// A sandbox-manager on a Unix socket in `dir`, served by the shared gRPC
/// server builder. `SpacedRead` answers 64 KiB chunks for as long as flow
/// control lets it send; every other call reads its request and answers an
/// empty message.
async fn bulk_read_sandbox_manager(dir: &std::path::Path) -> std::path::PathBuf {
    #[derive(Clone)]
    struct Backend;
    impl tonic::server::NamedService for Backend {
        const NAME: &'static str = "space.sandbox.manager.v1.SandboxManager";
    }
    impl tower::Service<http::Request<tonic::body::Body>> for Backend {
        type Response = http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
            Box::pin(async move {
                let streams = request.uri().path().ends_with("/SpacedRead");
                let mut body = request.into_body();
                while let Some(Ok(_)) =
                    std::future::poll_fn(|cx| http_body::Body::poll_frame(Pin::new(&mut body), cx))
                        .await
                {}
                // A gRPC-framed `FileChunk { data }` of 64 KiB, and an empty message.
                let mut chunk = vec![0, 0, 1, 0, 4, 0x0a, 0x80, 0x80, 0x04];
                chunk.resize(chunk.len() + 64 * 1024, 0xab);
                let chunk = bytes::Bytes::from(chunk);
                let body = if streams {
                    tonic::body::Body::new(axum::body::Body::from_stream(
                        futures_util::stream::repeat_with(move || {
                            Ok::<_, std::convert::Infallible>(chunk.clone())
                        }),
                    ))
                } else {
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
                    tonic::body::Body::new(http_body_util::BodyExt::with_trailers(
                        http_body_util::Full::new(bytes::Bytes::from_static(&[0; 5])),
                        std::future::ready(Some(Ok(trailers))),
                    ))
                };
                Ok(http::Response::builder()
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            })
        }
    }
    let socket = dir.join("sandbox-manager.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    tokio::spawn(
        pplx_space_grpc_server::grpc_server_builder()
            .add_service(Backend)
            .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener)),
    );
    socket
}

/// A streamed read holds the bytes its caller has not read against its
/// HTTP/2 connection's receive window. Reads are opened until one cannot get
/// its first chunk, so their connection has no window left; a unary call
/// still completes because it travels on another connection.
#[tokio::test]
async fn unread_streamed_reads_do_not_hold_up_unary_calls() {
    let dir = tempfile::tempdir().unwrap();
    let socket = bulk_read_sandbox_manager(dir.path()).await;
    let connect = || pplx_space_sbx_mgr_client::connect_channel_at(&socket);
    let service = WorkerApiService::new(
        crate::clients::BackendClients::with_channel(connect().await.unwrap())
            .with_sbx_streams(connect().await.unwrap()),
    );
    let sandbox_id = || uuid::Uuid::now_v7().to_string();
    let mut unread = Vec::new();
    for _ in 0..64 {
        let read = service.spaced_read(Request::new(proto::SpacedReadRequest {
            sandbox_id: sandbox_id(),
            ..Default::default()
        }));
        match tokio::time::timeout(Duration::from_secs(1), read).await {
            Ok(read) => unread.push(read.unwrap()),
            Err(_) => break,
        }
    }
    assert!(unread.len() < 64, "reads never exhausted their connection");
    let state = service.sandbox_state(Request::new(proto::StateRequest {
        sandbox_ids: vec![sandbox_id()],
    }));
    tokio::time::timeout(Duration::from_secs(5), state)
        .await
        .expect("a unary call waited behind unread streamed reads")
        .unwrap();
}

#[tokio::test]
async fn a_read_of_held_volumes_is_refused_until_it_is_built() {
    let service =
        service_with_limiter(UdsPerSandboxLimiter::for_tests_with_reserved(1, 1, 8)).await;

    let status = service
        .get_sandbox_volumes_held(Request::new(Default::default()))
        .await
        .unwrap_err();

    assert_eq!(status.code(), tonic::Code::Unimplemented);
}

/// A node-manager that keeps each call it gets and answers `code`.
async fn recording_node_manager(
    code: tonic::Code,
    message: &'static str,
) -> (
    WorkerApiService,
    FakeNodeManager,
    Arc<std::sync::Mutex<Vec<(String, bytes::Bytes)>>>,
) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("node-manager.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let clients = node_manager_clients(&socket).await;
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = calls.clone();
    let backend = axum::Router::new().fallback(move |uri: http::Uri, body: bytes::Bytes| {
        kept.lock().unwrap().push((uri.path().to_string(), body));
        async move {
            http::Response::builder()
                .header("content-type", "application/grpc")
                .header("grpc-status", (code as i32).to_string())
                .header("grpc-message", message)
                .body(axum::body::Body::empty())
                .unwrap()
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    (
        service_with_clients(clients),
        FakeNodeManager { _dir: dir, server },
        calls,
    )
}

fn manager_attach_request() -> pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeRequest {
    pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeRequest {
        sandbox_id: "sbx".into(),
        attachment_id: "attachment".into(),
        fencing_token: 7,
        first_send_of_attachment: true,
        ..Default::default()
    }
}

/// An attach says whether it is the first send of its attachment, so no layer
/// may send it a second time, whatever the first one ran into.
#[tokio::test]
async fn an_attach_through_the_client_reaches_the_sandbox_manager_once_and_unchanged() {
    use prost::Message as _;
    let tokens = tempfile::tempdir().unwrap();
    let token = tokens.path().join("node-api.token");
    std::fs::write(&token, "volume-forward-test-token").unwrap();
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        ("SPACE_NODE_API_TOKEN_PATH", Some(token.as_os_str())),
    ]) {
        return;
    }
    // What a restarting backend answers, which other calls retry. The fake
    // serves the sandbox-manager's calls on the same connection.
    let (service, _node, calls) = recording_node_manager(
        tonic::Code::Unavailable,
        pplx_space_node_mgr_client::SHUTTING_DOWN_MESSAGE,
    )
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(crate::proto::worker_api_server::WorkerApiServer::new(
                service,
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client =
        pplx_space_node_api_client::connected::RuntimeClient::new(channel, address.to_string());

    let status = client
        .attach_running_sandbox_volume_once(manager_attach_request(), Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap_err();

    assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].0,
        "/space.sandbox.manager.v1.SandboxManager/AttachSandboxVolume"
    );
    // Past the five bytes that frame a gRPC message.
    let sent =
        pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeRequest::decode(&calls[0].1[5..])
            .unwrap();
    assert_eq!(sent, manager_attach_request());
    server.abort();
}

#[tokio::test]
async fn a_node_volume_call_is_passed_on_only_for_the_control_plane() {
    let (service, _node, calls) = recording_node_manager(tonic::Code::Unimplemented, "").await;
    let mut unprivileged = Request::new(manager_attach_request());
    unprivileged
        .extensions_mut()
        .insert(pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test());

    let denied = service
        .attach_running_sandbox_volume(unprivileged)
        .await
        .unwrap_err();

    assert_eq!(denied.code(), tonic::Code::PermissionDenied, "{denied}");
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_volume_questions_reach_the_node_only_for_the_control_plane() {
    use pplx_space_node_mgr_client::proto::{
        ListHeldVolumeFilesRequest, SettleVolumeAttachmentsRequest,
    };
    let (service, _node, calls) = recording_node_manager(tonic::Code::Unimplemented, "").await;
    let unprivileged =
        pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test;

    let mut settle = Request::new(SettleVolumeAttachmentsRequest::default());
    settle.extensions_mut().insert(unprivileged());
    let mut list = Request::new(ListHeldVolumeFilesRequest::default());
    list.extensions_mut().insert(unprivileged());
    let settle = service.settle_volume_attachments(settle).await.unwrap_err();
    let list = service.list_held_volume_files(list).await.unwrap_err();
    assert_eq!(settle.code(), tonic::Code::PermissionDenied, "{settle}");
    assert_eq!(list.code(), tonic::Code::PermissionDenied, "{list}");
    assert!(calls.lock().unwrap().is_empty());
}

macro_rules! each_node_volume_call {
    ($run:ident) => {
        $run!(attach_running_sandbox_volume, attach_running_sandbox_volume_once, "AttachSandboxVolume",
            pplx_space_sbx_mgr_client, "space.sandbox.manager.v1.SandboxManager",
            AttachSandboxVolumeRequest, { sandbox_id: "sbx".into(), fencing_token: 7 });
        $run!(settle_volume_attachments, settle_volume_attachments_once, "SettleVolumeAttachments",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            SettleVolumeAttachmentsRequest, { sandbox_id: "sbx".into(), vm_run_id: "run".into() });
        $run!(list_held_volume_files, list_held_volume_files_once, "ListHeldVolumeFiles",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            ListHeldVolumeFilesRequest, { });
        $run!(release_volume, release_volume_once, "ReleaseVolume",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            ReleaseVolumeRequest, { volume_id: "vol".into(), delete_token: 9 });
        $run!(test_sandbox_save, test_sandbox_save_once, "TestSandboxSave",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            TestSandboxSaveRequest, { sandbox_id: "sbx".into(), flush: true });
        $run!(seal_sandbox_volumes, seal_sandbox_volumes_once, "SealSandboxVolumes",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            SealSandboxVolumesRequest, { sandbox_id: "sbx".into(), save_id: "save".into() });
        $run!(sync_sandbox_devices, sync_sandbox_devices_once, "SyncSandboxDevices",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            SyncSandboxDevicesRequest, { sandbox_id: "sbx".into() });
        $run!(get_sandbox_save_rows, get_sandbox_save_rows_once, "GetSandboxSaveRows",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            GetSandboxSaveRowsRequest, { sandbox_id: "sbx".into(), wait: true });
        $run!(record_volume_saved, record_volume_saved_once, "RecordVolumeSaved",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            RecordVolumeSavedRequest, { sandbox_id: "sbx".into(), volume_id: "vol".into() });
        $run!(record_volume_save_refused, record_volume_save_refused_once, "RecordVolumeSaveRefused",
            pplx_space_node_mgr_client, "space.node.v1.NodeManager",
            RecordVolumeSaveRefusedRequest, { sandbox_id: "sbx".into(), bar_attachment: true });
    };
}

/// Every retryable code, for each forwarded volume call: the backend gets exactly one
/// call, at its own path, with the request unchanged, and the caller gets the
/// backend's code.
#[tokio::test]
async fn each_volume_call_reaches_the_node_once_and_unchanged() {
    use prost::Message as _;
    let tokens = tempfile::tempdir().unwrap();
    let token = tokens.path().join("node-api.token");
    std::fs::write(&token, "volume-forward-test-token").unwrap();
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        ("SPACE_NODE_API_TOKEN_PATH", Some(token.as_os_str())),
    ]) {
        return;
    }
    for (code, message) in [
        (
            tonic::Code::Unavailable,
            pplx_space_node_mgr_client::SHUTTING_DOWN_MESSAGE,
        ),
        (tonic::Code::Unavailable, "connection reset"),
        (tonic::Code::ResourceExhausted, "busy"),
        (tonic::Code::Aborted, "aborted"),
        (tonic::Code::DeadlineExceeded, "late"),
        (tonic::Code::Unknown, "transport error"),
        // An old node-manager that has none of the calls.
        (tonic::Code::Unimplemented, ""),
    ] {
        let (service, _node, calls) = recording_node_manager(code, message).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(crate::proto::worker_api_server::WorkerApiServer::new(
                    service,
                ))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client =
            pplx_space_node_api_client::connected::RuntimeClient::new(channel, address.to_string());
        let mut sent = 0usize;
        macro_rules! one {
            ($method:ident, $once:ident, $rpc:literal, $backend:ident, $path:literal, $request:ident, { $($field:ident : $value:expr),* }) => {{
                #[allow(
                    clippy::needless_update,
                    reason = "some calls name every field of their request, the others need the base"
                )]
                let request = $backend::proto::$request {
                    $($field: $value,)*
                    ..Default::default()
                };
                let status = client
                    .$once(request.clone(), Duration::from_secs(10))
                    .await
                    .unwrap()
                    .unwrap_err();
                assert_eq!(status.code(), code, "{}: {status}", $rpc);
                sent += 1;
                let calls = calls.lock().unwrap();
                assert_eq!(calls.len(), sent, "{} under {code:?}", $rpc);
                assert_eq!(calls[sent - 1].0, concat!("/", $path, "/", $rpc));
                let got = $backend::proto::$request::decode(
                    &calls[sent - 1].1[5..],
                )
                .unwrap();
                assert_eq!(got, request, "{}", $rpc);
            }};
        }
        each_node_volume_call!(one);
        assert_eq!(sent, 10);
        server.abort();
    }
}

/// None of these calls is passed on for a caller that is not the control
/// plane, and the denial names the call.
#[tokio::test]
async fn each_volume_call_is_denied_by_name_to_another_caller() {
    let (service, _node, calls) = recording_node_manager(tonic::Code::Unavailable, "").await;
    let mut denied = 0usize;
    macro_rules! one {
        ($method:ident, $once:ident, $rpc:literal, $backend:ident, $path:literal, $request:ident, { $($field:ident : $value:expr),* }) => {{
            #[allow(
                clippy::needless_update,
                reason = "some calls name every field of their request, the others need the base"
            )]
            let mut request = Request::new($backend::proto::$request {
                $($field: $value,)*
                ..Default::default()
            });
            request.extensions_mut().insert(
                pplx_space_rpc_auth::NodeApiAuthenticatedCaller::unprivileged_workload_for_test(),
            );
            let status = service.$method(request).await.unwrap_err();
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status}");
            // The one call whose WorkerApi name is not the backend's.
            let called = match $rpc {
                "AttachSandboxVolume" => "AttachRunningSandboxVolume",
                same => same,
            };
            assert!(status.message().contains(called), "{status}");
            denied += 1;
        }};
    }
    each_node_volume_call!(one);
    assert_eq!(denied, 10);
    assert!(calls.lock().unwrap().is_empty());
}

/// The bytes of a caller that has none of the new fields.
#[test]
fn an_old_callers_attach_is_read_with_the_new_fields_at_their_defaults() {
    use prost::Message as _;
    // Field 1, a string of three bytes, and nothing else.
    let old =
        pplx_space_node_mgr_client::proto::AttachSandboxVolumeRequest::decode(&b"\x0a\x03sbx"[..])
            .unwrap();
    assert_eq!(old.sandbox_id, "sbx");
    assert_eq!(old.write_start, 0);
    assert!(old.go_on_from_attachment_id.is_empty());
    assert!(!old.first_send_of_attachment);
}

/// node-manager is given five minutes for a volume call, so that it answers
/// first, and a caller that allows less still ends the call to it sooner.
#[tokio::test]
async fn a_volume_call_gives_the_node_five_minutes_unless_the_caller_gives_less() {
    struct Ended(tokio::sync::mpsc::UnboundedSender<()>);
    impl Drop for Ended {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    fn timeout_of(value: &str) -> Duration {
        let (digits, unit) = value.split_at(value.len() - 1);
        let digits: u64 = digits.parse().unwrap();
        match unit {
            "H" => Duration::from_secs(digits * 3600),
            "M" => Duration::from_secs(digits * 60),
            "S" => Duration::from_secs(digits),
            "m" => Duration::from_millis(digits),
            "u" => Duration::from_micros(digits),
            "n" => Duration::from_nanos(digits),
            unit => panic!("grpc-timeout unit {unit}"),
        }
    }

    let tokens = tempfile::tempdir().unwrap();
    let token = tokens.path().join("node-api.token");
    std::fs::write(&token, "volume-forward-test-token").unwrap();
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        ("SPACE_NODE_API_TOKEN_PATH", Some(token.as_os_str())),
    ]) {
        return;
    }

    // A node-manager that never answers, and says what it was given and when
    // the call to it was dropped.
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("node-manager.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let clients = node_manager_clients(&socket).await;
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let (ended, mut ends) = tokio::sync::mpsc::unbounded_channel();
    let backend = axum::Router::new().fallback(move |headers: http::HeaderMap| {
        let given = headers
            .get("grpc-timeout")
            .map(|value| value.to_str().unwrap().to_owned());
        sent.send(given).unwrap();
        let ended = Ended(ended.clone());
        async move {
            let _ended = ended;
            std::future::pending::<()>().await
        }
    });
    let node_manager = tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    let _node_manager = FakeNodeManager {
        _dir: dir,
        server: node_manager,
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(crate::proto::worker_api_server::WorkerApiServer::new(
                service_with_clients(clients),
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client =
        pplx_space_node_api_client::connected::RuntimeClient::new(channel, address.to_string());

    macro_rules! limited {
        ($once:ident, $request:ty) => {{
            // A caller with far longer than the limit: node-manager gets the limit.
            let patient = client.$once(<$request>::default(), Duration::from_secs(3600));
            let given = tokio::select! {
                answered = patient => panic!("{} was answered: {answered:?}", stringify!($once)),
                given = tokio::time::timeout(Duration::from_secs(60), received.recv()) => {
                    given.expect("no call reached node-manager").unwrap()
                }
            };
            let given = given.expect("node-manager was given no grpc-timeout");
            assert_eq!(
                timeout_of(&given),
                Duration::from_secs(300),
                "{}: {given}",
                stringify!($once)
            );
            tokio::time::timeout(Duration::from_secs(30), ends.recv())
                .await
                .expect("the abandoned call to node-manager did not end");

            // A caller with less: the call to node-manager ends with the caller's.
            let limit = Duration::from_secs(2);
            let mut hurried = std::pin::pin!(client.$once(<$request>::default(), limit));
            tokio::select! {
                answered = &mut hurried => panic!("{} was answered: {answered:?}", stringify!($once)),
                given = tokio::time::timeout(Duration::from_secs(60), received.recv()) => {
                    given.expect("no call reached node-manager").unwrap();
                }
            }
            // The clock stands still only for the step: the sockets below need real time.
            tokio::time::pause();
            tokio::time::advance(limit).await;
            tokio::time::resume();
            let status = tokio::time::timeout(Duration::from_secs(30), hurried)
                .await
                .expect("the call outlived its own limit")
                .unwrap()
                .unwrap_err();
            tokio::time::timeout(Duration::from_secs(30), ends.recv())
                .await
                .expect("the call to node-manager outlived the caller's limit");
            assert!(
                matches!(
                    status.code(),
                    tonic::Code::Cancelled | tonic::Code::DeadlineExceeded
                ),
                "{}: {status}",
                stringify!($once)
            );
        }};
    }
    limited!(
        release_volume_once,
        pplx_space_node_mgr_client::proto::ReleaseVolumeRequest
    );
    limited!(
        attach_running_sandbox_volume_once,
        pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeRequest
    );
    server.abort();
}
