use crate::fixture::HostFixture;
use crate::mock_bridge_guest::{
    MockBridgeGuest, start_mock_bridge_guest, start_mock_bridge_guest_with_service,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[tokio::test]
async fn interactive_effects_are_single_attempt_after_lost_reply() {
    for resize in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("guest.sock");
        let accepted = Arc::new(AtomicUsize::new(0));
        let bridge = start_mock_bridge_guest_with_service(
            socket.clone(),
            MockBridgeGuest {
                interactive_process_control_calls: Some(accepted.clone()),
                input_reply_error: Some(tonic::Code::Unavailable),
                resize_fail_once: resize,
                ..Default::default()
            },
        )
        .await;
        let fixture = HostFixture::start(Some(socket)).await;
        let client = fixture.client().await;
        client
            .wait_ready(std::time::Duration::from_secs(1))
            .await
            .expect("ready");
        let result = if resize {
            client
                .resize_pty(
                    "proc-1".into(),
                    pplx_space_spaced_host_client::proto::PtySize { rows: 24, cols: 80 },
                )
                .await
                .map(|_| ())
        } else {
            client
                .send_input("proc-1".into(), b"once".to_vec())
                .await
                .map(|_| ())
        };
        assert_eq!(
            result.expect_err("ambiguous outcome").code(),
            tonic::Code::Unavailable
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        fixture.stop().await;
        bridge.abort();
    }
}
#[tokio::test]
async fn process_validation_is_terminal_before_guest_connection() {
    use pplx_space_spaced_host_client::proto::{
        ConnectProcessRequest, StartRequest, process_client::ProcessClient,
    };
    let fixture = HostFixture::start(None).await;
    fixture.client().await;
    let channel = pplx_space_common_grpc::connect_uds_channel("test host", &fixture.socket_path)
        .await
        .unwrap();
    let mut client = ProcessClient::new(channel);
    let invalid_start = client.start(StartRequest::default()).await.unwrap_err();
    let invalid_connect = client
        .connect_process(ConnectProcessRequest::default())
        .await
        .unwrap_err();
    for error in [invalid_start, invalid_connect] {
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(pplx_space_rpc_status_protocol::is_terminal_guest_process_error(&error));
    }
    fixture.stop().await;
}

#[tokio::test]
async fn confined_launch_requires_negotiation_and_an_adequate_ack() {
    use pplx_space_spaced_guest_protocol::proto::{
        operations::{ConfinementAck, ConfinementProfile, LaunchConfinement},
        platform::{GuestOperation, GuestSetting},
    };
    use pplx_space_spaced_host_client::StartProcessOptions;
    for supported in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let socket = temp.path().join("guest.sock");
        let mut platform =
            pplx_space_spaced_guest_protocol::platform::GuestPlatform::linux().wire();
        if supported {
            platform
                .operations
                .push(GuestOperation::ProcessConfinement as i32);
            platform
                .supported_settings
                .push(GuestSetting::Confinement as i32);
        }
        let bridge = start_mock_bridge_guest_with_service(
            socket.clone(),
            MockBridgeGuest {
                platform: Some(platform),
                ..Default::default()
            },
        )
        .await;
        let fixture = HostFixture::start(Some(socket)).await;
        let client = fixture.client().await;
        client
            .wait_ready(std::time::Duration::from_secs(1))
            .await
            .unwrap();
        let mut options = StartProcessOptions {
            idempotency_key: Some(
                pplx_space_guest_process::IdempotencyKey::parse("start-key").unwrap(),
            ),
            ..StartProcessOptions::new(
                pplx_space_guest_process::ProcessCommand::new(vec!["echo".into(), "hello".into()])
                    .unwrap(),
            )
        };
        let limits = Some(ConfinementProfile {
            read_only: vec!["/data".into()],
            allow_rpc_only: true,
            ..Default::default()
        });
        let strict = client
            .configure_confined_guest(ConfinementProfile::default(), 7)
            .await
            .unwrap_err();
        assert_eq!(strict.code(), tonic::Code::FailedPrecondition);
        let ack = if supported {
            let profile = ConfinementProfile {
                allow_rpc_only: true,
                execute: vec!["/bin/sh".into()],
                ..Default::default()
            };
            let ack = client
                .configure_confined_guest(profile.clone(), 7)
                .await
                .unwrap();
            for (change, generation) in [(profile.clone(), 8), (limits.clone().unwrap(), 7)] {
                assert_eq!(
                    client
                        .configure_confined_guest(change, generation)
                        .await
                        .unwrap_err()
                        .code(),
                    tonic::Code::FailedPrecondition
                );
            }
            assert_eq!(
                client.configure_confined_guest(profile, 7).await.unwrap(),
                ack
            );
            ack
        } else {
            ConfinementAck::default()
        };
        options.confinement = Some(LaunchConfinement {
            expected: Some(ack),
            limits,
        });
        if supported {
            let mut stream = client
                .start_process_stream_with_options(options)
                .await
                .unwrap();
            assert_eq!(
                stream.message().await.unwrap().unwrap().process_id,
                "proc-1"
            );
        } else {
            let mut created = StartProcessOptions::new(
                pplx_space_guest_process::ProcessCommand::new(vec!["echo".into()]).unwrap(),
            );
            created.confinement = options.confinement.clone();
            let refused = client.create_process(created).await.unwrap_err();
            assert!(
                pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(&refused)
                    .is_some()
            );
            let error = client
                .start_process_stream_with_options(options)
                .await
                .unwrap_err();
            assert!(
                pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(&error)
                    .is_some()
            );
        }
        fixture.stop().await;
        bridge.abort();
    }
}

#[tokio::test]
async fn process_start_relays_to_guest_bridge() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket = temp_dir.path().join("spaced-bridge-guest.sock");
    let bridge_task = start_mock_bridge_guest(bridge_guest_socket.clone()).await;
    let fixture = HostFixture::start(Some(bridge_guest_socket)).await;
    let client = fixture.client().await;
    client
        .wait_ready(std::time::Duration::from_secs(1))
        .await
        .expect("wait ready response");

    let mut stream = client
        .start_process_stream_with_options(pplx_space_spaced_host_client::StartProcessOptions {
            idempotency_key: Some(
                pplx_space_guest_process::IdempotencyKey::parse("start-key").unwrap(),
            ),
            ..pplx_space_spaced_host_client::StartProcessOptions::new(
                pplx_space_guest_process::ProcessCommand::new(vec!["echo".into(), "hello".into()])
                    .unwrap(),
            )
        })
        .await
        .expect("start response");
    let mut events = Vec::new();
    while let Some(event) = stream.message().await.expect("event") {
        events.push(event);
    }
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].process_id, "proc-1");

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
async fn process_start_forwards_assigned_process_id_to_guest_bridge() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket = temp_dir.path().join("spaced-bridge-guest.sock");
    let bridge_task = start_mock_bridge_guest(bridge_guest_socket.clone()).await;
    let fixture = HostFixture::start(Some(bridge_guest_socket)).await;
    let client = fixture.client().await;
    client
        .wait_ready(std::time::Duration::from_secs(1))
        .await
        .expect("wait ready response");

    let assigned = pplx_space_guest_process::ProcessId::parse("assigned-proc").unwrap();
    let mut stream = client
        .start_process_stream_with_options(pplx_space_spaced_host_client::StartProcessOptions {
            idempotency_key: Some(
                pplx_space_guest_process::IdempotencyKey::parse("start-key").unwrap(),
            ),
            process_id: Some(assigned.clone()),
            ..pplx_space_spaced_host_client::StartProcessOptions::new(
                pplx_space_guest_process::ProcessCommand::new(vec!["echo".into(), "hello".into()])
                    .unwrap(),
            )
        })
        .await
        .expect("start response");
    let mut events = Vec::new();
    while let Some(event) = stream.message().await.expect("event") {
        events.push(event);
    }
    // The mock echoes what it received, so this fails if the assigned id is
    // dropped anywhere in the host client's request build.
    assert!(!events.is_empty());
    for event in &events {
        assert_eq!(event.process_id, assigned.as_str());
    }

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
// SPACED_COMPAT_REMOVE_WHEN_MIN_GUEST_0_1_2: retire with the host capability gate.
async fn process_interactive_control_rejects_legacy_guest_version_without_forwarding() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket = temp_dir.path().join("spaced-bridge-guest.sock");
    let interactive_calls = Arc::new(AtomicUsize::new(0));
    let bridge_task = start_mock_bridge_guest_with_service(
        bridge_guest_socket.clone(),
        MockBridgeGuest {
            version: "0.1.1",
            interactive_process_control_calls: Some(interactive_calls.clone()),
            ..MockBridgeGuest::default()
        },
    )
    .await;
    let fixture = HostFixture::start(Some(bridge_guest_socket)).await;
    let client = fixture.client().await;
    client
        .wait_ready(std::time::Duration::from_secs(1))
        .await
        .expect("wait ready response");

    for (operation, error) in [
        (
            "SendInput",
            client
                .send_input("proc-1".into(), b"hello stdin\n".to_vec())
                .await
                .expect_err("legacy guest must reject send input"),
        ),
        (
            "CloseStdin",
            client
                .close_stdin("proc-1".into())
                .await
                .expect_err("legacy guest must reject close stdin"),
        ),
        (
            "ResizePty",
            client
                .resize_pty(
                    "proc-1".into(),
                    pplx_space_spaced_host_client::proto::PtySize { rows: 24, cols: 80 },
                )
                .await
                .expect_err("legacy guest must reject resize pty"),
        ),
    ] {
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains(operation));
        assert!(error.message().contains("0.1.1"));
        assert!(error.message().contains("0.1.2 or newer"));
        assert_eq!(
            pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(&error)
                .map(|unsupported| unsupported.capability),
            Some(pplx_space_guest_capability::GuestCapability::InteractiveProcessControl)
        );
    }

    assert_eq!(interactive_calls.load(Ordering::SeqCst), 0);

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
async fn interactive_control_readiness_refresh_relays_guest_status_without_not_ready_mark() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket = temp_dir.path().join("spaced-bridge-guest.sock");
    let interactive_calls = Arc::new(AtomicUsize::new(0));
    let bridge_task = start_mock_bridge_guest_with_service(
        bridge_guest_socket.clone(),
        MockBridgeGuest {
            wait_ready_not_ready_mark: true,
            interactive_process_control_calls: Some(interactive_calls.clone()),
            ..MockBridgeGuest::default()
        },
    )
    .await;
    let fixture = HostFixture::start(Some(bridge_guest_socket)).await;
    let client = fixture.client().await;

    // No WaitReady first: SendInput refreshes readiness itself and returns
    // the guest's answer.
    let error = client
        .send_input("proc-1".into(), b"hello stdin\n".to_vec())
        .await
        .expect_err("guest readiness refusal is returned");
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(error.message(), "guest marked itself not ready");
    assert_eq!(
        pplx_space_common_grpc::RetryableNotReady::from_status(&error),
        None
    );
    assert_eq!(interactive_calls.load(Ordering::SeqCst), 0);

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
async fn process_connect_and_kill_relay_to_guest_bridge() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket = temp_dir.path().join("spaced-bridge-guest.sock");
    let bridge_task = start_mock_bridge_guest(bridge_guest_socket.clone()).await;
    let fixture = HostFixture::start(Some(bridge_guest_socket)).await;
    let client = fixture.client().await;

    let mut events = client
        .connect_process_stream_with_cursor("proc-1".into(), None, None, false)
        .await
        .expect("connect response");
    assert_eq!(
        events.message().await.unwrap().unwrap().process_id,
        "proc-1"
    );
    assert!(events.message().await.unwrap().is_none());

    client
        .send_input("proc-1".into(), b"hello stdin\n".to_vec())
        .await
        .expect("send input response");
    client
        .close_stdin("proc-1".into())
        .await
        .expect("close stdin response");
    client
        .kill_process("proc-1".into())
        .await
        .expect("kill response");

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
async fn readiness_only_guest_cannot_gain_operations_from_its_version() {
    for ready in [false, true] {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket = temp_dir.path().join("bridge.sock");
        let calls = Arc::new(AtomicUsize::new(0));
        let mut platform =
            pplx_space_spaced_guest_protocol::platform::GuestPlatform::linux().wire();
        platform.operations.clear();
        let task = start_mock_bridge_guest_with_service(
            socket.clone(),
            MockBridgeGuest {
                platform: Some(platform),
                ready,
                interactive_process_control_calls: Some(calls.clone()),
                ..MockBridgeGuest::default()
            },
        )
        .await;
        let fixture = HostFixture::start(Some(socket)).await;
        let client = fixture.client().await;
        if ready {
            client
                .wait_ready(std::time::Duration::from_secs(1))
                .await
                .unwrap();
        }
        let error = client
            .send_input("proc-1".into(), b"hello stdin\n".to_vec())
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(&error)
                .map(|unsupported| unsupported.capability),
            Some(pplx_space_guest_capability::GuestCapability::PlatformOperations)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        fixture.stop().await;
        task.abort();
    }
}

#[tokio::test]
async fn operation_connection_does_not_inherit_readiness_capabilities() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("guest.sock");
    let withdrawn = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let task = start_mock_bridge_guest_with_service(
        socket.clone(),
        MockBridgeGuest {
            platform: Some(
                pplx_space_spaced_guest_protocol::platform::GuestPlatform::linux().wire(),
            ),
            platform_withdrawn: Some(withdrawn.clone()),
            interactive_process_control_calls: Some(calls.clone()),
            ..Default::default()
        },
    )
    .await;
    let fixture = HostFixture::start(Some(socket)).await;
    let client = fixture.client().await;
    client
        .wait_ready(std::time::Duration::from_secs(1))
        .await
        .unwrap();
    // Readiness previously observed process support on the metadata connection.
    // The new operation connection must obtain and enforce its own observation.
    withdrawn.store(true, Ordering::SeqCst);
    let error = client
        .send_input("proc-1".into(), b"hello stdin\n".to_vec())
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(&error).is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    fixture.stop().await;
    task.abort();
}

// An older guest has no created processes and does not read the opener that
// carries a write's `mode`. The host refuses a request that needs one of
// them, and still runs those that do not.
#[tokio::test]
async fn opt_in_requests_are_refused_for_a_guest_that_cannot_honour_them() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("bridge.sock");
    let task =
        start_mock_bridge_guest_with_service(socket.clone(), MockBridgeGuest::default()).await;
    let fixture = HostFixture::start(Some(socket)).await;
    let client = fixture.client().await;
    let options = || {
        let command = vec!["echo".to_owned(), "hello".to_owned()];
        pplx_space_spaced_host_client::StartProcessOptions::new(
            pplx_space_guest_process::ProcessCommand::new(command).expect("command"),
        )
    };
    let write = |mode| {
        let data = futures_util::stream::iter([Ok(b"hello".to_vec())]);
        client.write_stream_with_idempotency("/tmp/test-file".into(), false, None, None, mode, data)
    };
    let start = client
        .start_process_stream_with_options(pplx_space_spaced_host_client::StartProcessOptions {
            idempotency_key: Some("start-key".parse().expect("key")),
            ..options()
        })
        .await;
    assert!(start.is_ok(), "{start:?}");
    write(None).await.expect("a write without a mode");
    let process_id = pplx_space_guest_process::ProcessId::new();
    for (name, result) in [
        ("create", client.create_process(options()).await.map(drop)),
        (
            "start",
            client
                .start_created_process_stream(&process_id)
                .await
                .map(drop),
        ),
        (
            "inspect",
            client.inspect_process(&process_id).await.map(drop),
        ),
        ("write mode", write(Some(0o600)).await.map(drop)),
    ] {
        let refused = result
            .as_ref()
            .err()
            .and_then(pplx_space_guest_capability::GuestCapabilityUnsupported::from_status);
        assert!(refused.is_some(), "{name}: {result:?}");
    }
    fixture.stop().await;
    task.abort();
}
