use crate::fixture::HostFixture;
use crate::mock_bridge_guest::start_mock_bridge_guest;
use crate::mock_bridge_guest::{MockBridgeGuest, start_mock_bridge_guest_with_service};
use crate::time::timestamp_from_millis;
use std::time::Duration;

#[rstest::rstest]
#[case::canonical(None)]
#[case::unimplemented(Some(tonic::Code::Unimplemented))]
#[case::permission_denied(Some(tonic::Code::PermissionDenied))]
#[case::unavailable(Some(tonic::Code::Unavailable))]
#[tokio::test]
async fn metadata_fallback_only_on_opening_unimplemented(
    #[case] opening_error: Option<tonic::Code>,
) {
    use crate::mock_bridge_guest::{MockBridgeGuest, start_mock_bridge_guest_with_service};
    use futures_util::StreamExt;
    use tonic::Code;

    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("guest.sock");
    let bridge = start_mock_bridge_guest_with_service(
        socket.clone(),
        MockBridgeGuest {
            metadata_open_error: opening_error,
            list_body_error: true,
            ..Default::default()
        },
    )
    .await;
    let fixture = HostFixture::start(Some(socket)).await;
    let mut client = fixture.client().await;
    if opening_error == Some(Code::Unavailable) {
        // The relay already retries this retryable code within its own
        // budget; observe that verdict once rather than once per client retry.
        let config = pplx_space_spaced_host_client::SpacedHostClientConfig::new()
            .with_socket_path(fixture.socket_path.clone())
            .with_command_retry_policy(pplx_space_spaced_client::RetryPolicy::none());
        client = pplx_space_spaced_host_client::SpacedHostClient::new_with_config(config)
            .await
            .unwrap();
    }
    let stat = client.stat("/tmp/test-file".into()).await;
    let list = client
        .list_stream_with_depth_as_user("/tmp/test-dir".into(), Some(1), None)
        .await;
    if opening_error == Some(Code::Unimplemented) {
        let info = stat.expect("legacy stat").info.expect("stat info");
        assert_eq!(info.path, "/tmp/test-file");
        assert_eq!(info.size_bytes, 123);
        assert_eq!(info.mode, 0o100644);
        assert_eq!(info.modified_at, Some(timestamp_from_millis(1_000)));
        let entries = list.expect("legacy list").collect::<Vec<_>>().await;
        let entries = entries
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("entries");
        assert_eq!(entries.len(), 2);
        for (entry, name, kind) in [
            (
                &entries[0],
                "a.txt",
                pplx_space_spaced_host_client::proto::FileType::File,
            ),
            (
                &entries[1],
                "nested",
                pplx_space_spaced_host_client::proto::FileType::Directory,
            ),
        ] {
            assert_eq!(entry.name.as_deref(), Some(name));
            assert_eq!(entry.path, format!("/tmp/test-dir/{name}"));
            assert_eq!(entry.file_type(), kind);
        }
    } else if let Some(code) = opening_error {
        assert_eq!(stat.unwrap_err().code(), code);
        assert_eq!(list.expect_err("no legacy fallback").code(), code);
    } else {
        assert_eq!(stat.unwrap().info.unwrap().size_bytes, 321);
        let mut list = list.unwrap();
        assert_eq!(
            list.next().await.unwrap().unwrap().name.as_deref(),
            Some("canonical.txt")
        );
        assert_eq!(
            list.next().await.unwrap().unwrap_err().code(),
            Code::Unimplemented
        );
        assert!(
            list.next().await.is_none(),
            "a started stream is never replayed"
        );
    }
    fixture.stop().await;
    bridge.abort();
}

/// A real guest service serving its bridge on `socket`, running filesystem
/// operations as the current account. Only the Linux guest is qualified;
/// macOS builds advertise no operations instead of impersonating Linux.
#[cfg(target_os = "linux")]
struct Guest {
    shutdown: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<Result<(), pplx_space_spaced_guest_server::RunGuestServerError>>,
}

#[cfg(target_os = "linux")]
impl Guest {
    async fn start(directory: &std::path::Path, socket: &std::path::Path) -> Self {
        use pplx_space_guest_process::GuestUserName;
        use pplx_space_spaced_guest_server::{
            FilesystemExecutionMode, HostConnectorType, SpacedGuestService,
            SpacedGuestServiceConfig,
        };
        let account = tokio::process::Command::new("id")
            .arg("-un")
            .output()
            .await
            .expect("current account");
        assert!(account.status.success());
        let user = GuestUserName::parse(
            String::from_utf8(account.stdout)
                .expect("account name")
                .trim(),
        )
        .expect("user");
        let shutdown = tokio_util::sync::CancellationToken::new();
        let guest = SpacedGuestService::with_config(
            shutdown.clone(),
            SpacedGuestServiceConfig {
                default_operation_user: user,
                filesystem_execution: FilesystemExecutionMode::Direct,
                host_connector_type: HostConnectorType::Uds(directory.join("unused.sock")),
                local_socket_path: None,
                bridge_socket_path: Some(socket.to_path_buf()),
                ..Default::default()
            },
        )
        .expect("guest service");
        guest.ready();
        let task = tokio::spawn(guest.run());
        Self { shutdown, task }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.task
            .await
            .expect("guest joined")
            .expect("guest stopped");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn discovery_file_publication_and_created_processes_reach_the_guest() {
    use pplx_space_spaced_host_client::proto::{WalkRequest, walk_event};
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("guest.sock");
    let guest = Guest::start(directory.path(), &socket).await;
    let host = HostFixture::start(Some(socket)).await;
    let client = host.client().await;
    client.wait_ready(Duration::from_secs(5)).await.unwrap();
    let facts = client.discover(None).await.unwrap();
    assert_eq!(facts.output_retention.unwrap().seconds, 60);
    let root = directory.path().join("work");
    let path = root.join("upload");
    std::fs::create_dir(&root).unwrap();
    client
        .write_stream_with_idempotency(
            path.display().to_string(),
            false,
            Some("upload".into()),
            None,
            Some(0o600),
            futures_util::stream::iter([Ok(b"file".to_vec())]),
        )
        .await
        .unwrap();
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    // Resolution follows the link and answers at the target's own path.
    std::os::unix::fs::symlink(&path, directory.path().join("link")).unwrap();
    let resolved = client
        .stat_resolved_as_user(directory.path().join("link").display().to_string(), None)
        .await
        .unwrap()
        .info
        .unwrap();
    assert_eq!(
        (resolved.path.as_str(), resolved.name.as_deref()),
        (
            path.canonicalize().unwrap().to_str().unwrap(),
            Some("upload")
        )
    );
    let mut walk = client
        .walk_stream(WalkRequest {
            root: root.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        matches!(walk.message().await.unwrap().unwrap().event,Some(walk_event::Event::Entry(entry)) if entry.path==resolved.path)
    );
    assert!(
        matches!(walk.message().await.unwrap().unwrap().event,Some(walk_event::Event::Summary(summary)) if summary.scanned==1 && !summary.truncated)
    );
    assert!(walk.message().await.unwrap().is_none());
    // A created process reaches the guest and closes with the reason: one
    // cancelled before its start, one the guest cannot launch. Neither runs
    // a command: this suite has no privilege to rely on for a launch, which
    // the guest's own suite covers.
    use pplx_space_spaced_host_client::proto::ProcessState;
    let marker = root.join("cancelled");
    for (command, closed) in [
        (
            vec!["/usr/bin/touch".into(), marker.display().to_string()],
            ProcessState::Cancelled,
        ),
        (vec!["/nonexistent/command".into()], ProcessState::Refused),
    ] {
        let command = pplx_space_guest_process::ProcessCommand::new(command).unwrap();
        let options = pplx_space_spaced_host_client::StartProcessOptions::new(command);
        let process_id = client.create_process(options).await.unwrap();
        let inspect = || client.inspect_process(&process_id);
        assert_eq!(inspect().await.unwrap().state(), ProcessState::Created);
        if closed == ProcessState::Cancelled {
            client.kill_process(process_id.to_string()).await.unwrap();
        }
        let refusal = client
            .start_created_process_stream(&process_id)
            .await
            .unwrap_err();
        assert_eq!(inspect().await.unwrap().state(), closed, "{refusal:?}");
    }
    assert!(!marker.exists());
    host.stop().await;
    guest.stop().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn interrupted_upload_through_host_and_guest_is_not_successful_eof() {
    use pplx_space_spaced_host_client::proto::{
        WriteOpen, WriteRequest, filesystem_client::FilesystemClient, write_request::Message,
    };
    let directory = tempfile::tempdir().expect("directory");
    let socket = directory.path().join("guest.sock");
    let guest = Guest::start(directory.path(), &socket).await;
    let fixture = HostFixture::start(Some(socket.clone())).await;
    fixture.client().await;
    let channel = pplx_space_common_grpc::connect_uds_channel("test host", &fixture.socket_path)
        .await
        .expect("host channel");
    let mut client = FilesystemClient::new(channel);
    for invalid_input in [true, false] {
        let path = directory.path().join(format!("append-{invalid_input}"));
        let open = WriteRequest {
            message: Some(Message::Open(WriteOpen {
                path: path.display().to_string(),
                append: true,
                idempotency_key: Some(format!("host-upload-{invalid_input}")),
                ..Default::default()
            })),
        };
        let data = WriteRequest {
            message: Some(Message::Data(b"once".to_vec())),
        };
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(open.clone()).await.expect("open");
        tx.send(data.clone()).await.expect("data");
        let mut uploading = client.clone();
        let task = tokio::spawn(async move {
            uploading
                .write(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if tokio::fs::read(&path)
                    .await
                    .is_ok_and(|bytes| bytes == b"once")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("partial effect through both services");
        if invalid_input {
            tx.send(WriteRequest { message: None })
                .await
                .expect("malformed input");
            task.await
                .expect("request joined")
                .expect_err("input error");
            // Remove the listener's original address temporarily: a healthy
            // cached connection still works, but an unnecessary reconnect cannot.
            let parked = socket.with_extension("parked");
            tokio::fs::rename(&socket, &parked)
                .await
                .expect("park listener");
            let probe = tokio::time::timeout(
                Duration::from_secs(2),
                client.stat(pplx_space_spaced_host_client::proto::StatRequest {
                    resolve: false,
                    path: path.display().to_string(),
                    user: None,
                }),
            )
            .await;
            tokio::fs::rename(&parked, &socket)
                .await
                .expect("restore listener");
            probe
                .expect("reuse existing bridge connection")
                .expect("input failure preserves cached client");
        } else {
            task.abort();
            assert!(task.await.expect_err("caller cancelled").is_cancelled());
        }
        let retry = tokio::time::timeout(
            Duration::from_secs(5),
            client.write(tokio_stream::iter([open, data])),
        )
        .await
        .expect("retry deadline")
        .expect_err("unknown outcome must not become success");
        assert_eq!(retry.code(), tonic::Code::FailedPrecondition);
        assert_eq!(tokio::fs::read(path).await.expect("file"), b"once");
        drop(tx);
    }
    let completed = directory.path().join("completed");
    let response = client
        .write(tokio_stream::iter([
            WriteRequest {
                message: Some(Message::Open(WriteOpen {
                    path: completed.display().to_string(),
                    append: true,
                    idempotency_key: Some("normal-eof".into()),
                    ..Default::default()
                })),
            },
            WriteRequest {
                message: Some(Message::Data(b"complete".to_vec())),
            },
        ]))
        .await
        .expect("normal EOF through both services");
    assert_eq!(response.into_inner().bytes_written, 8);
    assert_eq!(
        tokio::fs::read(completed).await.expect("completed file"),
        b"complete"
    );
    fixture.stop().await;
    guest.stop().await;
}

/// A replacing write whose input fails partway, as when the caller upstream
/// drops its call after a read error, commits nothing in the guest: a new
/// file isn't created and an existing one keeps its content. The same prefix
/// with an input that ends normally is committed.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_input_mid_stream_commits_nothing_in_the_guest() {
    use futures_util::StreamExt;
    let directory = tempfile::tempdir().expect("directory");
    let socket = directory.path().join("guest.sock");
    let guest = Guest::start(directory.path(), &socket).await;
    let fixture = HostFixture::start(Some(socket)).await;
    let client = fixture.client().await;
    for (name, existing, input_fails) in [
        ("new", None, true),
        ("existing", Some(&b"original"[..]), true),
        ("completed", Some(&b"original"[..]), false),
    ] {
        let target = directory.path().join(name);
        if let Some(content) = existing {
            tokio::fs::write(&target, content)
                .await
                .expect("existing file");
        }
        let staging = format!(".{name}.spaced-");
        let prefix = futures_util::stream::once(async { Ok(b"prefix".to_vec()) });
        let data = if input_fails {
            let (directory, staging) = (directory.path().to_path_buf(), staging.clone());
            prefix
                .chain(futures_util::stream::once(async move {
                    // Fail only once the guest is writing the replacement.
                    wait_staged(&directory, &staging, true).await;
                    Err(tonic::Status::internal("Failed to read staged upload"))
                }))
                .boxed()
        } else {
            prefix.boxed()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            client.write_stream_with_idempotency(
                target.display().to_string(),
                false,
                None,
                None,
                None,
                data,
            ),
        )
        .await
        .expect("write finished");
        if input_fails {
            let error = result.expect_err("failed input must fail the write");
            assert_eq!(error.code(), tonic::Code::Internal, "{name}");
            // The write fails as soon as its input does, possibly before the
            // guest has settled the upload: wait for it to drop the staging
            // file, then check what it left behind.
            wait_staged(directory.path(), &staging, false).await;
            assert_eq!(
                tokio::fs::read(&target).await.ok().as_deref(),
                existing,
                "{name}: nothing committed"
            );
        } else {
            assert_eq!(result.expect("completed write").bytes_written, 6);
            assert_eq!(
                tokio::fs::read(&target).await.expect("committed file"),
                b"prefix"
            );
        }
    }
    fixture.stop().await;
    guest.stop().await;
}

/// Waits until a file whose name starts with `prefix` is `present` in
/// `directory`, or not.
#[cfg(target_os = "linux")]
async fn wait_staged(directory: &std::path::Path, prefix: &str, present: bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut entries = tokio::fs::read_dir(directory).await.expect("directory");
            let mut found = false;
            while let Some(entry) = entries.next_entry().await.expect("entry") {
                found |= entry.file_name().to_string_lossy().starts_with(prefix);
            }
            if found == present {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("staging file present: {present}"));
}

#[tokio::test]
async fn read_relays_to_guest_bridge() {
    use crate::mock_bridge_guest::{MockBridgeGuest, start_mock_bridge_guest_with_service};
    let read_continue = std::sync::Arc::new(tokio::sync::Notify::new());
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket_path = temp_dir.path().join("spaced-bridge-guest.sock");
    let bridge_task = start_mock_bridge_guest_with_service(
        bridge_guest_socket_path.clone(),
        MockBridgeGuest {
            read_continue: Some(read_continue.clone()),
            ..Default::default()
        },
    )
    .await;
    let fixture = HostFixture::start(Some(bridge_guest_socket_path)).await;
    let client = fixture.client().await;

    let mut stream = tokio::time::timeout(
        Duration::from_secs(2),
        client.read_stream_as_user("/tmp/test-file".into(), 1, Some(3), None),
    )
    .await
    .expect("read timed out")
    .expect("read response");
    assert_eq!(&stream.message().await.unwrap().unwrap().data[..], b"bc");
    let mut stopping = tokio::spawn(fixture.stop_gracefully());
    // A live stream belongs to the drain, even after new admission closes.
    tokio::time::timeout(Duration::from_millis(20), &mut stopping)
        .await
        .expect_err("active stream holds drain");
    read_continue.notify_one();
    assert_eq!(&stream.message().await.unwrap().unwrap().data[..], b"d");
    assert!(stream.message().await.unwrap().is_none());
    stopping.await.unwrap();
    bridge_task.abort();
}

#[tokio::test]
async fn write_relays_to_guest_bridge() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket_path = temp_dir.path().join("spaced-bridge-guest.sock");
    let bridge_task = start_mock_bridge_guest(bridge_guest_socket_path.clone()).await;
    let fixture = HostFixture::start(Some(bridge_guest_socket_path)).await;
    let client = fixture.client().await;

    let response = tokio::time::timeout(
        Duration::from_secs(2),
        client.write("/tmp/test-file".into(), b"hello".to_vec(), false),
    )
    .await
    .expect("write timed out")
    .expect("write response");
    assert_eq!(response.bytes_written, 5);

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
async fn mkdir_and_remove_relay_to_guest_bridge() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket_path = temp_dir.path().join("spaced-bridge-guest.sock");
    let bridge_task = start_mock_bridge_guest(bridge_guest_socket_path.clone()).await;
    let fixture = HostFixture::start(Some(bridge_guest_socket_path)).await;
    let client = fixture.client().await;

    client
        .mkdir("/tmp/test-dir".into(), true, true, None)
        .await
        .expect("mkdir response");
    client
        .remove("/tmp/test-dir".into(), true, true)
        .await
        .expect("remove response");

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
async fn watch_relays_to_guest_bridge() {
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let bridge_guest_socket = temp_dir.path().join("spaced-bridge-guest.sock");
    let bridge_task = start_mock_bridge_guest(bridge_guest_socket.clone()).await;
    let fixture = HostFixture::start(Some(bridge_guest_socket)).await;
    let client = fixture.client().await;

    let mut events = client
        .watch_stream("/tmp/test-dir".into(), false)
        .await
        .expect("watch response");
    assert_eq!(events.message().await.unwrap().unwrap().path, "created.txt");
    assert!(events.message().await.unwrap().is_none());

    fixture.stop().await;
    bridge_task.abort();
}

#[tokio::test]
async fn lost_mutation_replies_are_not_replayed_by_host_or_client() {
    use crate::mock_bridge_guest::{MockBridgeGuest, start_mock_bridge_guest_with_service};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let directory = tempfile::tempdir().expect("directory");
    let socket = directory.path().join("guest.sock");
    let calls = Arc::new(AtomicUsize::new(0));
    let bridge = start_mock_bridge_guest_with_service(
        socket.clone(),
        MockBridgeGuest {
            lost_reply_calls: Some(calls.clone()),
            ..Default::default()
        },
    )
    .await;
    let fixture = HostFixture::start(Some(socket)).await;
    let client = fixture.client().await;
    for operation in 0..3 {
        calls.store(0, Ordering::SeqCst);
        let result = match operation {
            0 => client
                .remove_as_user("/tmp/test-dir".into(), true, true, None)
                .await
                .map(|_| ()),
            1 => client
                .create_watcher_with_options("/tmp/test-dir".into(), Default::default())
                .await
                .map(|_| ()),
            _ => client
                .get_watcher_events("watcher-1".into())
                .await
                .map(|_| ()),
        };
        assert_eq!(
            result.expect_err("ambiguous outcome").code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "operation {operation} was replayed"
        );
    }
    fixture.stop().await;
    bridge.abort();
}

#[tokio::test]
async fn windows_policy_dispatches_files_and_only_advertised_flush() {
    use pplx_space_spaced_guest_protocol::proto::platform::{
        GuestOperation, GuestOs, GuestPlatformDescriptor,
    };
    for advertises_flush in [false, true] {
        let mut operations = vec![GuestOperation::Files as i32];
        if advertises_flush {
            operations.push(GuestOperation::Flush as i32);
        }
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("guest.sock");
        let flush_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let guest = crate::mock_bridge_guest::start_mock_bridge_guest_with_service(
            socket.clone(),
            crate::mock_bridge_guest::MockBridgeGuest {
                flush_calls: flush_calls.clone(),
                platform: Some(GuestPlatformDescriptor {
                    os: GuestOs::Windows as i32,
                    operations,
                    supported_settings: Vec::new(),
                }),
                ..Default::default()
            },
        )
        .await;
        let fixture = HostFixture::start_with_policy(
            pplx_space_spaced_host_server::BridgeGuestConnector::Uds(socket),
            pplx_space_spaced_host_server::QualifiedGuestAgent::WindowsV1,
        )
        .await;
        let client = fixture.client().await;
        assert!(
            client
                .stat("C:\\test.txt".into())
                .await
                .unwrap()
                .info
                .is_some()
        );
        let result = client
            .flush_guest_filesystems(std::time::Duration::from_secs(1))
            .await;
        if advertises_flush {
            result.expect("qualified and advertised flush is dispatched");
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_eq!(
                pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(&error)
                    .map(|unsupported| unsupported.capability),
                Some(pplx_space_guest_capability::GuestCapability::PlatformOperations)
            );
        }
        assert_eq!(
            flush_calls.load(std::sync::atomic::Ordering::SeqCst),
            usize::from(advertises_flush)
        );
        fixture.stop().await;
        guest.abort();
    }
}

// The guest is untrusted: the host relays a well-formed walk and ends one that
// is not, instead of passing on whatever the guest sends.
#[tokio::test]
async fn a_walk_is_relayed_within_the_hosts_bounds() {
    use futures_util::StreamExt;
    use pplx_space_spaced_guest_protocol::proto::operations::{
        FileInfo, FileType, WalkEvent, WalkRequest, WalkSummary, walk_event::Event,
    };
    let entry = || WalkEvent {
        event: Some(Event::Entry(FileInfo {
            path: "/tmp/entry".into(),
            file_type: FileType::File.into(),
            ..Default::default()
        })),
    };
    let summary = || WalkEvent {
        event: Some(Event::Summary(WalkSummary {
            scanned: 1,
            ..Default::default()
        })),
    };
    let too_many = std::iter::repeat_with(entry).take(10_001).collect();
    for (name, max_results, events, relayed, failure) in [
        ("complete", Some(1), vec![entry(), summary()], 2, None),
        (
            "undercount",
            None,
            vec![
                entry(),
                WalkEvent {
                    event: Some(Event::Summary(WalkSummary::default())),
                },
            ],
            1,
            Some(tonic::Code::DataLoss),
        ),
        (
            "without its summary",
            None,
            vec![entry()],
            1,
            Some(tonic::Code::DataLoss),
        ),
        (
            "past its summary",
            None,
            vec![summary(), entry()],
            1,
            Some(tonic::Code::DataLoss),
        ),
        (
            "empty event",
            None,
            vec![WalkEvent { event: None }],
            0,
            Some(tonic::Code::DataLoss),
        ),
        (
            "more than requested",
            Some(1),
            vec![entry(), entry()],
            1,
            Some(tonic::Code::ResourceExhausted),
        ),
        (
            "too many entries",
            None,
            too_many,
            10_000,
            Some(tonic::Code::ResourceExhausted),
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("bridge.sock");
        let platform = pplx_space_spaced_guest_protocol::platform::GuestPlatform::linux().wire();
        let task = start_mock_bridge_guest_with_service(
            socket.clone(),
            MockBridgeGuest {
                platform: Some(platform),
                walk_events: events.clone(),
                ..MockBridgeGuest::default()
            },
        )
        .await;
        let fixture = HostFixture::start(Some(socket)).await;
        let client = fixture.client().await;
        let answered = client
            .walk_stream(WalkRequest {
                root: "/tmp".into(),
                max_results,
                ..Default::default()
            })
            .await
            .expect(name)
            .collect::<Vec<_>>()
            .await;
        let relayed_events: Vec<_> = answered
            .iter()
            .filter_map(|event| event.as_ref().ok())
            .collect();
        assert_eq!(relayed_events.len(), relayed, "{name}");
        assert!(
            relayed_events.into_iter().eq(&events[..relayed]),
            "{name}: relayed unchanged and in order"
        );
        assert_eq!(
            answered
                .iter()
                .find_map(|event| event.as_ref().err())
                .map(tonic::Status::code),
            failure,
            "{name}"
        );
        fixture.stop().await;
        task.abort();
    }
}

// A resolved stat never returns the link's own answer. A guest without the
// capability and a responder that ignores `resolve` (the mock, as a host
// that predates the field does) both end in the capability refusal.
#[tokio::test]
async fn a_resolved_stat_is_refused_unless_the_route_resolved_it() {
    let linux = pplx_space_spaced_guest_protocol::platform::GuestPlatform::linux().wire();
    for platform in [None, Some(linux)] {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("bridge.sock");
        let guest = MockBridgeGuest {
            platform,
            ..MockBridgeGuest::default()
        };
        let task = start_mock_bridge_guest_with_service(socket.clone(), guest).await;
        let fixture = HostFixture::start(Some(socket)).await;
        let client = fixture.client().await;
        let error = client
            .stat_resolved_as_user("/tmp".into(), None)
            .await
            .unwrap_err();
        assert!(
            pplx_space_guest_capability::GuestCapabilityUnsupported::from_status(&error).is_some(),
            "{error:?}"
        );
        fixture.stop().await;
        task.abort();
    }
}
