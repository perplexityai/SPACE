use super::*;
use crate::{
    builder::BuilderApiService, proto::worker_api_server::WorkerApi, worker::WorkerApiService,
};
use pplx_space_accounts::NodeId;
use pplx_space_common_grpc::trace_grpc_client_transport as wrap_grpc_client_channel;
use std::{
    marker::PhantomData,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tonic::{Request, Status};
use tower::Service;

#[tokio::test]
async fn volume_calls_answer_unsupported_and_prove_nothing() {
    let worker = WorkerApiService::new(clients());
    let named = crate::proto::AttachVolumeRequest {
        operation_id: "op-1".into(),
        sandbox_id: "sbx-1".into(),
        volume_id: "00000000-0000-4000-8000-000000000001".into(),
        slot: 0,
        filesystem_uuid: String::new(),
        attachment_id: "55555555-0000-4000-8000-000000000001".into(),
        fencing_token: 7,
        activation_attempt_id: "66666666-0000-4000-8000-000000000001".into(),
        layers: Vec::new(),
        size_limit_mib: 1024,
        owner_uid: None,
        owner_gid: None,
        first_file: true,
        vm_run_id: "88888888-0000-4000-8000-000000000001".into(),
        mounts: vec![crate::proto::AttachMount {
            mount_id: "77777777-0000-4000-8000-000000000001".into(),
            path: "/data".into(),
            access: crate::proto::VolumeAccess::Write.into(),
            subpath: None,
        }],
        ..Default::default()
    };
    let mut new_file = named.clone();
    new_file.write_start = 1;
    let mut go_on = named.clone();
    go_on.go_on_from_attachment_id = vec!["55555555-0000-4000-8000-000000000002".into()];
    let mut discard = named.clone();
    discard.discard_unsaved_writes = true;
    for (unread, field) in [
        (new_file, "write_start"),
        (go_on, "go_on_from_attachment_id"),
        (discard, "discard_unsaved_writes"),
    ] {
        let refused = worker.attach_volume(Request::new(unread)).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unimplemented);
        assert_eq!(
            refused.message(),
            format!("AttachVolume.{field} is not read yet")
        );
    }
    let mut trailing_slash = named.clone();
    trailing_slash.mounts[0].path = "/data/".into();
    for malformed in [Default::default(), trailing_slash] {
        let refused = worker.attach_volume(Request::new(malformed)).await;
        assert_eq!(refused.unwrap_err().code(), tonic::Code::InvalidArgument);
    }
    let refused = worker.detach_volume(Request::new(Default::default())).await;
    assert_eq!(refused.unwrap_err().code(), tonic::Code::InvalidArgument);

    let attach = worker.attach_volume(Request::new(named)).await;
    let attach = attach.unwrap().into_inner();
    assert_eq!(
        attach.outcome(),
        crate::proto::attach_volume_response::Outcome::LiveAttachUnsupported
    );
    assert_eq!(attach.cleanup, None);
    assert_eq!(attach.failure_reason(), None);
    assert!(!attach.safe_to_reuse());
    let detach = worker
        .detach_volume(Request::new(crate::proto::DetachVolumeRequest {
            operation_id: "op-2".into(),
            sandbox_id: "sbx-1".into(),
            volume_id: "00000000-0000-4000-8000-000000000001".into(),
            attach_operation_id: "op-1".into(),
            attachment_id: "55555555-0000-4000-8000-000000000001".into(),
            mount_ids: Vec::new(),
            all_mounts: true,
            vm_run_id: "88888888-0000-4000-8000-000000000001".into(),
            activation_attempt_id: "66666666-0000-4000-8000-000000000001".into(),
        }))
        .await;
    let detach = detach.unwrap().into_inner();
    assert_eq!(
        detach.outcome(),
        crate::proto::detach_volume_response::Outcome::LiveAttachUnsupported
    );
    assert_eq!(detach.cleanup, None);
    assert!(!detach.disconnected());
}

/// The bytes of a caller that predates attachment_id. It reads an error as a
/// disk that may be in its slot, so it must still be told "unsupported".
#[tokio::test]
async fn a_caller_older_than_attachment_id_is_still_answered_unsupported() {
    use crate::proto::{
        AttachVolumeRequest, DetachVolumeRequest, attach_volume_response::Outcome as Attach,
        detach_volume_response::Outcome as Detach,
    };
    use prost::Message as _;

    let worker = WorkerApiService::new(clients());
    let volume = b"\x1a\x2400000000-0000-4000-8000-000000000001";
    let named = [&b"\x0a\x04op-1\x12\x05sbx-1"[..], volume].concat();
    // slot 1, path "/data", access WRITE, subpath "sub" and filesystem_uuid.
    let attach = [
        &named[..],
        b"\x20\x01\x2a\x05/data\x30\x02\x3a\x03sub",
        b"\x42\x2411111111-0000-4000-8000-000000000001",
    ]
    .concat();
    let attach = AttachVolumeRequest::decode(&attach[..]).unwrap();
    // attach_operation_id "op-0".
    let detach = [&named[..], b"\x22\x04op-0"].concat();
    let detach = DetachVolumeRequest::decode(&detach[..]).unwrap();

    let reply = worker.attach_volume(Request::new(attach.clone())).await;
    let reply = reply.unwrap().into_inner();
    assert_eq!(reply.outcome(), Attach::LiveAttachUnsupported);
    assert_eq!(reply.cleanup, None);
    let reply = worker.detach_volume(Request::new(detach.clone())).await;
    let reply = reply.unwrap().into_inner();
    assert_eq!(reply.outcome(), Detach::LiveAttachUnsupported);
    assert_eq!(reply.cleanup, None);

    // Such a caller was never refused for the nil UUID.
    let nil = "00000000-0000-0000-0000-000000000000";
    let nil_attaches: [fn(&mut AttachVolumeRequest, String); 2] =
        [|r, id| r.volume_id = id, |r, id| r.filesystem_uuid = id];
    for (row, change) in nil_attaches.into_iter().enumerate() {
        let mut request = attach.clone();
        change(&mut request, nil.into());
        let reply = worker.attach_volume(Request::new(request)).await;
        let reply = reply.unwrap().into_inner();
        assert_eq!(reply.outcome(), Attach::LiveAttachUnsupported, "{row}");
    }
    let mut request = detach.clone();
    request.volume_id = nil.into();
    let reply = worker.detach_volume(Request::new(request)).await;
    let reply = reply.unwrap().into_inner();
    assert_eq!(reply.outcome(), Detach::LiveAttachUnsupported);

    // An old request with a bad field of its own, and one with a newer field
    // but not all of them, are malformed.
    let attaches: [fn(&mut AttachVolumeRequest); 6] = [
        |r| r.operation_id.clear(),
        |r| r.sandbox_id.clear(),
        |r| r.volume_id = "vol".into(),
        |r| r.filesystem_uuid.clear(),
        |r| r.attachment_id = "55555555-0000-4000-8000-000000000001".into(),
        |r| r.mounts = vec![Default::default()],
    ];
    for (row, change) in attaches.into_iter().enumerate() {
        let mut request = attach.clone();
        change(&mut request);
        let refused = worker.attach_volume(Request::new(request)).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{row}");
    }
    let detaches: [fn(&mut DetachVolumeRequest); 6] = [
        |r| r.operation_id.clear(),
        |r| r.sandbox_id.clear(),
        |r| r.volume_id = "vol".into(),
        |r| r.attach_operation_id.clear(),
        |r| r.attachment_id = "55555555-0000-4000-8000-000000000001".into(),
        |r| r.all_mounts = true,
    ];
    for (row, change) in detaches.into_iter().enumerate() {
        let mut request = detach.clone();
        change(&mut request);
        let refused = worker.detach_volume(Request::new(request)).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{row}");
    }
}

struct SilentBody {
    dropped: Arc<AtomicBool>,
    polled: Arc<AtomicBool>,
}
impl Drop for SilentBody {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl http_body::Body for SilentBody {
    type Data = bytes::Bytes;
    type Error = std::convert::Infallible;
    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        self.polled.store(true, Ordering::SeqCst);
        Poll::Pending
    }
}
struct NoMessages<T>(PhantomData<T>);
impl<T> tonic::codec::Decoder for NoMessages<T> {
    type Item = T;
    type Error = Status;
    fn decode(&mut self, _: &mut tonic::codec::DecodeBuf<'_>) -> Result<Option<T>, Status> {
        panic!("silent body cannot decode a message")
    }
}
fn silent_request<T: Send + 'static>(dropped: Arc<AtomicBool>) -> Request<tonic::Streaming<T>> {
    Request::new(tonic::Streaming::new_request(
        NoMessages(PhantomData),
        SilentBody {
            dropped,
            polled: Arc::default(),
        },
        None,
        None,
    ))
}
fn clients() -> BackendClients {
    clients_with_channel(
        tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
    )
}
fn clients_with_channel(channel: tonic::transport::Channel) -> BackendClients {
    BackendClients {
        sbx: SandboxManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        sbx_streams: SandboxManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        node: NodeManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        tmpl: TemplateManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        build_mgr: pplx_space_build_mgr_client::client_with_token(channel, "stream-test-token")
            .unwrap(),
        sbx_health_socket: pplx_space_sbx_mgr_client::SOCKET_PATH.into(),
        sbx_successor: None,
        write_handoff: Default::default(),
    }
}
fn wire_request(method: &str, body: tonic::body::Body) -> http::Request<tonic::body::Body> {
    let mut request = http::Request::builder()
        .uri(format!("/space.node.api.v1.BuilderApi/{method}"))
        .header("content-type", "application/grpc")
        .body(body)
        .unwrap();
    request
        .extensions_mut()
        .insert(pplx_space_rpc_auth::build::BuildAuthenticatedCaller::trusted_by_configuration());
    request
}

fn response_code(response: &http::Response<tonic::body::Body>) -> tonic::Code {
    tonic::Code::from_i32(
        response.headers()["grpc-status"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap(),
    )
}

fn builder(clients: BackendClients) -> BuilderApiService {
    BuilderApiService::new(
        clients,
        "019d84bd-280d-7331-99c6-b63377f3a3a2"
            .parse::<NodeId>()
            .unwrap(),
    )
}

async fn assert_first_frame_bound(is_builder: bool) {
    let dropped = Arc::new(AtomicBool::new(false));
    let code = tokio::time::timeout(Duration::from_secs(6), async {
        if is_builder {
            let mut service =
                builder(clients()).into_grpc_service(Arc::new(tokio::sync::Semaphore::new(2)));
            let request = wire_request(
                "UploadBuildBlob",
                tonic::body::Body::new(SilentBody {
                    dropped: dropped.clone(),
                    polled: Arc::default(),
                }),
            );
            response_code(&service.call(request).await.unwrap())
        } else {
            WorkerApiService::new(clients())
                .spaced_write(silent_request(dropped.clone()))
                .await
                .unwrap_err()
                .code()
        }
    })
    .await
    .expect("handler must enforce a first-frame deadline");
    assert_eq!(code, tonic::Code::DeadlineExceeded);
    assert!(
        dropped.load(Ordering::SeqCst),
        "return must drop inbound body"
    );
}

#[tokio::test(start_paused = true)]
async fn spaced_write_bounds_first_frame_and_drops_body() {
    assert_first_frame_bound(false).await;
}
#[tokio::test(start_paused = true)]
async fn upload_blob_bounds_first_frame_and_drops_body() {
    assert_first_frame_bound(true).await;
}

#[tokio::test]
async fn blob_upload_admission_is_shared_upload_only_and_released_on_cancellation() {
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let mut first_listener = builder(clients()).into_grpc_service(slots.clone());
    let mut second_listener = builder(clients()).into_grpc_service(slots.clone());
    let mut clone = first_listener.clone();
    let dropped = Arc::new(AtomicBool::new(false));
    let mut first = Box::pin(first_listener.call(wire_request(
        "UploadBuildBlob",
        tonic::body::Body::new(SilentBody {
            dropped: dropped.clone(),
            polled: Arc::default(),
        }),
    )));
    assert!(futures_util::poll!(&mut first).is_pending());
    for service in [&mut second_listener, &mut clone] {
        let polled = Arc::new(AtomicBool::new(false));
        let rejected_body_dropped = Arc::new(AtomicBool::new(false));
        let response = service
            .call(wire_request(
                "UploadBuildBlob",
                tonic::body::Body::new(SilentBody {
                    dropped: rejected_body_dropped.clone(),
                    polled: polled.clone(),
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response_code(&response), tonic::Code::ResourceExhausted);
        assert!(
            !polled.load(Ordering::SeqCst),
            "overload must precede decoding"
        );
        assert!(rejected_body_dropped.load(Ordering::SeqCst));
    }
    // This unary method must reach its decoder even with every upload slot in
    // use. Missing unary input is a decoder error, not an admission refusal.
    let response = second_listener
        .call(wire_request(
            "GetBuildTemplateStatus",
            tonic::body::Body::empty(),
        ))
        .await
        .unwrap();
    assert_ne!(response_code(&response), tonic::Code::ResourceExhausted);
    drop(first);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(slots.available_permits(), 1);
    let mut replacement = Box::pin(clone.call(wire_request(
        "UploadBuildBlob",
        tonic::body::Body::new(SilentBody {
            dropped: Arc::default(),
            polled: Arc::default(),
        }),
    )));
    assert!(futures_util::poll!(&mut replacement).is_pending());
}

#[tokio::test]
async fn empty_blob_upload_retains_admission_through_backend_response() {
    let input_ended = Arc::new(tokio::sync::Notify::new());
    let reply = Arc::new(tokio::sync::Notify::new());
    let backend_ended = input_ended.clone();
    let backend_reply = reply.clone();
    let backend = axum::Router::new().fallback(axum::routing::any(
        move |request: axum::extract::Request| {
            let input_ended = backend_ended.clone();
            let reply = backend_reply.clone();
            async move {
                let body = axum::body::to_bytes(request.into_body(), 1024)
                    .await
                    .unwrap();
                assert!(body.is_empty(), "empty upload must forward zero chunks");
                input_ended.notify_one();
                reply.notified().await;
                http::Response::builder()
                    .header("content-type", "application/grpc")
                    .header("grpc-status", "0")
                    .body(axum::body::Body::from(vec![0u8; 5]))
                    .unwrap()
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mut servers = tokio::task::JoinSet::new();
    servers.spawn(async move {
        axum::serve(listener, backend).await.unwrap();
    });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let clients = clients_with_channel(channel);
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let mut service = builder(clients.clone()).into_grpc_service(slots.clone());
    let mut clone = service.clone();
    let mut upload =
        Box::pin(service.call(wire_request("UploadBuildBlob", tonic::body::Body::empty())));
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            _ = input_ended.notified() => {},
            result = &mut upload => panic!("response preceded backend processing: {result:?}"),
        }
    })
    .await
    .expect("backend must receive empty upload");
    assert_eq!(
        slots.available_permits(),
        0,
        "EOF must not release admission before response"
    );
    let response = clone
        .call(wire_request("UploadBuildBlob", tonic::body::Body::empty()))
        .await
        .unwrap();
    assert_eq!(response_code(&response), tonic::Code::ResourceExhausted);
    reply.notify_one();
    let response = tokio::time::timeout(Duration::from_secs(2), upload)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    assert!(
        response
            .headers()
            .get("grpc-status")
            .is_none_or(|code| code == "0"),
        "empty upload must succeed, not just return HTTP 200"
    );
    assert_eq!(slots.available_permits(), 1);
    let empty = Request::new(tonic::Streaming::new_request(
        NoMessages(PhantomData),
        axum::body::Body::empty(),
        None,
        None,
    ));
    let error = WorkerApiService::new(clients)
        .spaced_write(empty)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    servers.shutdown().await;
}

/// A body the caller has reset.
struct ResetBody;
impl http_body::Body for ResetBody {
    type Data = bytes::Bytes;
    type Error = Status;
    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(Some(Err(Status::cancelled("peer reset"))))
    }
}

#[tokio::test]
async fn served_spaced_write_fails_a_reset_body_instead_of_reading_it_as_empty() {
    let mut service = WorkerApiService::new(clients()).into_grpc_service();
    let request = http::Request::builder()
        .uri("/space.node.api.v1.WorkerApi/SpacedWrite")
        .header("content-type", "application/grpc")
        .body(tonic::body::Body::new(ResetBody))
        .unwrap();
    // Read as the end of the stream, the reset would be an empty upload,
    // which the handler refuses with InvalidArgument.
    assert_eq!(
        response_code(&service.call(request).await.unwrap()),
        tonic::Code::Aborted
    );
}

/// A request body that sends `data` and ends.
struct OnceBody(Option<bytes::Bytes>);
impl http_body::Body for OnceBody {
    type Data = bytes::Bytes;
    type Error = Status;
    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(
            self.get_mut()
                .0
                .take()
                .map(|data| Ok(http_body::Frame::data(data))),
        )
    }
}

/// One served `SpacedWrite` that opens a file and ends its upload.
fn served_spaced_write() -> http::Request<tonic::body::Body> {
    use pplx_space_sbx_mgr_client::proto::{SpacedWriteOpen, spaced_write_request};
    let message = pplx_space_sbx_mgr_client::proto::SpacedWriteRequest {
        sandbox_id: pplx_space_sandbox_model::SandboxId::new().to_string(),
        operation: Some(pplx_space_sbx_mgr_client::operations::WriteRequest {
            message: Some(spaced_write_request::Message::Open(SpacedWriteOpen {
                path: "/tmp/upload".to_string(),
                ..Default::default()
            })),
        }),
    };
    let encoded = prost::Message::encode_to_vec(&message);
    let mut frame = vec![0u8];
    frame.extend_from_slice(&u32::try_from(encoded.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&encoded);
    let mut request = wire_request(
        "SpacedWrite",
        tonic::body::Body::new(OnceBody(Some(bytes::Bytes::from(frame)))),
    );
    *request.uri_mut() = "/space.node.api.v1.WorkerApi/SpacedWrite".parse().unwrap();
    request
}

fn marked_for_successor(response: &http::Response<tonic::body::Body>) -> bool {
    response
        .headers()
        .get(pplx_space_sbx_mgr_client::RESTART_RETRY_ON_SUCCESSOR_METADATA)
        .is_some_and(|value| value == "true")
}

/// node-api cannot resend a client-streamed write, so a write its dial to
/// sandbox-manager never sent carries the restart drain's marker: the caller,
/// which holds the upload, sends it again to the successor.
#[tokio::test]
async fn a_write_whose_sandbox_manager_dial_failed_is_marked_for_the_successor() {
    let dir = tempfile::tempdir().unwrap();
    // The gap between the predecessor removing its socket and the successor
    // binding one, and a socket nothing listens on any more.
    let missing = dir.path().join("missing.sock");
    let refused = dir.path().join("refused.sock");
    drop(std::os::unix::net::UnixListener::bind(&refused).unwrap());
    for socket in [missing, refused] {
        let channel = pplx_space_common_grpc::connect_uds_channel_lazy(
            &socket,
            tonic::transport::Endpoint::from_static("http://[::]:50051"),
        );
        let mut service = WorkerApiService::new(clients_with_channel(channel)).into_grpc_service();
        let response = service.call(served_spaced_write()).await.unwrap();
        assert_eq!(
            response_code(&response),
            tonic::Code::Unavailable,
            "{socket:?}"
        );
        assert!(marked_for_successor(&response), "{socket:?} was not marked");
    }
}

/// An `UNAVAILABLE` sandbox-manager answered may follow a write that ran, so it
/// reaches the caller unmarked.
#[tokio::test]
async fn a_write_sandbox_manager_answered_unavailable_is_not_marked() {
    let backend = axum::Router::new().fallback(|| async {
        http::Response::builder()
            .header("content-type", "application/grpc")
            .header("grpc-status", (tonic::Code::Unavailable as i32).to_string())
            .header(
                "grpc-message",
                "sandbox-manager handoff interrupted an in-flight RPC",
            )
            .body(axum::body::Body::empty())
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

    let mut service = WorkerApiService::new(clients_with_channel(channel)).into_grpc_service();
    let response = service.call(served_spaced_write()).await.unwrap();

    assert_eq!(response_code(&response), tonic::Code::Unavailable);
    assert!(!marked_for_successor(&response));
}

/// A server answering every call with `code`, `RESTART_RETRY_ON_SUCCESSOR`
/// set when `marked`.
async fn answering(code: tonic::Code, marked: bool) -> tonic::transport::Channel {
    let backend = axum::Router::new().fallback(move || async move {
        let mut response = http::Response::builder()
            .header("content-type", "application/grpc")
            .header("grpc-status", (code as i32).to_string());
        if marked {
            response = response.header(
                pplx_space_sbx_mgr_client::RESTART_RETRY_ON_SUCCESSOR_METADATA,
                "true",
            );
        }
        response.body(axum::body::Body::empty()).unwrap()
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

/// The draining predecessor sends no GOAWAY, so the shared stream connection
/// stays on it. Once it has refused a write, the caller's resend goes out on
/// a fresh connection, which reaches the successor.
#[tokio::test]
async fn a_write_resent_after_a_handoff_refusal_reaches_the_successor() {
    let predecessor = answering(tonic::Code::Unavailable, true).await;
    let successor = answering(tonic::Code::NotFound, false).await;
    let clients = clients_with_channel(predecessor).with_sbx_successor(successor);
    let mut service = WorkerApiService::new(clients).into_grpc_service();

    let refused = service.call(served_spaced_write()).await.unwrap();
    assert_eq!(response_code(&refused), tonic::Code::Unavailable);
    assert!(marked_for_successor(&refused));

    let resent = service.call(served_spaced_write()).await.unwrap();
    assert_eq!(response_code(&resent), tonic::Code::NotFound);
}

/// Until a write is refused for the successor, writes keep the shared stream
/// connection.
#[tokio::test]
async fn a_write_keeps_the_shared_stream_connection_without_a_refusal() {
    let shared = answering(tonic::Code::NotFound, false).await;
    let successor = answering(tonic::Code::Unavailable, true).await;
    let clients = clients_with_channel(shared).with_sbx_successor(successor);
    let mut service = WorkerApiService::new(clients).into_grpc_service();

    for _ in 0..2 {
        let response = service.call(served_spaced_write()).await.unwrap();
        assert_eq!(response_code(&response), tonic::Code::NotFound);
    }
}

#[tokio::test]
async fn status_and_upload_reject_missing_build_caller_without_polling_or_forwarding() {
    use crate::proto::builder_api_server::BuilderApi;
    use pplx_space_build_mgr_client::proto::GetBuildStatusRequest;
    use std::sync::atomic::AtomicUsize;

    let calls = Arc::new(AtomicUsize::new(0));
    let recorded = calls.clone();
    let backend = axum::Router::new().fallback(axum::routing::any(move || {
        let calls = recorded.clone();
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            http::Response::builder()
                .header("content-type", "application/grpc")
                .header("grpc-status", "0")
                .body(axum::body::Body::from(vec![0u8; 5]))
                .unwrap()
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let shutdown = tokio_util::sync::CancellationToken::new();
    let stopped = shutdown.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, backend)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let clients = clients_with_channel(channel);
    let svc = builder(clients.clone());
    let mut wire = builder(clients).into_grpc_service(Arc::new(tokio::sync::Semaphore::new(1)));

    let status_err = svc
        .get_build_template_status(Request::new(GetBuildStatusRequest {
            job_id: "job-1".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(status_err.code(), tonic::Code::PermissionDenied);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let dropped = Arc::new(AtomicBool::new(false));
    let polled = Arc::new(AtomicBool::new(false));
    let unauthenticated_upload = http::Request::builder()
        .uri("/space.node.api.v1.BuilderApi/UploadBuildBlob")
        .header("content-type", "application/grpc")
        .body(tonic::body::Body::new(SilentBody {
            dropped: dropped.clone(),
            polled: polled.clone(),
        }))
        .unwrap();
    let upload_response = wire.call(unauthenticated_upload).await.unwrap();
    assert_eq!(
        response_code(&upload_response),
        tonic::Code::PermissionDenied
    );
    assert!(
        !polled.load(Ordering::SeqCst),
        "unauthenticated upload must not poll inbound body"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "rejected upload must drop inbound body"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    shutdown.cancel();
    server.await.unwrap();
}
