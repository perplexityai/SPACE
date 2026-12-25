use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use pplx_space_node_mgr_protocol::volume_seal::{
    MAX_LISTED_UNSTORED_VOLUMES, VolumeSealRequestError,
};
use prost::Message;
use prost::bytes::Buf;
use tonic::body::Body;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{BoxFuture, BoxStream, Context, Poll, Service, http, tokio_stream};
use tonic::transport::Channel;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Status};

use super::*;
use crate::proto::{SealedVolume, UnstoredVolume, VolumeRows, VolumeSealTest};
use crate::wrap_grpc_client_channel;

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const BOOT: &str = "3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5e";
const ARTIFACT: &str = "019d84bd-280d-7331-99c6-b63377f3a3a3";
const VOLUME: &str = "00000000-0000-4000-8000-000000000001";
/// Longer than any call's own limit, so that the call's limit is the one set.
const AMPLE: Duration = Duration::from_secs(120);
const WAIT_MS: u32 = 2_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Call {
    Test,
    Seal,
    Rows,
    List,
}

const CALLS: [Call; 4] = [Call::Test, Call::Seal, Call::Rows, Call::List];
/// The calls whose request has a check.
const CHECKED: [Call; 3] = [Call::Test, Call::Seal, Call::Rows];

impl Call {
    fn method(self) -> &'static str {
        match self {
            Self::Test => "TestSandboxVolumeSeal",
            Self::Seal => "SealSandboxVolumes",
            Self::Rows => "ReadSandboxVolumeRows",
            Self::List => "ListUnstoredSandboxVolumes",
        }
    }

    fn limit(self) -> Duration {
        match self {
            Self::Test => Duration::from_secs(35),
            Self::Seal => Duration::from_secs(25),
            Self::Rows => Duration::from_millis(u64::from(WAIT_MS)) + Duration::from_secs(5),
            Self::List => Duration::from_secs(10),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Reply {
    Test(TestSandboxVolumeSealResponse),
    Seal(SealSandboxVolumesResponse),
    Rows(ReadSandboxVolumeRowsResponse),
    List(ListUnstoredSandboxVolumesResponse),
}

fn volume(index: usize) -> String {
    format!("00000000-0000-4000-8000-{index:012}")
}

/// A reply of the call with this outcome and one entry for each volume ID, all
/// with this code. In the list the number is the state of each entry.
fn reply_of(call: Call, outcome: i32, volume_ids: &[String], code: i32) -> Reply {
    let ids = volume_ids.iter().cloned();
    match call {
        Call::Test => Reply::Test(TestSandboxVolumeSealResponse {
            outcome,
            volumes: ids
                .map(|volume_id| VolumeSealTest {
                    volume_id,
                    code,
                    detail: "detail".into(),
                })
                .collect(),
        }),
        Call::Seal => Reply::Seal(SealSandboxVolumesResponse {
            node_boot: BOOT.into(),
            outcome,
            volumes: ids
                .map(|volume_id| SealedVolume {
                    volume_id,
                    code,
                    newest_layer_id: Some("layer-1".into()),
                    sealed: true,
                    sealed_size_bytes: Some(4096),
                    save_counter: Some(7),
                    ..Default::default()
                })
                .collect(),
        }),
        Call::Rows => Reply::Rows(ReadSandboxVolumeRowsResponse {
            node_boot: BOOT.into(),
            outcome,
            volumes: ids
                .map(|volume_id| VolumeRows {
                    volume_id,
                    code,
                    done: true,
                    ..Default::default()
                })
                .collect(),
        }),
        Call::List => Reply::List(ListUnstoredSandboxVolumesResponse {
            node_boot: BOOT.into(),
            outcome,
            volumes: ids
                .map(|volume_id| UnstoredVolume {
                    sandbox_id: SANDBOX.into(),
                    volume_id,
                    state: code,
                })
                .collect(),
            unreadable_records: 2,
            complete: true,
        }),
    }
}

/// A reply with one readable entry.
fn reply(call: Call, outcome: i32) -> Reply {
    reply_of(call, outcome, &[VOLUME.into()], 1)
}

/// An answer that carries its outcome and nothing else.
fn bare(call: Call, unsupported: bool) -> Reply {
    let outcome = if unsupported { 3 } else { 4 };
    empty(call, outcome)
}

fn empty(call: Call, outcome: i32) -> Reply {
    match reply_of(call, outcome, &[], 1) {
        Reply::List(list) => Reply::List(ListUnstoredSandboxVolumesResponse {
            unreadable_records: 0,
            complete: false,
            node_boot: String::new(),
            ..list
        }),
        Reply::Seal(seal) => Reply::Seal(SealSandboxVolumesResponse {
            node_boot: String::new(),
            ..seal
        }),
        Reply::Rows(rows) => Reply::Rows(ReadSandboxVolumeRowsResponse {
            node_boot: String::new(),
            ..rows
        }),
        test @ Reply::Test(_) => test,
    }
}

/// The boot in a reply. A test's answer has no such field.
fn boot_of(reply: &Reply) -> Option<&str> {
    match reply {
        Reply::Test(_) => None,
        Reply::Seal(seal) => Some(&seal.node_boot),
        Reply::Rows(rows) => Some(&rows.node_boot),
        Reply::List(list) => Some(&list.node_boot),
    }
}

fn with_boot(mut reply: Reply, boot: &str) -> Reply {
    match &mut reply {
        Reply::Test(_) => {}
        Reply::Seal(seal) => seal.node_boot = boot.into(),
        Reply::Rows(rows) => rows.node_boot = boot.into(),
        Reply::List(list) => list.node_boot = boot.into(),
    }
    reply
}

fn test_request(flush: bool) -> TestSandboxVolumeSealRequest {
    TestSandboxVolumeSealRequest {
        sandbox_id: SANDBOX.into(),
        flush,
    }
}

/// Sends a good request of the call, or one with a sandbox ID that fails its
/// check. The list's request has no field.
async fn send(
    client: &mut NodeManagerGrpcClient,
    call: Call,
    good: bool,
    time_left: Duration,
) -> Result<Reply, VolumeSealCallError> {
    let sandbox_id: String = if good { SANDBOX } else { "sandbox" }.into();
    Ok(match call {
        Call::Test => Reply::Test(
            test_sandbox_volume_seal_once(
                client,
                TestSandboxVolumeSealRequest {
                    sandbox_id,
                    flush: false,
                },
                time_left,
            )
            .await?,
        ),
        Call::Seal => Reply::Seal(
            seal_sandbox_volumes_once(
                client,
                SealSandboxVolumesRequest {
                    sandbox_id,
                    try_id: "try-1".into(),
                    ..Default::default()
                },
                time_left,
            )
            .await?,
        ),
        Call::Rows => Reply::Rows(
            read_sandbox_volume_rows_once(
                client,
                ReadSandboxVolumeRowsRequest {
                    sandbox_id,
                    volume_ids: Vec::new(),
                    level: 1,
                    wait_ms: WAIT_MS,
                },
                time_left,
            )
            .await?,
        ),
        Call::List => Reply::List(
            list_unstored_sandbox_volumes_once(
                client,
                ListUnstoredSandboxVolumesRequest {},
                time_left,
            )
            .await?,
        ),
    })
}

#[derive(Clone)]
enum Answer {
    Status(Code),
    Reply(Reply),
    /// Sends nothing.
    Silent,
    /// Starts the reply and never sends its message.
    Stalls,
}

/// The method and the `grpc-timeout` of each request the node got, in order.
type Received = Arc<Mutex<Vec<(String, Option<String>)>>>;
/// The bytes of each request that got a unary answer.
type Bodies = Arc<Mutex<Vec<Vec<u8>>>>;

#[derive(Clone)]
struct FakeNode {
    answer: Answer,
    received: Received,
    bodies: Bodies,
}

impl Service<http::Request<Body>> for FakeNode {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let method = request.uri().path().rsplit('/').next().unwrap_or_default();
        let timeout = request
            .headers()
            .get("grpc-timeout")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        self.received
            .lock()
            .unwrap()
            .push((method.to_owned(), timeout));
        let answer = self.answer.clone();
        let bodies = self.bodies.clone();
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(ReplyCodec);
            Ok(match answer {
                Answer::Stalls => grpc.server_streaming(Stall, request).await,
                answer => grpc.unary(Once(answer, bodies), request).await,
            })
        })
    }
}

struct Once(Answer, Bodies);

impl tonic::server::UnaryService<Vec<u8>> for Once {
    type Response = Reply;
    type Future = BoxFuture<tonic::Response<Reply>, Status>;

    fn call(&mut self, request: Request<Vec<u8>>) -> Self::Future {
        self.1.lock().unwrap().push(request.into_inner());
        let answer = self.0.clone();
        Box::pin(async move {
            match answer {
                Answer::Status(code) => Err(Status::new(code, "injected")),
                Answer::Reply(reply) => Ok(tonic::Response::new(reply)),
                Answer::Silent | Answer::Stalls => std::future::pending().await,
            }
        })
    }
}

struct Stall;

impl tonic::server::ServerStreamingService<Vec<u8>> for Stall {
    type Response = Reply;
    type ResponseStream = BoxStream<Reply>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, Status>;

    fn call(&mut self, _request: Request<Vec<u8>>) -> Self::Future {
        Box::pin(async {
            let never: Self::ResponseStream = Box::pin(tokio_stream::pending());
            Ok(tonic::Response::new(never))
        })
    }
}

struct ReplyCodec;

impl Codec for ReplyCodec {
    type Encode = Reply;
    type Decode = Vec<u8>;
    type Encoder = ReplyCodec;
    type Decoder = ReplyCodec;

    fn encoder(&mut self) -> Self::Encoder {
        ReplyCodec
    }

    fn decoder(&mut self) -> Self::Decoder {
        ReplyCodec
    }
}

impl Encoder for ReplyCodec {
    type Item = Reply;
    type Error = Status;

    fn encode(&mut self, item: Reply, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        match item {
            Reply::Test(message) => message.encode(dst),
            Reply::Seal(message) => message.encode(dst),
            Reply::Rows(message) => message.encode(dst),
            Reply::List(message) => message.encode(dst),
        }
        .map_err(|error| Status::internal(error.to_string()))
    }
}

impl Decoder for ReplyCodec {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining()).to_vec()))
    }
}

fn client_of(answer: Answer) -> (NodeManagerGrpcClient, Received, Bodies) {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let received = Received::default();
    let bodies = Bodies::default();
    let node = FakeNode {
        answer,
        received: received.clone(),
        bodies: bodies.clone(),
    };
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(node, incoming, std::future::pending())
            .await
            .expect("serve the fake node");
    });
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let client = NodeManagerGrpcClient::new(wrap_grpc_client_channel(channel));
    (client, received, bodies)
}

fn run(test: impl Future<Output = ()>) {
    pplx_space_tokio_runtime::build_multi_thread_runtime()
        .unwrap()
        .block_on(test);
}

fn methods(received: &Received) -> Vec<String> {
    let received = received.lock().unwrap();
    received.iter().map(|(method, _)| method.clone()).collect()
}

// The `grpc-timeout` header: up to 8 digits and a unit.
fn header_time(value: &str) -> Duration {
    let (digits, unit) = value.split_at(value.len() - 1);
    let count: u64 = digits.parse().unwrap();
    match unit {
        "H" => Duration::from_secs(count * 3600),
        "M" => Duration::from_secs(count * 60),
        "S" => Duration::from_secs(count),
        "m" => Duration::from_millis(count),
        "u" => Duration::from_micros(count),
        "n" => Duration::from_nanos(count),
        other => panic!("unknown unit {other}"),
    }
}

fn told(received: &Received) -> Vec<Option<Duration>> {
    let received = received.lock().unwrap();
    received
        .iter()
        .map(|(_, timeout)| timeout.as_deref().map(header_time))
        .collect()
}

async fn expect(call: Call, answer: Answer, expected: Reply) {
    let (mut client, received, _) = client_of(answer);
    assert_eq!(send(&mut client, call, true, AMPLE).await, Ok(expected));
    assert_eq!(methods(&received), [call.method()]);
}

#[test]
fn an_old_node_is_unsupported_not_unknown() {
    run(async {
        for call in CALLS {
            let (mut client, _, _) = client_of(Answer::Status(Code::Unimplemented));
            let sent = send(&mut client, call, true, AMPLE).await.unwrap();
            assert_eq!(boot_of(&sent).unwrap_or_default(), "", "{call:?}");
            expect(call, Answer::Status(Code::Unimplemented), bare(call, true)).await;
        }
    });
}

#[test]
fn a_lost_reply_is_outcome_unknown_never_a_refusal() {
    run(async {
        for call in CALLS {
            for code in [
                Code::Unavailable,
                Code::DeadlineExceeded,
                Code::Cancelled,
                Code::Internal,
                Code::Unknown,
                Code::InvalidArgument,
                Code::PermissionDenied,
                Code::ResourceExhausted,
            ] {
                expect(call, Answer::Status(code), bare(call, false)).await;
            }
            let (mut client, _, _) = client_of(Answer::Status(Code::Unavailable));
            let sent = send(&mut client, call, true, AMPLE).await.unwrap();
            assert_eq!(boot_of(&sent).unwrap_or_default(), "", "{call:?}");
            // 0 is a reply with no outcome; 99 is one from a newer node.
            // Entries that come with either are dropped.
            for outcome in [0, 99] {
                expect(call, Answer::Reply(reply(call, outcome)), bare(call, false)).await;
            }
        }
    });
}

#[test]
fn a_known_answer_passes_and_only_answered_carries_volumes() {
    run(async {
        for call in CALLS {
            let answered = reply(call, 1);
            expect(call, Answer::Reply(answered.clone()), answered).await;
        }
        // Busy, unsupported, unknown and, for a seal, superseded. The list has
        // no busy, so a 2 from it is a number with no name.
        for (call, outcome, read) in [
            (Call::Test, 2, 2),
            (Call::Test, 3, 3),
            (Call::Test, 4, 4),
            (Call::Seal, 2, 2),
            (Call::Seal, 3, 3),
            (Call::Seal, 4, 4),
            (Call::Seal, 5, 5),
            (Call::Rows, 2, 2),
            (Call::Rows, 3, 3),
            (Call::Rows, 4, 4),
            (Call::List, 2, 4),
            (Call::List, 3, 3),
            (Call::List, 4, 4),
        ] {
            let answer = Answer::Reply(reply(call, outcome));
            // The boot stays with the node's own word, and not with the
            // client's.
            let boot = if read == outcome { BOOT } else { "" };
            expect(call, answer, with_boot(empty(call, read), boot)).await;
        }
    });
}

#[test]
fn an_answer_that_cannot_be_read_whole_is_unknown() {
    run(async {
        let eight: Vec<String> = (0..8).map(volume).collect();
        let nine: Vec<String> = (0..9).map(volume).collect();
        let twice = vec![volume(1), volume(1)];
        for call in CHECKED {
            let full = reply_of(call, 1, &eight, 12);
            expect(call, Answer::Reply(full.clone()), full).await;
            for (volume_ids, code) in [(&nine, 1), (&twice, 1), (&eight, 0), (&eight, 14)] {
                let answer = Answer::Reply(reply_of(call, 1, volume_ids, code));
                expect(call, answer, bare(call, false)).await;
            }
        }

        let call = Call::List;
        let many = |count: usize| (0..count).map(volume).collect::<Vec<_>>();
        let full = reply_of(call, 1, &many(MAX_LISTED_UNSTORED_VOLUMES), 2);
        expect(call, Answer::Reply(full.clone()), full).await;
        let over = reply_of(call, 1, &many(MAX_LISTED_UNSTORED_VOLUMES + 1), 2);
        expect(call, Answer::Reply(over), bare(call, false)).await;
        for state in [0, 3] {
            let answer = Answer::Reply(reply_of(call, 1, &many(1), state));
            expect(call, answer, bare(call, false)).await;
        }
    });
}

#[test]
fn a_bad_request_and_no_time_left_send_nothing() {
    run(async {
        for call in CALLS {
            let (mut client, received, _) = client_of(Answer::Status(Code::Unimplemented));
            if CHECKED.contains(&call) {
                assert_eq!(
                    send(&mut client, call, false, AMPLE).await,
                    Err(VolumeSealCallError::Request(
                        VolumeSealRequestError::SandboxId
                    ))
                );
            }
            assert_eq!(
                send(&mut client, call, true, Duration::ZERO).await,
                Err(VolumeSealCallError::NoTimeLeft)
            );
            assert_eq!(methods(&received), Vec::<String>::new());
            // The same client does send a good request.
            send(&mut client, call, true, AMPLE).await.unwrap();
            assert_eq!(methods(&received), [call.method()]);
        }
    });
}

#[test]
fn the_node_is_told_the_calls_limit_or_the_time_left_when_that_is_less() {
    run(async {
        let short = Duration::from_secs(2);
        for call in CALLS {
            let (mut client, received, _) = client_of(Answer::Status(Code::Unimplemented));
            for time_left in [AMPLE, short] {
                let sent = send(&mut client, call, true, time_left).await;
                assert_eq!(sent, Ok(bare(call, true)));
            }
            assert_eq!(told(&received), [Some(call.limit()), Some(short)]);
        }
    });
}

/// The step of the clock of a runtime's timers.
const TICK: Duration = Duration::from_millis(1);

/// Stops the paused clock from moving by itself while a blocking task runs, so
/// that only `advance` moves it. Dropping the sender ends the task.
fn hold_clock() -> std::sync::mpsc::Sender<()> {
    let (release, held) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || held.recv());
    release
}

/// Runs the other tasks and their sockets, with the clock where it is, until
/// `done`.
async fn until(failure: &str, mut done: impl FnMut() -> bool) {
    let guard = Instant::now();
    while !done() {
        assert!(guard.elapsed() < BOUND, "{failure}");
        tokio::task::yield_now().await;
    }
}

/// Sends the call to a node that never finishes its reply. The call still runs
/// just before `end`, has ended just after it as unknown, and was sent once
/// with `end` as its time.
async fn ends_at(call: Call, answer: Answer, time_left: Duration, end: Duration) {
    let _held = hold_clock();
    let (mut client, received, _) = client_of(answer);
    let started = tokio::time::Instant::now();
    let sent = tokio::spawn(async move { send(&mut client, call, true, time_left).await });
    until("the node got no request", || {
        !received.lock().unwrap().is_empty()
    })
    .await;

    tokio::time::advance(end - TICK).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let at = started.elapsed();
    assert!(!sent.is_finished(), "{call:?}: ended by {at:?}");

    tokio::time::advance(TICK * 2).await;
    until("the call did not end at its time", || sent.is_finished()).await;
    assert_eq!(sent.await.unwrap(), Ok(bare(call, false)), "{call:?}");
    assert_eq!(told(&received), [Some(end)], "{call:?}");
}

#[tokio::test(start_paused = true)]
async fn a_call_with_no_answer_ends_at_the_time_left_and_is_sent_once() {
    let time_left = Duration::from_millis(500);
    for call in CALLS {
        for answer in [Answer::Silent, Answer::Stalls] {
            ends_at(call, answer, time_left, time_left).await;
        }
    }
}

// The caller has far longer, so only the call's own limit can end it.
#[tokio::test(start_paused = true)]
async fn a_call_with_no_answer_ends_at_its_own_limit() {
    for call in CALLS {
        ends_at(call, Answer::Silent, AMPLE, call.limit()).await;
    }
}

#[test]
fn a_test_reaches_the_node_with_its_flush() {
    run(async {
        for flush in [true, false] {
            let (mut client, _, bodies) = client_of(Answer::Status(Code::Unimplemented));
            test_sandbox_volume_seal_once(&mut client, test_request(flush), AMPLE)
                .await
                .unwrap();
            let bodies = bodies.lock().unwrap();
            let sent = TestSandboxVolumeSealRequest::decode(bodies[0].as_slice()).unwrap();
            assert_eq!(sent, test_request(flush));
        }
    });
}

#[test]
fn the_nodes_boot_arrives_as_it_was_sent() {
    run(async {
        // The client checks no form: what a node sends is what a caller gets.
        for boot in [BOOT, "Not A Boot\n"] {
            for call in [Call::Seal, Call::Rows, Call::List] {
                let answer = Answer::Reply(with_boot(reply(call, 1), boot));
                let (mut client, _, _) = client_of(answer);
                let sent = send(&mut client, call, true, AMPLE).await.unwrap();
                assert_eq!(boot_of(&sent), Some(boot), "{call:?}");
            }
        }
    });
}

#[test]
fn a_seal_for_two_points_is_not_sent() {
    run(async {
        let (mut client, received, _) = client_of(Answer::Reply(reply(Call::Seal, 1)));
        let request = SealSandboxVolumesRequest {
            sandbox_id: SANDBOX.into(),
            try_id: "try-1".into(),
            checkpoint_name: Some("f-1m-20260101T000000Z".into()),
            execution_fence: Some(Default::default()),
            artifact_id: Some(ARTIFACT.into()),
            ..Default::default()
        };
        assert_eq!(
            seal_sandbox_volumes_once(&mut client, request, AMPLE).await,
            Err(VolumeSealCallError::Request(
                VolumeSealRequestError::TwoPoints
            ))
        );
        assert!(methods(&received).is_empty());
    });
}

#[test]
fn a_seal_with_no_serve_number_is_not_sent() {
    run(async {
        let (mut client, received, _) = client_of(Answer::Reply(reply(Call::Seal, 1)));
        let request = SealSandboxVolumesRequest {
            sandbox_id: SANDBOX.into(),
            try_id: "try-1".into(),
            checkpoint_name: Some("f-1m-20260101T000000Z".into()),
            execution_fence: Some(Default::default()),
            attaches: vec![crate::proto::SealVolumeAttach {
                volume_id: VOLUME.into(),
                attach_operation_id: "op-attach".into(),
                attach_counter: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        let sent = seal_sandbox_volumes_once(&mut client, request, AMPLE).await;
        assert_eq!(
            sent.map_err(|error| error.to_string()),
            Err("an attach has no serve_counter".to_owned())
        );
        assert!(methods(&received).is_empty());
    });
}

#[test]
fn a_seals_artifact_arrives_as_it_was_sent() {
    run(async {
        let (mut client, _, bodies) = client_of(Answer::Reply(reply(Call::Seal, 1)));
        let request = SealSandboxVolumesRequest {
            sandbox_id: SANDBOX.into(),
            try_id: "try-1".into(),
            artifact_id: Some(ARTIFACT.into()),
            ..Default::default()
        };
        seal_sandbox_volumes_once(&mut client, request, AMPLE)
            .await
            .unwrap();
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 1);
        let got = SealSandboxVolumesRequest::decode(bodies[0].as_slice()).unwrap();
        assert_eq!(got.artifact_id.as_deref(), Some(ARTIFACT));
        assert_eq!(got.execution_fence, None);
        assert!(got.attaches.is_empty());
    });
}

/// The outer wait of a test, so that no call can hang the set.
const BOUND: Duration = Duration::from_secs(5);

fn channel_client(address: std::net::SocketAddr) -> NodeManagerGrpcClient {
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    NodeManagerGrpcClient::new(wrap_grpc_client_channel(channel))
}

fn serve_node<S>(node: S) -> NodeManagerGrpcClient
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(node, incoming, std::future::pending())
            .await
            .expect("serve the fake node");
    });
    channel_client(address)
}

/// A node that marks its reply with an encoding the client never offered.
#[derive(Clone)]
struct EncodedReply(FakeNode);

impl Service<http::Request<Body>> for EncodedReply {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let reply = self.0.call(request);
        Box::pin(async move {
            let mut reply = reply.await?;
            reply
                .headers_mut()
                .insert("grpc-encoding", http::HeaderValue::from_static("gzip"));
            Ok(reply)
        })
    }
}

/// The node did the work and answered, and the client cannot read the
/// reply: that is a lost reply, "unknown", never "unsupported".
#[test]
fn a_seal_whose_reply_has_an_unread_encoding_is_unknown_never_unsupported() {
    run(async {
        let mut got = Vec::new();
        for call in CALLS {
            let received = Received::default();
            let node = EncodedReply(FakeNode {
                answer: Answer::Reply(reply(call, 1)),
                received: received.clone(),
                bodies: Bodies::default(),
            });
            let mut client = serve_node(node);
            let sent = tokio::time::timeout(BOUND, send(&mut client, call, true, AMPLE)).await;
            assert_eq!(methods(&received), [call.method()]);
            got.push((call, sent.expect("in time")));
        }
        let wanted: Vec<_> = CALLS.map(|call| (call, Ok(bare(call, false)))).into();
        assert_eq!(got, wanted);
    });
}

/// The client reads a list of 16384 entries and not one of 16385, by
/// number, and a list too big to decode is unknown.
#[test]
fn the_list_is_read_at_16384_and_not_at_16385_by_number() {
    run(async {
        let list = |count: usize, sandbox_id: &str| ListUnstoredSandboxVolumesResponse {
            node_boot: BOOT.into(),
            outcome: 1,
            volumes: (0..count)
                .map(|index| UnstoredVolume {
                    sandbox_id: sandbox_id.into(),
                    volume_id: volume(index),
                    state: 2,
                })
                .collect(),
            unreadable_records: 0,
            complete: true,
        };
        let full = list(16_384, SANDBOX);
        assert_eq!(SANDBOX.len(), 36);
        assert!(full.encoded_len() < 4 * 1024 * 1024);
        let over = list(16_385, SANDBOX);
        let huge = list(16_384, &"s".repeat(300));
        assert!(huge.encoded_len() > 4 * 1024 * 1024);

        for (name, sent, read) in [
            ("16384", full.clone(), Reply::List(full)),
            ("16385", over, bare(Call::List, false)),
            ("over 4 MiB", huge, bare(Call::List, false)),
        ] {
            let (mut client, _, _) = client_of(Answer::Reply(Reply::List(sent)));
            let got = tokio::time::timeout(BOUND, send(&mut client, Call::List, true, AMPLE))
                .await
                .expect("in time");
            assert!(got == Ok(read), "{name} entries were not read as wanted");
        }
    });
}

/// Only "no such call" is "unsupported"; every other refusal is
/// "unknown", with no volume and no boot.
#[test]
fn an_old_node_and_a_node_that_refuses_are_told_apart() {
    run(async {
        for call in CALLS {
            for code in [
                Code::Unimplemented,
                Code::PermissionDenied,
                Code::Unauthenticated,
                Code::NotFound,
                Code::FailedPrecondition,
                Code::Aborted,
                Code::OutOfRange,
                Code::DataLoss,
            ] {
                let wanted = bare(call, code == Code::Unimplemented);
                let (mut client, _, _) = client_of(Answer::Status(code));
                let got = tokio::time::timeout(BOUND, send(&mut client, call, true, AMPLE))
                    .await
                    .expect("in time");
                assert_eq!(got, Ok(wanted), "{call:?} {code:?}");
            }
        }
    });
}

/// A deadline that ends first is "unknown" with no boot, and the request is sent
/// at most once.
#[tokio::test(start_paused = true)]
async fn a_deadline_that_ends_first_is_unknown_and_keeps_no_boot() {
    for call in CALLS {
        for answer in [Answer::Stalls, Answer::Silent] {
            let time_left = Duration::from_millis(100);
            ends_at(call, answer.clone(), time_left, time_left).await;

            // Too short for the node to be sure to get the request.
            let _held = hold_clock();
            let (mut client, received, _) = client_of(answer);
            let sent = tokio::spawn(async move {
                send(&mut client, call, true, Duration::from_nanos(1)).await
            });
            tokio::task::yield_now().await;
            tokio::time::advance(TICK * 2).await;
            until("the call did not end", || sent.is_finished()).await;
            assert_eq!(sent.await.unwrap(), Ok(bare(call, false)), "{call:?}");
            assert!(methods(&received).len() <= 1);
        }
    }
}

/// Sends the same request three times to a node that is unavailable and returns
/// what the node got.
macro_rules! three_times {
    ($send:ident, $request:expr, $type:ty) => {{
        let (mut client, _, bodies) = client_of(Answer::Status(Code::Unavailable));
        for _ in 0..3 {
            let got =
                tokio::time::timeout(BOUND, $send(&mut client, $request.clone(), AMPLE)).await;
            got.expect("in time").unwrap();
        }
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 3);
        assert_eq!(bodies[0], bodies[1]);
        assert_eq!(bodies[0], bodies[2]);
        <$type>::decode(bodies[0].as_slice()).unwrap()
    }};
}

/// Each call reaches the node with every field as the caller gave it,
/// and a repeat after "unknown" is the same bytes.
#[test]
fn a_repeat_after_unknown_is_the_same_bytes() {
    use crate::proto::{ExecutionFence, SealVolumeAttach};

    run(async {
        let attach = |index: usize| SealVolumeAttach {
            volume_id: volume(index),
            attach_operation_id: format!("op-{index}"),
            attach_counter: u64::MAX,
            serve_counter: u64::MAX - index as u64,
        };
        // Every field is written out, so that a new one stops the build here.
        let for_checkpoint = SealSandboxVolumesRequest {
            sandbox_id: SANDBOX.into(),
            try_id: "try-7".into(),
            volume_ids: vec![volume(2), volume(1)],
            checkpoint_name: Some("f-1m-20260101T000000Z".into()),
            execution_fence: Some(ExecutionFence {
                execution_id: "execution-1".into(),
                previous_id: Some("execution-0".into()),
            }),
            attaches: vec![attach(2), attach(1)],
            artifact_id: None,
        };
        let for_artifact = SealSandboxVolumesRequest {
            sandbox_id: SANDBOX.into(),
            try_id: "try-8".into(),
            volume_ids: vec![volume(3), volume(1)],
            checkpoint_name: None,
            execution_fence: None,
            attaches: Vec::new(),
            artifact_id: Some(ARTIFACT.into()),
        };
        for request in [for_checkpoint, for_artifact] {
            let got = three_times!(
                seal_sandbox_volumes_once,
                request,
                SealSandboxVolumesRequest
            );
            assert_eq!(got, request);
        }

        let rows = ReadSandboxVolumeRowsRequest {
            sandbox_id: SANDBOX.into(),
            volume_ids: vec![volume(2), volume(1)],
            level: 2,
            wait_ms: 1_234,
        };
        let got = three_times!(
            read_sandbox_volume_rows_once,
            rows,
            ReadSandboxVolumeRowsRequest
        );
        assert_eq!(got, rows);

        let test = TestSandboxVolumeSealRequest {
            sandbox_id: SANDBOX.into(),
            flush: true,
        };
        let got = three_times!(
            test_sandbox_volume_seal_once,
            test,
            TestSandboxVolumeSealRequest
        );
        assert_eq!(got, test);

        let list = ListUnstoredSandboxVolumesRequest {};
        let got = three_times!(
            list_unstored_sandbox_volumes_once,
            list,
            ListUnstoredSandboxVolumesRequest
        );
        assert_eq!(got, list);
    });
}

/// The boot of a restarted node reaches the caller as sent, and proves
/// nothing against the boot the caller holds.
#[test]
fn an_answer_of_a_restarted_node_is_read_but_proves_nothing() {
    run(async {
        const OTHER_BOOT: &str = "3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5f";
        let sandbox = "019d84bd-280d-7331-99c6-b63377f3a3a9";
        for (boot, proves) in [(BOOT, true), (OTHER_BOOT, false), ("", false)] {
            let answer = with_boot(reply(Call::Rows, 1), boot);
            let (mut client, _, _) = client_of(Answer::Reply(answer.clone()));
            let got = tokio::time::timeout(BOUND, send(&mut client, Call::Rows, true, AMPLE))
                .await
                .expect("in time");
            assert_eq!(got, Ok(answer));
            let Ok(Reply::Rows(rows)) = got else {
                panic!("not a rows reply");
            };
            assert_eq!(rows.nothing_owed(VOLUME, BOOT), proves, "{boot:?}");

            let answer = Reply::List(ListUnstoredSandboxVolumesResponse {
                node_boot: boot.into(),
                outcome: 1,
                volumes: Vec::new(),
                unreadable_records: 0,
                complete: true,
            });
            let (mut client, _, _) = client_of(Answer::Reply(answer.clone()));
            let got = tokio::time::timeout(BOUND, send(&mut client, Call::List, true, AMPLE))
                .await
                .expect("in time");
            assert_eq!(got, Ok(answer));
            let Ok(Reply::List(list)) = got else {
                panic!("not a list reply");
            };
            assert_eq!(
                list.nothing_left(sandbox.parse().unwrap(), BOOT),
                proves,
                "{boot:?}"
            );
        }
    });
}

/// A node that replies with these bytes as its message, whatever they are.
#[derive(Clone)]
struct RawNode(Vec<u8>);

impl Service<http::Request<Body>> for RawNode {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let bytes = self.0.clone();
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(RawCodec);
            Ok(grpc.unary(RawReply(bytes), request).await)
        })
    }
}

struct RawReply(Vec<u8>);

impl tonic::server::UnaryService<Vec<u8>> for RawReply {
    type Response = Vec<u8>;
    type Future = BoxFuture<tonic::Response<Vec<u8>>, Status>;

    fn call(&mut self, _request: Request<Vec<u8>>) -> Self::Future {
        let bytes = self.0.clone();
        Box::pin(async move { Ok(tonic::Response::new(bytes)) })
    }
}

struct RawCodec;

impl Codec for RawCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = RawCodec;
    type Decoder = ReplyCodec;

    fn encoder(&mut self) -> Self::Encoder {
        RawCodec
    }

    fn decoder(&mut self) -> Self::Decoder {
        ReplyCodec
    }
}

impl Encoder for RawCodec {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, item: Vec<u8>, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        prost::bytes::BufMut::put_slice(dst, &item);
        Ok(())
    }
}

fn encoded_bytes(reply: &Reply) -> Vec<u8> {
    match reply {
        Reply::Test(message) => message.encode_to_vec(),
        Reply::Seal(message) => message.encode_to_vec(),
        Reply::Rows(message) => message.encode_to_vec(),
        Reply::List(message) => message.encode_to_vec(),
    }
}

fn decodes(call: Call, bytes: &[u8]) -> bool {
    match call {
        Call::Test => TestSandboxVolumeSealResponse::decode(bytes).is_ok(),
        Call::Seal => SealSandboxVolumesResponse::decode(bytes).is_ok(),
        Call::Rows => ReadSandboxVolumeRowsResponse::decode(bytes).is_ok(),
        Call::List => ListUnstoredSandboxVolumesResponse::decode(bytes).is_ok(),
    }
}

/// A reply of broken bytes, or of no bytes, is "unknown".
#[test]
fn a_reply_of_broken_bytes_is_unknown() {
    run(async {
        for call in CALLS {
            let good = encoded_bytes(&reply(call, 1));
            let cut = good[..good.len() - 1].to_vec();
            let mut not_utf8 = good.clone();
            let at = good
                .windows(VOLUME.len())
                .position(|window| window == VOLUME.as_bytes())
                .expect("the volume ID");
            not_utf8[at] = 0xff;
            assert!(!decodes(call, &cut), "{call:?}: the cut bytes decode");
            assert!(!decodes(call, &not_utf8), "{call:?}: 0xFF decodes");
            for (name, bytes) in [("cut", cut), ("0xFF", not_utf8), ("empty", Vec::new())] {
                let mut client = serve_node(RawNode(bytes));
                let got = tokio::time::timeout(BOUND, send(&mut client, call, true, AMPLE))
                    .await
                    .expect("in time");
                assert_eq!(got, Ok(bare(call, false)), "{call:?} {name}");
            }
        }
    });
}

/// With far more time left than the call needs, a read of rows that
/// asks for 2 s is told its own limit: the wait and the 5 s margin ("The call
/// waits at most `wait_ms` and [`ROWS_CALL_MARGIN`]"), not the time left.
#[test]
fn a_read_of_rows_with_time_to_spare_is_told_its_wait_and_margin() {
    run(async {
        let (mut client, received, _) = client_of(Answer::Status(Code::Unimplemented));
        let request = ReadSandboxVolumeRowsRequest {
            sandbox_id: SANDBOX.into(),
            volume_ids: Vec::new(),
            level: 1,
            wait_ms: 2_000,
        };
        tokio::time::timeout(
            BOUND,
            read_sandbox_volume_rows_once(&mut client, request, Duration::from_secs(60)),
        )
        .await
        .expect("in time")
        .unwrap();
        assert_eq!(told(&received), [Some(Duration::from_secs(7))]);
    });
}
