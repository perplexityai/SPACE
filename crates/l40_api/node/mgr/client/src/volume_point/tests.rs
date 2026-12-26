use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use pplx_space_node_mgr_protocol::volume_point::VolumePointRequestError;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::yield_now;
use tonic::body::Body;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{BoxFuture, BoxStream, Context, Poll, Service, http, tokio_stream};
use tonic::transport::Channel;
use tonic::transport::server::TcpIncoming;

use super::*;
use crate::proto::{SandboxVolume, VolumePointEvidence};
use crate::wrap_grpc_client_channel;

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const VOLUME: &str = "00000000-0000-4000-8000-000000000001";
const NAME: &str = "f-1m-20260101T000000Z";
/// Longer than any answer of the fake on this host takes.
const AMPLE: Duration = Duration::from_secs(30);
/// How far past its time limit a call may end, on the paused clock.
const MARGIN: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Call {
    Point,
    Restore,
    Drop,
    List,
}

const CALLS: [Call; 4] = [Call::Point, Call::Restore, Call::Drop, Call::List];

impl Call {
    fn method(self) -> &'static str {
        match self {
            Self::Point => "PointVolume",
            Self::Restore => "RestoreVolumePoint",
            Self::Drop => "DropVolumePoints",
            Self::List => "ListSandboxVolumes",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Reply {
    Point(PointVolumeResponse),
    Restore(RestoreVolumePointResponse),
    Drop(DropVolumePointsResponse),
    List(ListSandboxVolumesResponse),
}

/// A reply of the call with this outcome, a number and full evidence.
fn reply(call: Call, outcome: i32) -> Reply {
    let save_counter = Some(7);
    let evidence = Some(VolumePointEvidence {
        no_point: true,
        disk_not_replaced: true,
    });
    match call {
        Call::Point => Reply::Point(PointVolumeResponse {
            outcome,
            save_counter,
            evidence,
        }),
        Call::Restore => Reply::Restore(RestoreVolumePointResponse {
            outcome,
            save_counter,
            evidence,
        }),
        Call::Drop => Reply::Drop(DropVolumePointsResponse { outcome }),
        Call::List => Reply::List(ListSandboxVolumesResponse {
            outcome,
            volumes: vec![SandboxVolume {
                volume_id: VOLUME.into(),
                attach_operation_id: "op-attach".into(),
                path: "/volumes/0".into(),
                ..Default::default()
            }],
        }),
    }
}

/// An answer that carries its outcome and nothing else.
fn bare(call: Call, unsupported: bool) -> Reply {
    match call {
        Call::Point => Reply::Point(PointVolumeResponse {
            outcome: if unsupported {
                PointOutcome::PointsUnsupported
            } else {
                PointOutcome::PointOutcomeUnknown
            }
            .into(),
            save_counter: None,
            evidence: None,
        }),
        Call::Restore => Reply::Restore(RestoreVolumePointResponse {
            outcome: if unsupported {
                RestoreOutcome::PointsUnsupported
            } else {
                RestoreOutcome::RestoreOutcomeUnknown
            }
            .into(),
            save_counter: None,
            evidence: None,
        }),
        Call::Drop => Reply::Drop(DropVolumePointsResponse {
            outcome: if unsupported {
                DropOutcome::PointsUnsupported
            } else {
                DropOutcome::DropOutcomeUnknown
            }
            .into(),
        }),
        Call::List => Reply::List(ListSandboxVolumesResponse {
            outcome: if unsupported {
                ListOutcome::ListUnsupported
            } else {
                ListOutcome::ListUnreadable
            }
            .into(),
            volumes: Vec::new(),
        }),
    }
}

fn point_request() -> PointVolumeRequest {
    PointVolumeRequest {
        sandbox_id: SANDBOX.into(),
        volume_id: VOLUME.into(),
        checkpoint_name: NAME.into(),
        attach_operation_id: "op-attach".into(),
        attach_counter: 3,
        execution_fence: Some(Default::default()),
    }
}

/// Sends a good request of the call, or one with a sandbox ID that fails its
/// check.
async fn send(
    client: &mut NodeManagerGrpcClient,
    call: Call,
    good: bool,
    time_left: Duration,
) -> Result<Reply, VolumeListError> {
    let point = point_request();
    let sandbox_id = if good {
        point.sandbox_id.clone()
    } else {
        "sandbox".into()
    };
    Ok(match call {
        Call::Point => Reply::Point(
            point_volume_once(
                client,
                PointVolumeRequest {
                    sandbox_id,
                    ..point
                },
                time_left,
            )
            .await?,
        ),
        Call::Restore => Reply::Restore(
            restore_volume_point_once(
                client,
                RestoreVolumePointRequest {
                    sandbox_id,
                    volume_id: point.volume_id,
                    checkpoint_name: point.checkpoint_name,
                    attach_operation_id: point.attach_operation_id,
                    attach_counter: point.attach_counter,
                    execution_fence: point.execution_fence,
                },
                time_left,
            )
            .await?,
        ),
        Call::Drop => Reply::Drop(
            drop_volume_points_once(
                client,
                DropVolumePointsRequest {
                    sandbox_id,
                    volume_id: point.volume_id,
                    checkpoint_names: vec![point.checkpoint_name],
                },
                time_left,
            )
            .await?,
        ),
        Call::List => Reply::List(
            list_sandbox_volumes_once(client, ListSandboxVolumesRequest { sandbox_id }, time_left)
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
    /// The reply, marked with an encoding that the client did not offer.
    Encoded(Reply),
}

/// The method and the `grpc-timeout` of each request the node got, in order.
type Received = Arc<Mutex<Vec<(String, Option<String>)>>>;

#[derive(Clone)]
struct FakeNode {
    answer: Answer,
    received: Received,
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
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(ReplyCodec);
            Ok(match answer {
                Answer::Stalls => grpc.server_streaming(Stall, request).await,
                Answer::Encoded(reply) => {
                    let mut response = grpc.unary(Once(Answer::Reply(reply)), request).await;
                    let gzip = http::HeaderValue::from_static("gzip");
                    response.headers_mut().insert("grpc-encoding", gzip);
                    response
                }
                answer => grpc.unary(Once(answer), request).await,
            })
        })
    }
}

struct Once(Answer);

// Every request starts with the sandbox ID, so the list's request type reads
// all four.
impl tonic::server::UnaryService<ListSandboxVolumesRequest> for Once {
    type Response = Reply;
    type Future = BoxFuture<tonic::Response<Reply>, Status>;

    fn call(&mut self, _request: Request<ListSandboxVolumesRequest>) -> Self::Future {
        let answer = self.0.clone();
        Box::pin(async move {
            match answer {
                Answer::Status(code) => Err(Status::new(code, "injected")),
                Answer::Reply(reply) => Ok(tonic::Response::new(reply)),
                Answer::Silent | Answer::Stalls => std::future::pending().await,
                Answer::Encoded(_) => unreachable!("answered as a reply"),
            }
        })
    }
}

struct Stall;

impl tonic::server::ServerStreamingService<ListSandboxVolumesRequest> for Stall {
    type Response = Reply;
    type ResponseStream = BoxStream<Reply>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, Status>;

    fn call(&mut self, _request: Request<ListSandboxVolumesRequest>) -> Self::Future {
        Box::pin(async {
            let never: Self::ResponseStream = Box::pin(tokio_stream::pending());
            Ok(tonic::Response::new(never))
        })
    }
}

struct ReplyCodec;

impl Codec for ReplyCodec {
    type Encode = Reply;
    type Decode = ListSandboxVolumesRequest;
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
            Reply::Point(message) => message.encode(dst),
            Reply::Restore(message) => message.encode(dst),
            Reply::Drop(message) => message.encode(dst),
            Reply::List(message) => message.encode(dst),
        }
        .map_err(|error| Status::internal(error.to_string()))
    }
}

impl Decoder for ReplyCodec {
    type Item = ListSandboxVolumesRequest;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        ListSandboxVolumesRequest::decode(src)
            .map(Some)
            .map_err(|error| Status::internal(error.to_string()))
    }
}

fn serve(answer: Answer) -> (SocketAddr, Received) {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let received = Received::default();
    let node = FakeNode {
        answer,
        received: received.clone(),
    };
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(node, incoming, std::future::pending())
            .await
            .expect("serve the fake node");
    });
    (address, received)
}

fn client_to(address: SocketAddr) -> NodeManagerGrpcClient {
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    NodeManagerGrpcClient::new(wrap_grpc_client_channel(channel))
}

fn client_of(answer: Answer) -> (NodeManagerGrpcClient, Received) {
    let (address, received) = serve(answer);
    (client_to(address), received)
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

async fn expect(call: Call, answer: Answer, expected: Reply) {
    let (mut client, received) = client_of(answer);
    assert_eq!(send(&mut client, call, true, AMPLE).await, Ok(expected));
    assert_eq!(methods(&received), [call.method()]);
}

fn entry(volume_id: &str, slot: u32, point_names: &[&str]) -> SandboxVolume {
    SandboxVolume {
        volume_id: volume_id.into(),
        slot,
        attach_operation_id: "op-attach".into(),
        path: format!("/volumes/{slot}"),
        point_names: point_names.iter().map(|&name| name.to_owned()).collect(),
        ..Default::default()
    }
}

async fn expect_fault(answer: Answer, fault: VolumeListFault) {
    let (mut client, received) = client_of(answer);
    assert_eq!(
        send(&mut client, Call::List, true, AMPLE).await,
        Err(VolumeListError::BrokenList(fault))
    );
    assert_eq!(methods(&received), [Call::List.method()]);
}

#[test]
fn an_old_node_is_unsupported_not_unknown() {
    run(async {
        for call in CALLS {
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
            // 0 is a reply with no outcome; 99 is one from a newer node. A
            // number, evidence or entries that come with either are dropped.
            for outcome in [0, 99] {
                expect(call, Answer::Reply(reply(call, outcome)), bare(call, false)).await;
            }
        }
    });
}

#[test]
fn a_taken_or_restored_reply_without_a_number_is_unknown() {
    run(async {
        let taken = PointVolumeResponse {
            outcome: PointOutcome::PointTaken.into(),
            save_counter: None,
            evidence: None,
        };
        let answer = Answer::Reply(Reply::Point(taken));
        expect(Call::Point, answer, bare(Call::Point, false)).await;
        let restored = RestoreVolumePointResponse {
            outcome: RestoreOutcome::PointRestored.into(),
            save_counter: None,
            evidence: None,
        };
        let answer = Answer::Reply(Reply::Restore(restored));
        expect(Call::Restore, answer, bare(Call::Restore, false)).await;
    });
}

#[test]
fn a_known_answer_passes_unchanged() {
    run(async {
        // Every outcome this build knows, with its number and evidence.
        for (call, last) in [
            (Call::Point, 8),
            (Call::Restore, 8),
            (Call::Drop, 4),
            (Call::List, 1),
        ] {
            for outcome in 1..=last {
                let known = reply(call, outcome);
                expect(call, Answer::Reply(known.clone()), known).await;
            }
        }
        // A node's own "no list" answer keeps its outcome and no entry.
        for (outcome, unsupported) in [(2, false), (3, true)] {
            let answer = Answer::Reply(reply(Call::List, outcome));
            expect(Call::List, answer, bare(Call::List, unsupported)).await;
        }
    });
}

#[test]
fn a_bad_request_and_no_time_left_send_nothing() {
    run(async {
        for call in CALLS {
            let (mut client, received) = client_of(Answer::Status(Code::Unimplemented));
            assert_eq!(
                send(&mut client, call, false, AMPLE).await,
                Err(VolumeListError::NotSent(VolumePointCallError::Request(
                    VolumePointRequestError::SandboxId
                )))
            );
            assert_eq!(
                send(&mut client, call, true, Duration::ZERO).await,
                Err(VolumeListError::NotSent(VolumePointCallError::NoTimeLeft))
            );
            assert_eq!(methods(&received), Vec::<String>::new());
            // The same client does send a good request.
            send(&mut client, call, true, AMPLE).await.unwrap();
            assert_eq!(methods(&received), [call.method()]);
        }
    });
}

/// The data of the PING that the relay sends behind a reply's headers.
const PROBE: [u8; 8] = *b"headers?";

/// One HTTP/2 frame: its 9 byte head and its payload.
async fn read_frame(from: &mut OwnedReadHalf) -> std::io::Result<Vec<u8>> {
    let mut frame = vec![0; 9];
    from.read_exact(&mut frame).await?;
    let length = u32::from_be_bytes([0, frame[0], frame[1], frame[2]]);
    frame.resize(9 + length as usize, 0);
    from.read_exact(&mut frame[9..]).await?;
    Ok(frame)
}

/// Relays one connection to the node. The flag is set once the client has read
/// the headers of a reply: it has then answered a PING sent behind them, and it
/// reads frames in order.
async fn relay(node: SocketAddr) -> (SocketAddr, Arc<AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let headers_read = Arc::new(AtomicBool::new(false));
    let read = headers_read.clone();
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let (mut from_client, mut to_client) = client.into_split();
        let node = TcpStream::connect(node).await.unwrap();
        let (mut from_node, mut to_node) = node.into_split();
        let down = async {
            while let Ok(frame) = read_frame(&mut from_node).await {
                to_client.write_all(&frame).await.unwrap();
                // A HEADERS frame that ends its block.
                if frame[3] == 1 && frame[4] & 4 != 0 {
                    let head = [0, 0, 8, 6, 0, 0, 0, 0, 0];
                    let ping = [&head[..], &PROBE].concat();
                    to_client.write_all(&ping).await.unwrap();
                }
            }
        };
        let up = async {
            let mut preface = [0; 24];
            from_client.read_exact(&mut preface).await.unwrap();
            to_node.write_all(&preface).await.unwrap();
            while let Ok(frame) = read_frame(&mut from_client).await {
                // The answer to the relay's own PING stops here.
                if frame[3] == 6 && frame[4] == 1 && frame[9..] == PROBE {
                    read.store(true, Ordering::SeqCst);
                } else {
                    to_node.write_all(&frame).await.unwrap();
                }
            }
        };
        tokio::join!(down, up);
    });
    (address, headers_read)
}

// Runs the other tasks and reads the sockets. The test task stays runnable, so
// the paused clock moves only when the test advances it.
async fn turn() {
    for _ in 0..100 {
        yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_call_with_no_answer_ends_at_its_time_limit_and_is_sent_once() {
    let limit = Duration::from_millis(500);
    let tick = Duration::from_millis(1);
    for call in CALLS {
        for stalls in [false, true] {
            let answer = if stalls {
                Answer::Stalls
            } else {
                Answer::Silent
            };
            let (node, received) = serve(answer);
            // Only a stalled reply has headers that the client must read.
            let (address, headers_read) = if stalls {
                let (address, headers_read) = relay(node).await;
                (address, Some(headers_read))
            } else {
                (node, None)
            };
            let mut client = client_to(address);
            let started = tokio::time::Instant::now();
            let answered = tokio::spawn(async move { send(&mut client, call, true, limit).await });
            // Real time, only so that a request that never arrives fails.
            let real_start = Instant::now();
            while received.lock().unwrap().is_empty()
                || headers_read
                    .as_ref()
                    .is_some_and(|read| !read.load(Ordering::SeqCst))
            {
                assert!(!answered.is_finished(), "{call:?} {stalls} ended too early");
                assert!(
                    real_start.elapsed() < Duration::from_secs(5),
                    "{call:?} {stalls} did not arrive"
                );
                yield_now().await;
            }
            // What the client has read reaches the call.
            turn().await;
            assert_eq!(started.elapsed(), Duration::ZERO);

            tokio::time::advance(limit - tick).await;
            turn().await;
            assert!(!answered.is_finished(), "{call:?} {stalls} ended early");
            tokio::time::advance(tick + MARGIN).await;
            turn().await;
            assert!(answered.is_finished(), "{call:?} {stalls} still waits");

            assert_eq!(answered.await.unwrap(), Ok(bare(call, false)));
            let received = received.lock().unwrap();
            assert_eq!(received.len(), 1);
            let told = received[0].1.as_deref().map(header_time);
            assert_eq!(told, Some(limit));
        }
    }
}

#[test]
fn a_time_above_one_hour_is_told_as_one_hour() {
    run(async {
        for call in CALLS {
            let (mut client, received) = client_of(Answer::Status(Code::Unimplemented));
            let sent = send(&mut client, call, true, Duration::MAX).await;
            assert_eq!(sent, Ok(bare(call, true)));
            let received = received.lock().unwrap();
            let told = received[0].1.as_deref().map(header_time);
            assert_eq!(told, Some(Duration::from_secs(3600)));
        }
    });
}

#[test]
fn an_entry_with_too_many_point_names_makes_the_list_unreadable() {
    run(async {
        let list = |names: usize| ListSandboxVolumesResponse {
            outcome: ListOutcome::Listed.into(),
            volumes: vec![SandboxVolume {
                point_names: (0..names).map(|index| format!("{index:03}")).collect(),
                ..entry(VOLUME, 0, &[])
            }],
        };
        let full = Reply::List(list(256));
        expect(Call::List, Answer::Reply(full.clone()), full).await;
        let over = Answer::Reply(Reply::List(list(257)));
        expect_fault(over, VolumeListFault::PointNameCount).await;
    });
}

#[test]
fn a_listed_answer_that_breaks_a_rule_of_the_wire_is_refused_by_name() {
    use VolumeListFault as F;

    run(async {
        let listed = |volumes| {
            Answer::Reply(Reply::List(ListSandboxVolumesResponse {
                outcome: ListOutcome::Listed.into(),
                volumes,
            }))
        };
        let other = "00000000-0000-4000-8000-000000000002";
        let upper = "00000000-0000-4000-8000-00000000000A";
        let too_long = "a".repeat(209);
        let one = |names: &[&str]| vec![entry(VOLUME, 0, names)];
        let cases = [
            (vec![entry("", 0, &[])], F::MissingVolumeId),
            (vec![entry(upper, 0, &[])], F::VolumeId),
            (
                vec![entry(VOLUME, 0, &[]), entry(VOLUME, 1, &[])],
                F::DuplicateVolume,
            ),
            (
                vec![entry(VOLUME, 0, &[]), entry(other, 0, &[])],
                F::DuplicateSlot,
            ),
            (one(&["b", "a"]), F::PointNameOrder),
            (one(&["a", "a"]), F::DuplicatePointName),
            (one(&[&too_long]), F::PointNameLength),
            (one(&["a/b"]), F::PointName),
        ];
        for (volumes, fault) in cases {
            expect_fault(listed(volumes), fault).await;
        }

        let good = vec![entry(VOLUME, 0, &["a", "b"]), entry(other, 1, &["a"])];
        let Answer::Reply(expected) = listed(good) else {
            unreachable!("a reply");
        };
        expect(Call::List, Answer::Reply(expected.clone()), expected).await;
    });
}

#[test]
fn a_reply_the_client_cannot_decode_is_unknown_never_unsupported() {
    run(async {
        for call in CALLS {
            // Outcome 1 is the success of each call: the node did the work.
            let answer = Answer::Encoded(reply(call, 1));
            expect(call, answer, bare(call, false)).await;
        }
    });
}
