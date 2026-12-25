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
            for (volume_ids, code) in [(&nine, 1), (&twice, 1), (&eight, 0), (&eight, 13)] {
                let answer = Answer::Reply(reply_of(call, 1, volume_ids, code));
                expect(call, answer, bare(call, false)).await;
            }
        }

        let call = Call::List;
        let many = |count: usize| vec![volume(1); count];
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

#[test]
fn a_call_with_no_answer_ends_at_the_time_left_and_is_sent_once() {
    run(async {
        let limit = Duration::from_millis(500);
        for call in CALLS {
            for answer in [Answer::Silent, Answer::Stalls] {
                let (mut client, received, _) = client_of(answer);
                let started = Instant::now();
                let answered =
                    tokio::time::timeout(AMPLE, send(&mut client, call, true, limit)).await;
                assert_eq!(answered, Ok(Ok(bare(call, false))));
                assert!(started.elapsed() >= limit, "{:?}", started.elapsed());
                assert_eq!(told(&received), [Some(limit)]);
            }
        }
    });
}

// Each call's own limit, waited out side by side: the caller has far longer, so
// only the limit can end the call. The test takes as long as the longest.
#[test]
fn a_call_with_no_answer_ends_at_its_own_limit() {
    async fn ends_at_its_limit(call: Call) {
        let (mut client, received, _) = client_of(Answer::Silent);
        let started = Instant::now();
        let answered = tokio::time::timeout(
            call.limit() + Duration::from_secs(10),
            send(&mut client, call, true, AMPLE),
        )
        .await;
        assert_eq!(answered, Ok(Ok(bare(call, false))), "{call:?}");
        assert!(started.elapsed() >= call.limit(), "{call:?}");
        assert_eq!(told(&received), [Some(call.limit())], "{call:?}");
    }

    run(async {
        tokio::join!(
            ends_at_its_limit(Call::Test),
            ends_at_its_limit(Call::Seal),
            ends_at_its_limit(Call::Rows),
            ends_at_its_limit(Call::List),
        );
    });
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
