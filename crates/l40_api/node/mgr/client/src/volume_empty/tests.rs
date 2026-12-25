use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use prost::Message;
use tonic::Request;
use tonic::body::Body;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{BoxFuture, BoxStream, Context, Poll, Service, http, tokio_stream};
use tonic::transport::Channel;
use tonic::transport::server::TcpIncoming;

use super::*;
use crate::wrap_grpc_client_channel;

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
const VOLUME: &str = "00000000-0000-4000-8000-000000000001";
const OPERATION: &str = "00000000-0000-4000-8000-00000000000a";
/// Longer than any answer of the fake on this host takes.
const AMPLE: Duration = Duration::from_secs(30);

fn request() -> EmptySandboxVolumeRequest {
    EmptySandboxVolumeRequest {
        sandbox_id: SANDBOX.into(),
        volume_id: VOLUME.into(),
        operation_id: OPERATION.into(),
        counter: 4,
        execution_fence: Some(Default::default()),
    }
}

fn reply(outcome: i32, nothing_changed: bool) -> EmptySandboxVolumeResponse {
    EmptySandboxVolumeResponse {
        outcome,
        nothing_changed,
    }
}

fn unknown() -> EmptySandboxVolumeResponse {
    reply(Outcome::EmptyOutcomeUnknown.into(), false)
}

#[derive(Clone)]
enum Answer {
    Status(Code),
    Reply(EmptySandboxVolumeResponse),
    /// Sends nothing.
    Silent,
    /// Starts the reply and never sends its message.
    Stalls,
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
                answer => grpc.unary(Once(answer), request).await,
            })
        })
    }
}

struct Once(Answer);

impl tonic::server::UnaryService<EmptySandboxVolumeRequest> for Once {
    type Response = EmptySandboxVolumeResponse;
    type Future = BoxFuture<tonic::Response<EmptySandboxVolumeResponse>, Status>;

    fn call(&mut self, _request: Request<EmptySandboxVolumeRequest>) -> Self::Future {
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

impl tonic::server::ServerStreamingService<EmptySandboxVolumeRequest> for Stall {
    type Response = EmptySandboxVolumeResponse;
    type ResponseStream = BoxStream<EmptySandboxVolumeResponse>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, Status>;

    fn call(&mut self, _request: Request<EmptySandboxVolumeRequest>) -> Self::Future {
        Box::pin(async {
            let never: Self::ResponseStream = Box::pin(tokio_stream::pending());
            Ok(tonic::Response::new(never))
        })
    }
}

struct ReplyCodec;

impl Codec for ReplyCodec {
    type Encode = EmptySandboxVolumeResponse;
    type Decode = EmptySandboxVolumeRequest;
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
    type Item = EmptySandboxVolumeResponse;
    type Error = Status;

    fn encode(
        &mut self,
        item: EmptySandboxVolumeResponse,
        dst: &mut EncodeBuf<'_>,
    ) -> Result<(), Status> {
        item.encode(dst)
            .map_err(|error| Status::internal(error.to_string()))
    }
}

impl Decoder for ReplyCodec {
    type Item = EmptySandboxVolumeRequest;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        EmptySandboxVolumeRequest::decode(src)
            .map(Some)
            .map_err(|error| Status::internal(error.to_string()))
    }
}

fn client_of(answer: Answer) -> (NodeManagerGrpcClient, Received) {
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
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let client = NodeManagerGrpcClient::new(wrap_grpc_client_channel(channel));
    (client, received)
}

fn run(test: impl Future<Output = ()>) {
    pplx_space_tokio_runtime::build_multi_thread_runtime()
        .unwrap()
        .block_on(test);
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

async fn expect(answer: Answer, expected: EmptySandboxVolumeResponse) {
    let (mut client, received) = client_of(answer);
    let answered = empty_sandbox_volume_once(&mut client, request(), AMPLE).await;
    assert_eq!(answered, Ok(expected));
    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].0, "EmptySandboxVolume");
}

#[test]
fn an_old_node_is_unsupported_for_an_empty() {
    run(async {
        let unsupported = reply(Outcome::EmptyUnsupported.into(), false);
        expect(Answer::Status(Code::Unimplemented), unsupported).await;
    });
}

#[test]
fn a_lost_reply_to_an_empty_is_outcome_unknown() {
    run(async {
        for code in [Code::Unavailable, Code::Internal, Code::DeadlineExceeded] {
            expect(Answer::Status(code), unknown()).await;
        }
        // 0 is a reply with no outcome; 99 is one from a newer node. A flag
        // that comes with them is not kept.
        for outcome in [0, 99] {
            expect(Answer::Reply(reply(outcome, true)), unknown()).await;
        }
    });
}

#[test]
fn only_a_failed_empty_keeps_nothing_changed() {
    run(async {
        let failed = reply(Outcome::EmptyFailed.into(), true);
        expect(Answer::Reply(failed), failed).await;
        for outcome in [1, 3, 4, 5, 6, 7] {
            expect(Answer::Reply(reply(outcome, true)), reply(outcome, false)).await;
        }
    });
}

#[test]
fn a_known_answer_to_an_empty_passes_unchanged() {
    run(async {
        for outcome in 1..=7 {
            let known = reply(outcome, false);
            expect(Answer::Reply(known), known).await;
        }
    });
}

#[test]
fn a_bad_empty_request_and_no_time_left_send_nothing() {
    run(async {
        let (mut client, received) = client_of(Answer::Status(Code::Unimplemented));
        let bad = EmptySandboxVolumeRequest {
            counter: 0,
            ..request()
        };
        assert_eq!(
            empty_sandbox_volume_once(&mut client, bad, AMPLE).await,
            Err(VolumeEmptyCallError::Request(
                VolumeEmptyRequestError::Counter
            ))
        );
        assert_eq!(
            empty_sandbox_volume_once(&mut client, request(), Duration::ZERO).await,
            Err(VolumeEmptyCallError::NoTimeLeft)
        );
        assert_eq!(received.lock().unwrap().len(), 0);
        // The same client does send a good request.
        empty_sandbox_volume_once(&mut client, request(), AMPLE)
            .await
            .unwrap();
        assert_eq!(received.lock().unwrap().len(), 1);
    });
}

#[test]
fn an_empty_with_no_answer_ends_at_its_time_limit_and_is_sent_once() {
    run(async {
        let limit = Duration::from_millis(500);
        for answer in [Answer::Silent, Answer::Stalls] {
            let (mut client, received) = client_of(answer);
            let started = Instant::now();
            let answered = tokio::time::timeout(
                AMPLE,
                empty_sandbox_volume_once(&mut client, request(), limit),
            )
            .await;
            let elapsed = started.elapsed();
            assert_eq!(answered, Ok(Ok(unknown())));
            assert!(elapsed >= limit, "{elapsed:?}");
            assert!(elapsed < limit + Duration::from_secs(1), "{elapsed:?}");
            let received = received.lock().unwrap();
            assert_eq!(received.len(), 1);
            assert_eq!(received[0].1.as_deref().map(header_time), Some(limit));
        }
    });
}

#[test]
fn an_empty_with_more_than_one_hour_left_is_told_one_hour() {
    run(async {
        let (mut client, received) = client_of(Answer::Status(Code::Unimplemented));
        empty_sandbox_volume_once(&mut client, request(), Duration::MAX)
            .await
            .unwrap();
        let received = received.lock().unwrap();
        let told = received[0].1.as_deref().map(header_time);
        assert_eq!(told, Some(Duration::from_secs(3600)));
    });
}
