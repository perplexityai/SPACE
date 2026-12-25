//! `get_range_into` against an in-process S3 stand-in, over real HTTP.
//!
//! The object is never zeros: its bytes come from a generator with a long
//! period, so a read at a wrong offset, a short read, or an unfilled part of
//! the buffer shows as a difference.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::StreamExt;

use crate::metrics::S3AttemptFailureKind;
use crate::test_support::{Recorder, credentials, every_class, serve, store, target};
use crate::timeouts::S3Timeouts;
use crate::{ObjectStoreError, S3ObjectStore};

const ETAG: &str = "\"synthetic-etag\"";

/// The entity tag of a version that the stand-in does not hold.
const ANOTHER_ETAG: &str = "\"another-synthetic-etag\"";

/// The grace of stalled-stream protection in a fixture that gives none. It is
/// long, so that a loaded test machine that delays a body does not have it cut
/// as stalled.
const LONG_GRACE: Duration = Duration::from_secs(60);

/// The grace for a test that wants a stalled body cut.
const SHORT_GRACE: Duration = Duration::from_millis(100);

/// The grace for a test that wants one body cut and a later one read whole:
/// long enough that a later body that is a second or two late is not cut too.
const ONE_CUT_GRACE: Duration = Duration::from_secs(4);
const KEY: &str = "snapshots/synthetic/memory.bin";

/// Not a multiple of any chunk or page size.
const OBJECT_LEN: usize = 1024 * 1024 + 13;

/// The filler a destination starts with, so an unfilled byte is visible.
const UNREAD: u8 = 0xA5;

/// `len` bytes of a xorshift sequence.
fn object_bytes(len: usize) -> Bytes {
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[3]
        })
        .collect()
}

/// What the stand-in does with one request. Requests with no reply left are
/// served correctly.
#[derive(Clone, Copy, Debug)]
enum Reply {
    /// 206 with exactly the requested bytes.
    Serve,
    /// Half the body, then the connection is cut short of `Content-Length`.
    Truncate,
    /// Half the body, then nothing more.
    Stall,
    /// An S3 error response with this status and error code.
    Refuse(StatusCode, &'static str),
    /// 200 with the whole object, as an endpoint that ignores `Range`.
    WholeObject,
    /// 200 with exactly the requested bytes and every header of a 206.
    OkStatus,
    /// 206 with as many bytes as requested, from one byte further on, and a
    /// `Content-Range` that says so.
    Shifted,
    /// 206 with exactly the requested bytes and no `Content-Range`.
    NoContentRange,
    /// 206 with exactly the requested bytes and the tag of another version,
    /// as an endpoint that ignores `If-Match`.
    OtherEtag,
    /// 206 with exactly the requested bytes and no entity tag.
    NoEtag,
    /// 206 with no `Content-Length` and every requested byte, then the
    /// connection is cut before the body ends.
    CutAfterLastByte,
    /// 206 with no `Content-Length` and one byte more than requested.
    OneByteMore,
    /// 206 with no `Content-Length` and one byte fewer than requested,
    /// ended cleanly.
    OneByteFewer,
    /// Waits this long before the response headers, then serves.
    SlowHeaders(Duration),
    /// The right bytes in this many pieces, with this pause before each.
    SlowBody(usize, Duration),
}

/// The two request headers a ranged read must carry. The stand-in compares
/// `If-Match` as a store does: a tag that is not the tag of its object gets
/// status 412, and `*` matches.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Seen {
    range: Option<String>,
    if_match: Option<String>,
}

struct StandIn {
    object: Bytes,
    replies: Mutex<VecDeque<Reply>>,
    seen: Mutex<Vec<Seen>>,
    /// When set, every request waits here until this many are in flight.
    together: Option<tokio::sync::Barrier>,
    /// Told when the body of a `Reply::Stall` has given its first half to
    /// the server and has nothing more to give.
    stalled: Arc<tokio::sync::Notify>,
}

impl StandIn {
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    async fn answer(&self, headers: HeaderMap) -> Response {
        let text = |name: header::HeaderName| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };
        let range = text(header::RANGE);
        self.seen.lock().unwrap().push(Seen {
            range: range.clone(),
            if_match: text(header::IF_MATCH),
        });
        let refuse = |status: StatusCode, code: &str| {
            (
                status,
                format!("<Error><Code>{code}</Code><Message>synthetic</Message></Error>"),
            )
                .into_response()
        };
        if let Some(pinned) = text(header::IF_MATCH)
            && pinned != "*"
            && pinned != ETAG
        {
            return refuse(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
        }
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Reply::Serve);
        if let Some(together) = &self.together {
            together.wait().await;
        }

        let (start, end) = range
            .as_deref()
            .and_then(|range| range.strip_prefix("bytes="))
            .and_then(|span| span.split_once('-'))
            .map(|(start, end)| {
                (
                    start.parse::<usize>().unwrap(),
                    end.parse::<usize>().unwrap(),
                )
            })
            .expect("every request of a ranged read carries a range");
        if start >= self.object.len() {
            return refuse(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange");
        }
        // S3 serves the bytes that exist when a range reaches past the end.
        let end = end.min(self.object.len() - 1);
        let chunk = self.object.slice(start..=end);
        let etag = (header::ETAG, ETAG.to_string());
        let content_range = (
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{}", self.object.len()),
        );
        let sized = [
            etag.clone(),
            content_range.clone(),
            (header::CONTENT_LENGTH, chunk.len().to_string()),
        ];
        let unsized_head = [etag.clone(), content_range.clone()];
        let half = chunk.slice(..chunk.len() / 2);
        let first = futures_util::stream::iter([Ok::<_, std::io::Error>(half)]);
        let partial = StatusCode::PARTIAL_CONTENT;
        match reply {
            Reply::Serve => (partial, sized, chunk).into_response(),
            Reply::Refuse(status, code) => refuse(status, code),
            Reply::WholeObject => (StatusCode::OK, [etag], self.object.clone()).into_response(),
            Reply::OkStatus => (StatusCode::OK, sized, chunk).into_response(),
            Reply::Shifted => {
                let shifted = self.object.slice(start + 1..=end + 1);
                let head = [
                    etag,
                    (
                        header::CONTENT_RANGE,
                        format!("bytes {}-{}/{}", start + 1, end + 1, self.object.len()),
                    ),
                    (header::CONTENT_LENGTH, shifted.len().to_string()),
                ];
                (partial, head, shifted).into_response()
            }
            Reply::NoContentRange => {
                let head = [etag, (header::CONTENT_LENGTH, chunk.len().to_string())];
                (partial, head, chunk).into_response()
            }
            Reply::OtherEtag => {
                let head = [
                    (header::ETAG, ANOTHER_ETAG.to_string()),
                    content_range,
                    (header::CONTENT_LENGTH, chunk.len().to_string()),
                ];
                (partial, head, chunk).into_response()
            }
            Reply::NoEtag => {
                let head = [
                    content_range,
                    (header::CONTENT_LENGTH, chunk.len().to_string()),
                ];
                (partial, head, chunk).into_response()
            }
            // The pause lets the server flush every byte of the range, so
            // the cut lands after the last one.
            Reply::CutAfterLastByte => {
                let whole = futures_util::stream::iter([Ok::<_, std::io::Error>(chunk)]);
                let cut = futures_util::stream::once(async {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Err(std::io::Error::other("synthetic cut"))
                });
                (
                    partial,
                    unsized_head,
                    axum::body::Body::from_stream(whole.chain(cut)),
                )
                    .into_response()
            }
            // The pause lets the server flush the headers and the first
            // half, so the cut lands mid-body rather than before the
            // response.
            Reply::Truncate => {
                let cut = futures_util::stream::once(async {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Err(std::io::Error::other("synthetic cut"))
                });
                (
                    partial,
                    sized,
                    axum::body::Body::from_stream(first.chain(cut)),
                )
                    .into_response()
            }
            Reply::Stall => {
                let stalled = self.stalled.clone();
                let never = futures_util::stream::poll_fn(move |_| {
                    stalled.notify_one();
                    std::task::Poll::<Option<Result<Bytes, std::io::Error>>>::Pending
                });
                (
                    partial,
                    sized,
                    axum::body::Body::from_stream(first.chain(never)),
                )
                    .into_response()
            }
            Reply::OneByteMore => {
                let extra = Bytes::from_static(&[UNREAD]);
                let pieces =
                    futures_util::stream::iter([chunk, extra].map(Ok::<_, std::io::Error>));
                (partial, unsized_head, axum::body::Body::from_stream(pieces)).into_response()
            }
            Reply::OneByteFewer => {
                let short = chunk.slice(..chunk.len() - 1);
                let pieces = futures_util::stream::iter([Ok::<_, std::io::Error>(short)]);
                (partial, unsized_head, axum::body::Body::from_stream(pieces)).into_response()
            }
            Reply::SlowHeaders(wait) => {
                tokio::time::sleep(wait).await;
                (partial, sized, chunk).into_response()
            }
            Reply::SlowBody(count, pause) => {
                let piece_len = chunk.len().div_ceil(count);
                let pieces: Vec<Bytes> = (0..chunk.len())
                    .step_by(piece_len)
                    .map(|at| chunk.slice(at..(at + piece_len).min(chunk.len())))
                    .collect();
                let slow = futures_util::stream::iter(pieces).then(move |piece| async move {
                    tokio::time::sleep(pause).await;
                    Ok::<_, std::io::Error>(piece)
                });
                (partial, sized, axum::body::Body::from_stream(slow)).into_response()
            }
        }
    }
}

/// A store and the stand-in it reads from.
struct Fixture {
    store: S3ObjectStore,
    endpoint: String,
    stand_in: Arc<StandIn>,
    recorder: Arc<Recorder>,
}

impl Fixture {
    async fn read(&self, offset: u64, dst: &mut [u8]) -> Result<(), ObjectStoreError> {
        self.read_pinned(ETAG, offset, dst).await
    }

    /// Reads with `etag` as the entity tag of the version to read.
    async fn read_pinned(
        &self,
        etag: &str,
        offset: u64,
        dst: &mut [u8],
    ) -> Result<(), ObjectStoreError> {
        self.store
            .get_range_into(&credentials(), target(&self.endpoint), etag, offset, dst)
            .await
    }

    /// Reads `len` bytes at `offset` into a buffer that starts as filler.
    async fn read_new(&self, offset: usize, len: usize) -> (Result<(), ObjectStoreError>, Vec<u8>) {
        let mut dst = vec![UNREAD; len];
        let result = self.read(offset as u64, &mut dst).await;
        (result, dst)
    }

    fn object(&self) -> &Bytes {
        &self.stand_in.object
    }

    /// What a failed assert prints: the count of the requests at the stand-in
    /// and every failed try that the recorder was told of, with its kind.
    fn saw(&self) -> String {
        format!(
            "{} requests at the stand-in; failed tries reported: {:?}",
            self.stand_in.seen().len(),
            self.recorder.failures()
        )
    }

    /// Fails with the reported tries when a try was reported as failed.
    #[track_caller]
    fn assert_no_failed_try(&self) {
        let failures = self.recorder.failures();
        assert!(failures.is_empty(), "{failures:?}");
    }

    /// The `(attempt, will_retry)` of every reported failed body read.
    fn failed_tries(&self) -> Vec<(u32, bool)> {
        self.recorder
            .failures()
            .iter()
            .map(|failure| (failure.attempt, failure.will_retry))
            .collect()
    }
}

fn seen(offset: usize, len: usize) -> Seen {
    Seen {
        range: Some(format!("bytes={offset}-{}", offset + len - 1)),
        if_match: Some(ETAG.to_string()),
    }
}

async fn fixture_with(
    replies: impl IntoIterator<Item = Reply>,
    timeouts: S3Timeouts,
    together: Option<usize>,
) -> Fixture {
    fixture_with_grace(replies, timeouts, together, LONG_GRACE).await
}

/// [`fixture_with`] with the grace of stalled-stream protection given.
async fn fixture_with_grace(
    replies: impl IntoIterator<Item = Reply>,
    timeouts: S3Timeouts,
    together: Option<usize>,
    stall_grace: Duration,
) -> Fixture {
    let stand_in = Arc::new(StandIn {
        object: object_bytes(OBJECT_LEN),
        replies: Mutex::new(replies.into_iter().collect()),
        seen: Mutex::new(Vec::new()),
        together: together.map(tokio::sync::Barrier::new),
        stalled: Arc::new(tokio::sync::Notify::new()),
    });
    let router = axum::Router::new().fallback({
        let stand_in = stand_in.clone();
        move |headers: HeaderMap| {
            let stand_in = stand_in.clone();
            async move { stand_in.answer(headers).await }
        }
    });
    let endpoint = serve(router).await;
    let recorder = Arc::new(Recorder::default());
    // The SDK cuts a body that gave no byte for its fixed one-second window
    // and for the grace period after it.
    let store = store(timeouts, stall_grace, &recorder);
    Fixture {
        store,
        endpoint,
        stand_in,
        recorder,
    }
}

async fn fixture(replies: impl IntoIterator<Item = Reply>) -> Fixture {
    fixture_with(replies, S3Timeouts::resolve(|_| None), None).await
}

#[test]
fn the_test_object_is_not_zeros_and_does_not_repeat_early() {
    let object = object_bytes(OBJECT_LEN);
    assert_eq!(object.len(), OBJECT_LEN);
    let zeros = object.iter().filter(|byte| **byte == 0).count();
    assert!(
        zeros < OBJECT_LEN / 100,
        "{zeros} zero bytes of {OBJECT_LEN}"
    );
    assert_ne!(object[..4096], object[4096..8192]);
    assert_ne!(object[..65536], object[65536..131_072]);
}

#[rstest::rstest]
#[case::first_byte(0, 1)]
#[case::first_page(0, 4096)]
#[case::last_byte(OBJECT_LEN - 1, 1)]
#[case::unaligned_middle(12_345, 70_001)]
#[case::tail(OBJECT_LEN - 4097, 4097)]
#[case::whole_object(0, OBJECT_LEN)]
#[tokio::test]
async fn a_range_lands_in_the_buffer_and_is_pinned(#[case] offset: usize, #[case] len: usize) {
    let fixture = fixture([]).await;

    let (result, dst) = fixture.read_new(offset, len).await;

    assert!(result.is_ok(), "{result:?}");
    assert!(
        dst[..] == fixture.object()[offset..offset + len],
        "bytes differ from the object at {offset}+{len}"
    );
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(offset, len)],
        "{}",
        fixture.saw()
    );
    fixture.assert_no_failed_try();
    assert!(fixture.recorder.recoveries().is_empty());
}

#[test]
fn the_interceptor_that_keeps_the_answer_status_has_its_own_name() {
    use aws_smithy_runtime_api::client::interceptors::Intercept;

    assert_eq!(
        super::AnswerStatus(Arc::default()).name(),
        "pplx-space-object-store-ranged-read-status"
    );
}

#[tokio::test]
async fn an_empty_buffer_sends_no_request() {
    let fixture = fixture([]).await;

    let result = fixture.read(77, &mut []).await;

    assert!(result.is_ok(), "{result:?}");
    assert!(fixture.stand_in.seen().is_empty());
}

#[tokio::test]
async fn a_range_that_ends_past_the_largest_offset_sends_no_request() {
    let fixture = fixture([]).await;
    let mut dst = [UNREAD; 2];

    let result = fixture.read(u64::MAX, &mut dst).await;

    assert!(
        matches!(result, Err(ObjectStoreError::Get(_))),
        "{result:?}"
    );
    assert!(fixture.stand_in.seen().is_empty());
    assert_eq!(dst, [UNREAD; 2]);
}

#[tokio::test]
async fn the_largest_offset_itself_is_a_request() {
    let fixture = fixture([]).await;
    let mut dst = [UNREAD; 1];

    let result = fixture.read(u64::MAX, &mut dst).await;

    assert!(
        matches!(result, Err(ObjectStoreError::Get(_))),
        "{result:?}"
    );
    assert_eq!(
        fixture.stand_in.seen()[0].range.as_deref(),
        Some("bytes=18446744073709551615-18446744073709551615"),
    );
}

#[rstest::rstest]
#[case::truncated(Reply::Truncate, S3AttemptFailureKind::Io, LONG_GRACE)]
#[case::stalled(Reply::Stall, S3AttemptFailureKind::StalledStream, ONE_CUT_GRACE)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_fails_once_is_read_again_from_the_start(
    #[case] fault: Reply,
    #[case] kind: S3AttemptFailureKind,
    #[case] stall_grace: Duration,
) {
    // The stalled case needs its first body cut and its second body read
    // whole, under one grace.
    let timeouts = S3Timeouts::resolve(|_| None);
    let fixture = fixture_with_grace([fault], timeouts, None, stall_grace).await;
    let (offset, len) = (300_001, 256 * 1024);

    let (result, dst) = fixture.read_new(offset, len).await;

    assert!(result.is_ok(), "{fault:?}: {result:?}; {}", fixture.saw());
    assert!(
        dst[..] == fixture.object()[offset..offset + len],
        "{fault:?}: bytes differ from the object"
    );
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(offset, len), seen(offset, len)],
        "{fault:?}: the second try asks for the same pinned range; {}",
        fixture.saw()
    );
    let failures = fixture.recorder.failed_targets();
    assert_eq!(failures.len(), 1, "{fault:?}: {failures:?}");
    let (failed_target, failure) = &failures[0];
    assert_eq!(
        (failure.attempt, failure.kind, failure.will_retry),
        (1, kind, true),
        "{fault:?}",
    );
    assert_eq!(failed_target.bucket.as_deref(), Some("synthetic-bucket"));
    assert_eq!(failed_target.key.as_deref(), Some(KEY));
    assert_eq!(failed_target.range, seen(offset, len).range);
    assert_eq!(failed_target.chunk_index, None);
    let recoveries = fixture.recorder.recoveries();
    assert_eq!(recoveries.len(), 1, "{fault:?}");
    assert_eq!(recoveries[0].1.attempts, 2, "{fault:?}");
    assert_eq!(recoveries[0].0.bucket.as_deref(), Some("synthetic-bucket"));
    assert_eq!(recoveries[0].0.range, seen(offset, len).range);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_fails_twice_is_read_on_the_third_try() {
    let fixture = fixture([Reply::Truncate, Reply::Truncate]).await;
    let (offset, len) = (9, 100_000);
    let started_at = Instant::now();

    let (result, dst) = fixture.read_new(offset, len).await;

    let elapsed = started_at.elapsed();
    assert!(result.is_ok(), "{result:?}; {}", fixture.saw());
    // The read waits before each new try: at least half of 250 ms, then at
    // least half of one second.
    assert!(elapsed >= Duration::from_millis(600), "{elapsed:?}");
    assert!(dst[..] == fixture.object()[offset..offset + len]);
    assert_eq!(fixture.stand_in.seen().len(), 3, "{}", fixture.saw());
    assert_eq!(
        fixture.failed_tries(),
        [(1, true), (2, true)],
        "{}",
        fixture.saw()
    );
    let recoveries = fixture.recorder.recoveries();
    assert_eq!(recoveries.len(), 1);
    assert_eq!(recoveries[0].1.attempts, 3);
    // The recovery reports the time of the whole call: both failed tries and
    // both pauses.
    let failed: Duration = fixture.recorder.failures().iter().map(|f| f.elapsed).sum();
    let recovery = recoveries[0].1.elapsed;
    assert!(
        recovery >= failed + Duration::from_millis(600),
        "{recovery:?} after failed tries of {failed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_failed_bodies_end_the_read() {
    let fixture = fixture([Reply::Truncate; 4]).await;
    let (offset, len) = (4096, 8192);
    let started_at = Instant::now();

    let (result, _) = fixture.read_new(offset, len).await;

    let elapsed = started_at.elapsed();
    match result {
        Err(ObjectStoreError::RangeBodyRead { range, message }) => {
            assert_eq!(Some(range), seen(offset, len).range);
            assert!(!message.is_empty(), "the error gives no reason");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(fixture.stand_in.seen().len(), 3, "{}", fixture.saw());
    assert_eq!(
        fixture.failed_tries(),
        [(1, true), (2, true), (3, false)],
        "{}",
        fixture.saw()
    );
    assert!(fixture.recorder.recoveries().is_empty());
    // Each failed try reports its own time, so their sum leaves room for the
    // two pauses.
    let failed: Duration = fixture.recorder.failures().iter().map(|f| f.elapsed).sum();
    assert!(
        failed + Duration::from_millis(600) <= elapsed,
        "failed tries of {failed:?} in a call of {elapsed:?}"
    );
}

/// The longest a call takes against a store whose bodies stop: three tries,
/// each cut by stalled-stream protection, and the two pauses between them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_stalled_bodies_end_the_read_in_bounded_time() {
    let timeouts = S3Timeouts::resolve(|_| None);
    let fixture = fixture_with_grace([Reply::Stall; 3], timeouts, None, SHORT_GRACE).await;
    let started_at = Instant::now();

    let (result, _) = fixture.read_new(0, 64 * 1024).await;

    let elapsed = started_at.elapsed();
    assert!(
        matches!(result, Err(ObjectStoreError::RangeBodyRead { .. })),
        "{result:?}"
    );
    assert_eq!(fixture.stand_in.seen().len(), 3, "{}", fixture.saw());
    assert_eq!(
        fixture.failed_tries(),
        [(1, true), (2, true), (3, false)],
        "{}",
        fixture.saw()
    );
    assert!(
        fixture
            .recorder
            .failures()
            .iter()
            .all(|failure| failure.kind == S3AttemptFailureKind::StalledStream)
    );
    // Each try: the SDK's one-second window, then the 100 ms grace of this
    // fixture. The pauses add at most 1.25 s.
    assert!(elapsed >= Duration::from_secs(3), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(12), "{elapsed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_object_has_its_own_error_and_no_second_try() {
    let fixture = fixture([Reply::Refuse(
        StatusCode::PRECONDITION_FAILED,
        "PreconditionFailed",
    )])
    .await;

    let (result, dst) = fixture.read_new(1000, 1000).await;

    match result {
        Err(ObjectStoreError::ObjectChanged { key, etag }) => {
            assert_eq!((key.as_str(), etag.as_str()), (KEY, ETAG));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(1000, 1000)],
        "{}",
        fixture.saw()
    );
    assert!(dst.iter().all(|byte| *byte == UNREAD));
    fixture.assert_no_failed_try();
}

#[rstest::rstest]
#[case::no_such_key(StatusCode::NOT_FOUND, "NoSuchKey")]
#[case::no_such_bucket(StatusCode::NOT_FOUND, "NoSuchBucket")]
#[case::access_denied(StatusCode::FORBIDDEN, "AccessDenied")]
#[case::bad_request(StatusCode::BAD_REQUEST, "InvalidArgument")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_request_keeps_the_error_of_the_other_reads(
    #[case] status: StatusCode,
    #[case] code: &'static str,
) {
    let fixture = fixture([Reply::Refuse(status, code)]).await;

    let (result, _) = fixture.read_new(0, 512).await;

    match (code, result) {
        ("NoSuchKey" | "NoSuchBucket", Err(ObjectStoreError::NotFound { key })) => {
            assert_eq!(key, KEY);
        }
        ("AccessDenied", Err(ObjectStoreError::PermissionDenied { .. }))
        | ("InvalidArgument", Err(ObjectStoreError::Get(_))) => {}
        (_, other) => panic!("{code}: {other:?}"),
    }
    assert_eq!(
        fixture.stand_in.seen().len(),
        1,
        "{code}: not tried again; {}",
        fixture.saw()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_error_is_retried_by_the_sdk_not_by_the_body_retry() {
    let fixture = fixture([Reply::Refuse(
        StatusCode::INTERNAL_SERVER_ERROR,
        "InternalError",
    )])
    .await;

    let (result, dst) = fixture.read_new(5, 5000).await;

    assert!(result.is_ok(), "{result:?}");
    assert!(dst[..] == fixture.object()[5..5005]);
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(5, 5000), seen(5, 5000)],
        "{}",
        fixture.saw()
    );
    let failures = fixture.recorder.failures();
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0].http_status, Some(500));
}

#[tokio::test]
async fn a_range_that_starts_past_the_end_is_refused() {
    let fixture = fixture([]).await;

    let (result, _) = fixture.read_new(OBJECT_LEN, 16).await;

    assert!(
        matches!(result, Err(ObjectStoreError::Get(_))),
        "{result:?}"
    );
    assert_eq!(fixture.stand_in.seen().len(), 1, "{}", fixture.saw());
}

#[rstest::rstest]
#[case::reaches_past_the_end(Reply::Serve, OBJECT_LEN - 10, 20, 10)]
#[case::one_byte_more(Reply::OneByteMore, 4096, 4096, 4097)]
#[case::one_byte_fewer(Reply::OneByteFewer, 4096, 4096, 4095)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_of_the_wrong_length_is_an_error_and_is_not_read_again(
    #[case] reply: Reply,
    #[case] offset: usize,
    #[case] len: usize,
    #[case] wrong: usize,
) {
    let fixture = fixture([reply]).await;

    let (result, _) = fixture.read_new(offset, len).await;

    match result {
        Err(ObjectStoreError::RangeLengthMismatch {
            range,
            got,
            expected,
        }) => {
            assert_eq!(Some(range), seen(offset, len).range, "{reply:?}");
            assert_eq!((got, expected), (wrong, len as u64), "{reply:?}");
        }
        other => panic!("{reply:?}: {other:?}"),
    }
    assert_eq!(
        fixture.stand_in.seen().len(),
        1,
        "{reply:?}; {}",
        fixture.saw()
    );
    let failures = fixture.recorder.failures();
    assert!(failures.is_empty(), "{reply:?}: {failures:?}");
}

/// `Ok` rests on what the answer says of itself, not on the endpoint having
/// honoured `Range`: each of these answers has a success status, and three
/// of the four have a body of the asked length.
#[rstest::rstest]
#[case::status_200_with_the_whole_object(Reply::WholeObject)]
#[case::status_200_with_the_asked_bytes(Reply::OkStatus)]
#[case::another_range_of_the_asked_length(Reply::Shifted)]
#[case::no_content_range(Reply::NoContentRange)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_that_is_not_the_asked_range_is_refused_and_not_read_again(#[case] reply: Reply) {
    let fixture = fixture([reply]).await;

    let (result, dst) = fixture.read_new(4096, 4096).await;

    assert!(
        matches!(result, Err(ObjectStoreError::Get(_))),
        "{reply:?}: {result:?}"
    );
    assert!(
        dst.iter().all(|byte| *byte == UNREAD),
        "{reply:?}: a byte of the answer reached the buffer"
    );
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(4096, 4096)],
        "{reply:?}; {}",
        fixture.saw()
    );
    let failures = fixture.recorder.failures();
    assert!(failures.is_empty(), "{reply:?}: {failures:?}");
}

/// An endpoint that ignores `If-Match` answers with the bytes of the version
/// it holds. The tag of the answer shows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_with_the_tag_of_another_version_is_a_changed_object() {
    let fixture = fixture([Reply::OtherEtag]).await;

    let (result, dst) = fixture.read_new(1000, 1000).await;

    match result {
        Err(ObjectStoreError::ObjectChanged { key, etag }) => {
            assert_eq!((key.as_str(), etag.as_str()), (KEY, ETAG));
        }
        other => panic!("{other:?}"),
    }
    assert!(dst.iter().all(|byte| *byte == UNREAD));
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(1000, 1000)],
        "{}",
        fixture.saw()
    );
    fixture.assert_no_failed_try();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_with_no_entity_tag_is_refused_and_not_read_again() {
    let fixture = fixture([Reply::NoEtag]).await;

    let (result, dst) = fixture.read_new(1000, 1000).await;

    assert!(
        matches!(result, Err(ObjectStoreError::MissingField("e_tag"))),
        "{result:?}"
    );
    assert!(dst.iter().all(|byte| *byte == UNREAD));
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(1000, 1000)],
        "{}",
        fixture.saw()
    );
    fixture.assert_no_failed_try();
}

/// `If-Match: *` matches every version of the object, and the stand-in
/// serves it as a store does, so a read that sent it would end with `Ok`.
#[rstest::rstest]
#[case::empty("")]
#[case::every_version("*")]
#[case::every_version_in_spaces(" * ")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tag_that_names_no_version_sends_no_request(#[case] etag: &str) {
    let fixture = fixture([]).await;
    let mut dst = [UNREAD; 64];

    let result = fixture.read_pinned(etag, 0, &mut dst).await;

    assert!(
        matches!(result, Err(ObjectStoreError::Get(_))),
        "{etag:?}: {result:?}"
    );
    assert!(fixture.stand_in.seen().is_empty(), "{etag:?}");
    assert_eq!(dst, [UNREAD; 64], "{etag:?}");
}

#[rstest::rstest]
#[case::empty("")]
#[case::every_version("*")]
#[case::every_version_in_spaces(" * ")]
#[tokio::test]
async fn a_tag_that_names_no_version_is_refused_for_an_empty_buffer(#[case] etag: &str) {
    let fixture = fixture([]).await;

    let result = fixture.read_pinned(etag, 0, &mut []).await;

    assert!(
        matches!(result, Err(ObjectStoreError::Get(_))),
        "{etag:?}: {result:?}"
    );
    assert!(fixture.stand_in.seen().is_empty(), "{etag:?}");
}

/// No reply is scripted here: the stand-in itself compares the tag of the
/// request with the tag of its object.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_tag_of_another_version_is_refused_by_the_store() {
    let fixture = fixture([]).await;
    let mut dst = [UNREAD; 64];

    let result = fixture.read_pinned(ANOTHER_ETAG, 128, &mut dst).await;

    match result {
        Err(ObjectStoreError::ObjectChanged { key, etag }) => {
            assert_eq!((key.as_str(), etag.as_str()), (KEY, ANOTHER_ETAG));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        fixture.stand_in.seen(),
        [Seen {
            range: Some("bytes=128-191".to_string()),
            if_match: Some(ANOTHER_ETAG.to_string()),
        }],
        "{}",
        fixture.saw()
    );
    assert_eq!(dst, [UNREAD; 64]);
}

/// The object is overwritten after the first try lost its body: the second
/// try ends the read, and the first stays reported as a failed try.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_that_changes_between_two_tries_ends_the_read() {
    let fixture = fixture([
        Reply::Truncate,
        Reply::Refuse(StatusCode::PRECONDITION_FAILED, "PreconditionFailed"),
    ])
    .await;
    let (offset, len) = (2048, 16 * 1024);

    let (result, _) = fixture.read_new(offset, len).await;

    assert!(
        matches!(result, Err(ObjectStoreError::ObjectChanged { .. })),
        "{result:?}"
    );
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(offset, len), seen(offset, len)],
        "{}",
        fixture.saw()
    );
    assert_eq!(fixture.failed_tries(), [(1, true)], "{}", fixture.saw());
    assert!(fixture.recorder.recoveries().is_empty());
}

/// A body with no advertised length that fails after its last byte is a
/// failed try like any other: the read cannot know that the body was whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_fails_after_its_last_byte_is_read_again() {
    let fixture = fixture([Reply::CutAfterLastByte]).await;
    let (offset, len) = (77, 50_000);

    let (result, dst) = fixture.read_new(offset, len).await;

    assert!(result.is_ok(), "{result:?}");
    assert!(dst[..] == fixture.object()[offset..offset + len]);
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(offset, len), seen(offset, len)],
        "{}",
        fixture.saw()
    );
    assert_eq!(fixture.failed_tries(), [(1, true)], "{}", fixture.saw());
    let recoveries = fixture.recorder.recoveries();
    assert_eq!(recoveries.len(), 1);
    assert_eq!(recoveries[0].1.attempts, 2);
}

/// Eight ranges of one buffer, polled together on one task: the stand-in
/// answers none of them until all eight requests are in flight.
#[tokio::test]
async fn eight_ranges_of_one_buffer_run_at_the_same_time() {
    const RANGES: usize = 8;
    const PART: usize = 96 * 1024;
    let fixture = fixture_with([], S3Timeouts::resolve(|_| None), Some(RANGES)).await;
    let offset = 7919;
    let mut dst = vec![UNREAD; RANGES * PART];

    let reads = dst.chunks_mut(PART).enumerate().map(|(index, part)| {
        let at = (offset + index * PART) as u64;
        fixture.read(at, part)
    });
    let results = tokio::time::timeout(
        Duration::from_secs(20),
        futures_util::future::join_all(reads),
    )
    .await
    .expect("the eight ranges are in flight together");

    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert!(dst[..] == fixture.object()[offset..offset + RANGES * PART]);
    let mut asked = fixture.stand_in.seen();
    asked.sort_by_key(|seen| seen.range.clone());
    let mut wanted: Vec<Seen> = (0..RANGES)
        .map(|index| seen(offset + index * PART, PART))
        .collect();
    wanted.sort_by_key(|seen| seen.range.clone());
    assert_eq!(asked, wanted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_read_runs_inside_a_spawned_task() {
    let fixture = fixture([]).await;
    let wanted = fixture.object().slice(31..31 + 9000);

    let read = tokio::spawn(async move {
        let mut dst = vec![UNREAD; 9000];
        fixture.read(31, &mut dst).await.map(|()| dst)
    });

    let dst = read.await.expect("the task ends").expect("the read ends");
    assert!(dst[..] == wanted[..]);
}

/// The read is dropped when its request is at the store and the reply has
/// stalled after the first half of the body. No clock decides the moment:
/// the stand-in tells it, and from then on the read is not polled again, so
/// the stall is never seen by the read and nothing can be reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_read_leaves_the_store_usable_and_reports_nothing() {
    // The stall limit is far away. With a short one, a loaded machine can cut
    // the read that follows the drop, which adds a request and a report. The
    // dropped read needs no limit: it is not polled after its reply stalls.
    let fixture = fixture([Reply::Stall]).await;
    let mut dst = vec![UNREAD; 32 * 1024];

    {
        let read = std::pin::pin!(fixture.read(0, &mut dst));
        let stalled = fixture.stand_in.stalled.clone();
        tokio::select! {
            biased;
            () = stalled.notified() => {}
            result = read => panic!("the read ended before its reply stalled: {result:?}"),
        }
    }

    let at_the_drop = fixture.stand_in.seen();
    assert_eq!(
        at_the_drop,
        [seen(0, 32 * 1024)],
        "the requests at the store when the read was dropped"
    );
    let failures = fixture.recorder.failures();
    assert!(
        failures.is_empty(),
        "the dropped read reported {failures:?}"
    );
    let (result, dst) = fixture.read_new(0, 32 * 1024).await;
    let asked = fixture.stand_in.seen().len();
    let failures = fixture.recorder.failures();
    assert!(
        result.is_ok(),
        "the read after the drop: {result:?}; {asked} requests; reported {failures:?}"
    );
    assert!(dst[..] == fixture.object()[..32 * 1024]);
    assert_eq!(asked, 2, "requests in all; reported {failures:?}");
    assert!(failures.is_empty(), "reported {failures:?}");
}

/// The read is dropped in the pause before its second try. No clock decides
/// the moment: the failed try is reported right before the pause starts, and
/// the branch that waits for the report is polled first, so the read is not
/// polled again once the report is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_dropped_in_the_pause_sends_no_second_request() {
    let fixture = fixture([Reply::Truncate]).await;
    let mut dst = vec![UNREAD; 8192];

    {
        let read = std::pin::pin!(fixture.read(0, &mut dst));
        let reported = async {
            while fixture.recorder.failures().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            biased;
            () = reported => {}
            result = read => panic!("the read ended before its first try was reported: {result:?}"),
        }
    }

    assert_eq!(fixture.failed_tries(), [(1, true)], "{}", fixture.saw());
    // The longest first pause is 250 ms. A read that was still alive would
    // have sent its second request by now.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(0, 8192)],
        "the requests at the store after the pause of the dropped read; {}",
        fixture.saw()
    );
    let (result, dst) = fixture.read_new(0, 8192).await;
    assert!(result.is_ok(), "the read after the drop: {result:?}");
    assert!(dst[..] == fixture.object()[..8192]);
    assert_eq!(fixture.stand_in.seen().len(), 2, "{}", fixture.saw());
    assert_eq!(fixture.failed_tries(), [(1, true)], "{}", fixture.saw());
    assert!(fixture.recorder.recoveries().is_empty());
}

/// The read is dropped when its request is at the store and no response
/// header has come. The stand-in tells the moment: it records a request
/// before it starts to wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_dropped_before_the_response_headers_leaves_the_store_usable() {
    let fixture = fixture([Reply::SlowHeaders(Duration::from_secs(30))]).await;
    let mut dst = vec![UNREAD; 4096];

    {
        let read = std::pin::pin!(fixture.read(0, &mut dst));
        let asked = async {
            while fixture.stand_in.seen().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            biased;
            () = asked => {}
            result = read => panic!("the read ended before its request was answered: {result:?}"),
        }
    }

    assert!(dst.iter().all(|byte| *byte == UNREAD));
    let (result, dst) = fixture.read_new(0, 4096).await;
    let failures = fixture.recorder.failures();
    assert!(
        result.is_ok(),
        "the read after the drop: {result:?}; reported {failures:?}"
    );
    assert!(dst[..] == fixture.object()[..4096]);
    assert_eq!(
        fixture.stand_in.seen(),
        [seen(0, 4096), seen(0, 4096)],
        "{}",
        fixture.saw()
    );
    assert!(failures.is_empty(), "reported {failures:?}");
}

/// The request timeouts end at the response headers: a body that keeps
/// arriving is read to its end though it takes longer than both of them.
/// The timeouts are seconds long so that the headers of a loaded test
/// machine arrive inside one try; the body takes longer than the whole
/// operation may. Its pieces come 0.7 s apart, and the grace of
/// stalled-stream protection is a minute, so a loaded test machine that
/// delays a piece by seconds does not have the body cut as stalled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_body_outlives_the_request_timeouts() {
    let attempt = Duration::from_secs(5);
    let operation = Duration::from_secs(6);
    let fixture = fixture_with(
        [Reply::SlowBody(10, Duration::from_millis(700))],
        every_class(attempt, operation),
        None,
    )
    .await;
    let started_at = Instant::now();

    let (result, dst) = fixture.read_new(1, 100_000).await;

    let elapsed = started_at.elapsed();
    let asked = fixture.stand_in.seen().len();
    let failures = fixture.recorder.failures();
    let saw = format!("{result:?} after {elapsed:?}; {asked} requests; reported {failures:?}");
    assert!(result.is_ok(), "{saw}");
    assert!(dst[..] == fixture.object()[1..100_001], "{saw}");
    assert_eq!(asked, 1, "{saw}");
    assert!(elapsed > operation, "{saw}");
    assert!(failures.is_empty(), "{saw}");
}

/// Response headers that do not come are bounded by the request timeouts,
/// with the SDK's own tries inside them: two tries end at their own timeout
/// and the third is cut by the timeout of the whole operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_headers_end_the_read_at_the_operation_timeout() {
    let attempt = Duration::from_millis(1500);
    let operation = Duration::from_secs(4);
    let fixture = fixture_with(
        [Reply::SlowHeaders(Duration::from_secs(30)); 3],
        every_class(attempt, operation),
        None,
    )
    .await;
    let started_at = Instant::now();

    let (result, _) = fixture.read_new(0, 4096).await;

    let elapsed = started_at.elapsed();
    let asked = fixture.stand_in.seen().len();
    let saw = format!("{result:?} after {elapsed:?}; {asked} requests");
    assert!(matches!(result, Err(ObjectStoreError::Get(_))), "{saw}");
    assert!(elapsed >= Duration::from_millis(3500), "{saw}");
    assert!(elapsed < Duration::from_secs(20), "{saw}");
    assert!((2..=3).contains(&asked), "{saw}");
}
