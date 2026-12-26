//! What an error and a log line say of every other call that the store
//! refused or did not answer: head, put, copy and the uploads in parts.
//!
//! The stand-in, the made-up credentials and the forms they are looked for
//! in are the ones of [`crate::refused_read_tests`].

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_s3::config::retry::RetryConfig;
use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::http::{Method, StatusCode, Uri};
use axum::response::Response;
use bytes::Bytes;
use pplx_space_metrics_emit::test_capture::{CapturedCounter, capture_counters_guard};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use crate::attempts::AttemptObserver;
use crate::refused_read_tests::{
    Answer, KEY_ID, Log, MESSAGE_MARK, Outcome, REQUEST_ID, Refusal, TOKEN, creds, error_document,
    logged, logged_to, refusals, repeated, xml_named,
};
use crate::test_support::{every_class, serve, target};
use crate::timeouts::S3Timeouts;
use crate::{
    DEFAULT_POOL_IDLE_TIMEOUT, MULTIPART_PART_SIZE_MIN, ObjectMeta, ObjectStore, ObjectStoreError,
    ObjectTarget, S3ObjectStore, StreamingUploadError, StreamingUploadOptions, UploadBufferBudget,
    UploadSource, s3_base_config,
};

/// Part size of the streamed uploads: the smallest that S3 takes.
const STREAM_PART: usize = 5 * 1024 * 1024;

const ETAG: &str = "\"made-up-etag\"";

/// In the user info of an endpoint.
const PASSWORD: &str = "made-up-password-Jx3Vq8";

/// In the query of an endpoint.
const SIGNATURE: &str = "made-up-signature-0f3a9c7e";

/// What one request to the stand-in asks for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stage {
    Head,
    Get,
    Put,
    Create,
    Part,
    Complete,
    Abort,
}

fn stage(method: Method, uri: &Uri) -> Stage {
    let asks = |name: &str| uri.query().is_some_and(|query| query.contains(name));
    match method {
        Method::HEAD => Stage::Head,
        Method::GET => Stage::Get,
        Method::DELETE => Stage::Abort,
        Method::POST if asks("uploads") => Stage::Create,
        Method::POST => Stage::Complete,
        Method::PUT if asks("partNumber=") => Stage::Part,
        _ => Stage::Put,
    }
}

/// An S3 stand-in that takes every request, apart from one stage that it
/// can refuse.
#[derive(Clone)]
struct StandIn {
    refused: Option<(Stage, Answer)>,
    /// The answer to an abort, when the abort is refused too.
    abort_refused: Option<Answer>,
    /// Only the first request of the refused stage gets the refusal.
    once: bool,
    refused_once: Arc<AtomicBool>,
    upload_id: String,
    asked: Arc<Mutex<Vec<String>>>,
}

impl StandIn {
    /// Answers `stage` with `answer`.
    fn refusing(stage: Stage, answer: Answer) -> Self {
        Self {
            refused: Some((stage, answer)),
            abort_refused: None,
            once: false,
            refused_once: Arc::default(),
            upload_id: "made-up-upload".to_string(),
            asked: Arc::default(),
        }
    }

    /// Refuses the first such request only, and takes it when it is tried
    /// again.
    fn once(mut self) -> Self {
        self.once = true;
        self
    }

    /// Refuses an abort too, with `answer`.
    fn refusing_abort(mut self, answer: Answer) -> Self {
        self.abort_refused = Some(answer);
        self
    }

    /// Starts every upload in parts with `upload_id`.
    fn with_upload_id(mut self, upload_id: &str) -> Self {
        self.upload_id = upload_id.to_string();
        self
    }

    /// The method and the URI of each request so far.
    fn asked(&self) -> Vec<String> {
        self.asked.lock().unwrap().clone()
    }

    fn answer(&self, method: Method, uri: &Uri) -> Response {
        self.asked.lock().unwrap().push(format!("{method} {uri}"));
        let stage = stage(method, uri);
        if let Some((refused, answer)) = &self.refused
            && *refused == stage
            && !(self.once && self.refused_once.swap(true, Ordering::SeqCst))
        {
            return answer.response();
        }
        if stage == Stage::Abort
            && let Some(answer) = &self.abort_refused
        {
            return answer.response();
        }
        let taken = |body: &str| {
            let mut answer = Answer::new(StatusCode::OK, body.to_string());
            answer.headers.push(("etag", ETAG.to_string()));
            answer.response()
        };
        match stage {
            Stage::Create => taken(&format!(
                "<InitiateMultipartUploadResult><UploadId>{}</UploadId>\
                 </InitiateMultipartUploadResult>",
                xml_named(&self.upload_id)
            )),
            Stage::Part => taken("<CopyPartResult><ETag>made-up-part</ETag></CopyPartResult>"),
            Stage::Complete => taken(
                "<CompleteMultipartUploadResult><ETag>made-up</ETag>\
                 </CompleteMultipartUploadResult>",
            ),
            Stage::Put => taken("<CopyObjectResult><ETag>made-up</ETag></CopyObjectResult>"),
            Stage::Head | Stage::Get => taken(""),
            Stage::Abort => Answer::new(StatusCode::NO_CONTENT, String::new()).response(),
        }
    }

    /// Serves this stand-in and returns its endpoint.
    async fn serve(&self) -> String {
        let stand_in = self.clone();
        let router = Router::new()
            .fallback(move |method: Method, uri: Uri, _body: Bytes| {
                let stand_in = stand_in.clone();
                async move { stand_in.answer(method, &uri) }
            })
            .layer(DefaultBodyLimit::disable());
        serve(router).await
    }
}

/// A store wired like production, attempt log lines included, apart from
/// its time limits, a short retry backoff and the smallest part size.
pub(crate) fn store_that_logs(timeouts: S3Timeouts) -> S3ObjectStore {
    let attempts = AttemptObserver::logging();
    let conf = s3_base_config(timeouts, DEFAULT_POOL_IDLE_TIMEOUT, attempts.clone())
        .retry_config(RetryConfig::standard().with_initial_backoff(Duration::from_millis(10)))
        .build();
    let mut store =
        S3ObjectStore::with_base_config(conf, timeouts, DEFAULT_POOL_IDLE_TIMEOUT, attempts);
    store.multipart_part_size = MULTIPART_PART_SIZE_MIN;
    store.multipart_concurrency = 1;
    store
}

fn patient() -> S3Timeouts {
    every_class(Duration::from_secs(15), Duration::from_secs(30))
}

/// `(i * 31 + 7) % 251` for byte `i`.
fn payload(size: usize) -> Vec<u8> {
    let period: Vec<u8> = (0..251_usize).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    let mut bytes = period.repeat(size.div_ceil(period.len()));
    bytes.truncate(size);
    bytes
}

/// A file that goes up as one put and a file that goes up in two parts.
struct Files {
    _dir: tempfile::TempDir,
    small: PathBuf,
    large: PathBuf,
}

fn files() -> Files {
    let dir = tempfile::tempdir().expect("tempdir");
    let small = dir.path().join("small");
    let large = dir.path().join("large");
    std::fs::write(&small, payload(1024)).expect("write the small file");
    std::fs::write(&large, payload(2 * MULTIPART_PART_SIZE_MIN)).expect("write the large file");
    Files {
        _dir: dir,
        small,
        large,
    }
}

/// One call of the store.
#[derive(Clone, Copy, Debug)]
enum Call {
    Head,
    GetBytes,
    GetRange,
    PutBytes,
    PutBytesIfAbsent,
    PutFile,
    PutFileOfParts,
    PutStream,
    PutStreamOfParts,
    Copy,
    CopyOfParts,
}

/// Each call that this file is about, with each stage of it that a store
/// can refuse.
const REFUSED: [(Call, Stage); 15] = [
    (Call::Head, Stage::Head),
    (Call::PutBytes, Stage::Put),
    (Call::PutBytesIfAbsent, Stage::Put),
    (Call::PutFile, Stage::Put),
    (Call::PutStream, Stage::Put),
    (Call::Copy, Stage::Put),
    (Call::PutFileOfParts, Stage::Create),
    (Call::PutFileOfParts, Stage::Part),
    (Call::PutFileOfParts, Stage::Complete),
    (Call::PutStreamOfParts, Stage::Create),
    (Call::PutStreamOfParts, Stage::Part),
    (Call::PutStreamOfParts, Stage::Complete),
    (Call::CopyOfParts, Stage::Create),
    (Call::CopyOfParts, Stage::Part),
    (Call::CopyOfParts, Stage::Complete),
];

async fn put_stream(
    store: &S3ObjectStore,
    target: ObjectTarget<'_>,
    size: usize,
) -> Result<(), ObjectStoreError> {
    let source = UploadSource::new(
        std::io::Cursor::new(payload(size)),
        async { Ok(()) },
        CancellationToken::new(),
    );
    let budget = UploadBufferBudget::new(2 * STREAM_PART).expect("a budget of two parts");
    let options =
        StreamingUploadOptions::new(STREAM_PART, 2, size as u64).expect("options of the upload");
    let uploads = store
        .streaming_upload()
        .expect("the S3 store takes streams");
    match uploads
        .put_stream(&creds(), target, source, budget, options)
        .await
    {
        Ok(_) => Ok(()),
        Err(StreamingUploadError::Store(error)) => Err(error),
        Err(other) => panic!("the upload failed before a request: {other}"),
    }
}

async fn copy(store: &S3ObjectStore, endpoint: &str, size: u64) -> Result<(), ObjectStoreError> {
    let source = ObjectTarget {
        key: "made-up/source",
        ..target(endpoint)
    };
    let dest = ObjectTarget {
        key: "made-up/destination",
        ..target(endpoint)
    };
    let source_meta = ObjectMeta {
        size,
        etag: Some(ETAG.to_string()),
    };
    store
        .copy_object(&creds(), source, dest, &source_meta)
        .await
}

/// Makes `call` at `endpoint` and returns what it gave with its log lines.
async fn made(
    call: Call,
    endpoint: &str,
    timeouts: S3Timeouts,
    files: &Files,
) -> (Result<(), ObjectStoreError>, Vec<String>) {
    let store = store_that_logs(timeouts);
    let creds = creds();
    let at = target(endpoint);
    let one_part = MULTIPART_PART_SIZE_MIN as u64;
    logged(async {
        match call {
            Call::Head => store.head(&creds, at).await.map(|_| ()),
            Call::GetBytes => store.get_bytes(&creds, at).await.map(|_| ()),
            Call::GetRange => {
                let mut dst = vec![0xA5; 64];
                store.get_range_into(&creds, at, ETAG, 0, &mut dst).await
            }
            Call::PutBytes => {
                store
                    .put_bytes(&creds, at, Bytes::from(payload(1024)))
                    .await
            }
            Call::PutBytesIfAbsent => store
                .put_bytes_if_absent(&creds, at, Bytes::from(payload(1024)))
                .await
                .map(|_| ()),
            Call::PutFile => store.put_file(&creds, at, &files.small).await.map(|_| ()),
            Call::PutFileOfParts => store.put_file(&creds, at, &files.large).await.map(|_| ()),
            Call::PutStream => put_stream(&store, at, 37).await,
            Call::PutStreamOfParts => put_stream(&store, at, STREAM_PART + 19).await,
            Call::Copy => copy(&store, endpoint, one_part).await,
            Call::CopyOfParts => copy(&store, endpoint, one_part + 1).await,
        }
    })
    .await
}

/// Makes `call` at `endpoint` and returns its failure.
async fn failed(call: Call, endpoint: &str, timeouts: S3Timeouts, files: &Files) -> Outcome {
    let (result, lines) = made(call, endpoint, timeouts, files).await;
    match result {
        Ok(()) => panic!("{call:?} did not fail"),
        Err(error) => Outcome { error, lines },
    }
}

/// Makes `call` at a stand-in that answers `stage` with `answer`.
async fn refused(call: Call, stage: Stage, answer: Answer, files: &Files) -> Outcome {
    let endpoint = StandIn::refusing(stage, answer).serve().await;
    failed(call, &endpoint, patient(), files).await
}

/// The refusal of `refusals` for the case at `index`, so that the cases
/// take turns.
fn turn(refusals: &[Refusal], index: usize) -> &Refusal {
    refusals
        .get(index % refusals.len())
        .expect("an index below the length")
}

#[tokio::test]
async fn every_refused_call_says_the_status_the_code_and_the_request_id() {
    let files = files();
    let refusals = refusals();
    let mut wrong = Vec::new();
    for (index, (call, stage)) in REFUSED.into_iter().enumerate() {
        let refusal = turn(&refusals, index);
        let outcome = refused(call, stage, refusal.answer(), &files).await;
        let text = outcome.error.to_string();
        // The answer to a HEAD has no body, and so no code.
        let said = match stage {
            Stage::Head => format!(
                "status {}, code none, request id {REQUEST_ID}",
                refusal.status.as_u16()
            ),
            _ => refusal.said(),
        };
        if !text.ends_with(&said) {
            wrong.push(format!("{call:?} {stage:?}, {}: {text}", refusal.name));
        }
        let line = outcome.line("S3 object-store operation failed");
        if !line.contains(&format!(" request_id={REQUEST_ID}")) {
            wrong.push(format!("{call:?} {stage:?}, {}: {line}", refusal.name));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test]
async fn no_refused_call_repeats_text_of_the_answer() {
    let files = files();
    let refusals = refusals();
    let mut found = Vec::new();
    for (index, (call, stage)) in REFUSED.into_iter().enumerate() {
        // One request with a small body takes every refusal. A call in parts
        // takes one, a different one than in the test above.
        let given: Vec<&Refusal> = match call {
            Call::PutFileOfParts | Call::PutStreamOfParts | Call::CopyOfParts => {
                vec![turn(&refusals, index + 3)]
            }
            _ => refusals.iter().collect(),
        };
        for refusal in given {
            // A header of the answer is text of the store too.
            let mut answer = refusal.answer();
            answer.headers.push(("x-made-up-echo", TOKEN.to_string()));
            let outcome = refused(call, stage, answer, &files).await;
            assert!(
                !outcome.lines.is_empty(),
                "{call:?} {stage:?} is logged, {}",
                refusal.name
            );
            for one in repeated(&outcome.texts()) {
                found.push(format!("{call:?} {stage:?}, {}: {one}", refusal.name));
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test]
async fn the_log_line_of_a_retried_attempt_repeats_no_text_of_the_answer() {
    let files = files();
    let body = error_document("InternalError", &xml_named(TOKEN), "");
    let answer = Answer::new(StatusCode::INTERNAL_SERVER_ERROR, body);
    for (call, stage) in [
        (Call::GetBytes, Stage::Get),
        (Call::PutBytes, Stage::Put),
        (Call::CopyOfParts, Stage::Part),
    ] {
        let outcome = refused(call, stage, answer.clone(), &files).await;
        let attempts: Vec<&String> = outcome
            .lines
            .iter()
            .filter(|line| line.contains("S3 request attempt failed"))
            .collect();
        assert!(
            attempts.len() >= 2,
            "{call:?} is tried again: {:#?}",
            outcome.lines
        );
        for line in attempts {
            for field in [
                " http_status=500",
                " error_code=InternalError",
                " error=status 500, code InternalError, request id 7Q4M2Z8K1X5V9C3B",
            ] {
                assert!(line.contains(field), "{call:?} {field}: {line}");
            }
        }
        let found = repeated(&outcome.texts());
        assert!(found.is_empty(), "{call:?}: {found:#?}");
    }
}

#[rstest::rstest]
#[tokio::test]
async fn an_upload_id_of_another_form_is_not_logged_and_is_sent_back_as_it_came(
    #[values(Call::PutFileOfParts, Call::PutStreamOfParts, Call::CopyOfParts)] call: Call,
    #[values(TOKEN.to_string(), "u".repeat(257))] upload_id: String,
) {
    let files = files();
    let body = error_document("InvalidPart", "made-up", "");
    let answer = Answer::new(StatusCode::BAD_REQUEST, body);
    let stand_in = StandIn::refusing(Stage::Part, answer).with_upload_id(&upload_id);
    let endpoint = stand_in.serve().await;
    let outcome = failed(call, &endpoint, patient(), &files).await;

    let sent_back = stand_in.asked().iter().any(|request| {
        let request = percent_encoding::percent_decode_str(request)
            .decode_utf8()
            .expect("a request line is UTF-8");
        request.starts_with("PUT ") && request.contains(&format!("uploadId={upload_id}"))
    });
    assert!(sent_back, "{call:?}: {:#?}", stand_in.asked());

    let texts = outcome.texts();
    for text in &texts {
        assert!(!text.contains(&upload_id), "{call:?}: {text}");
    }
    let found = repeated(&texts);
    assert!(found.is_empty(), "{call:?}: {found:#?}");
    // A streamed upload has no log line with its id. Its failure is logged
    // under the name of the call that failed.
    let logged_as: &[&str] = match call {
        Call::PutStreamOfParts => &["S3 object-store operation failed", " operation=UploadPart "],
        _ => &[" upload_id=not-shown"],
    };
    assert!(!outcome.lines.is_empty(), "{call:?}: no log line");
    assert!(
        outcome
            .lines
            .iter()
            .any(|line| logged_as.iter().all(|part| line.contains(part))),
        "{call:?}: {:#?}",
        outcome.lines
    );
}

/// An upload id of another form than the one that is logged. No part of it
/// is a word that the crate writes.
const ODD_UPLOAD_ID: &str = "Qz7Kv2/Jm9Xw4+Hb3Nt8=&Rd6Ly1";

/// A part that fails and then goes through has a line for the failed attempt
/// and a line for the recovery, and both name the upload.
#[rstest::rstest]
#[tokio::test]
async fn an_upload_id_of_another_form_is_in_no_line_of_a_retried_part(
    #[values(Call::PutFileOfParts, Call::PutStreamOfParts, Call::CopyOfParts)] call: Call,
) {
    let files = files();
    let body = error_document("InternalError", "made-up", "");
    let answer = Answer::new(StatusCode::INTERNAL_SERVER_ERROR, body);
    let stand_in = StandIn::refusing(Stage::Part, answer)
        .once()
        .with_upload_id(ODD_UPLOAD_ID);
    let endpoint = stand_in.serve().await;
    let (result, lines) = made(call, &endpoint, patient(), &files).await;
    result.expect("the part goes through when it is tried again");

    for message in [
        "S3 request attempt failed",
        "S3 operation succeeded after retrying failed attempts",
    ] {
        assert!(
            lines
                .iter()
                .any(|line| line.contains(message) && line.contains(" upload_id=not-shown")),
            "{call:?} {message}: {lines:#?}"
        );
    }
    // Any four letters or digits in a row of the id. An id that is cut,
    // quoted, escaped or percent-encoded still has some of them.
    for run in ODD_UPLOAD_ID.split(|c: char| !c.is_ascii_alphanumeric()) {
        for part in run.as_bytes().windows(4) {
            let part = std::str::from_utf8(part).expect("ASCII");
            let found: Vec<&String> = lines.iter().filter(|line| line.contains(part)).collect();
            assert!(found.is_empty(), "{call:?} {part}: {found:#?}");
        }
    }
}

/// An abort that names another id leaves the parts of the upload in the
/// store.
#[rstest::rstest]
#[tokio::test]
async fn an_abort_sends_an_upload_id_of_another_form_back_as_it_came(
    #[values(Call::PutFileOfParts, Call::PutStreamOfParts, Call::CopyOfParts)] call: Call,
) {
    let files = files();
    let body = error_document("InvalidPart", "made-up", "");
    let answer = Answer::new(StatusCode::BAD_REQUEST, body);
    let stand_in = StandIn::refusing(Stage::Part, answer).with_upload_id(ODD_UPLOAD_ID);
    let endpoint = stand_in.serve().await;
    failed(call, &endpoint, patient(), &files).await;

    // Not every call waits for its abort.
    let abort = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let asked = stand_in.asked();
            if let Some(abort) = asked.into_iter().find(|one| one.starts_with("DELETE ")) {
                break abort;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the upload is aborted");
    let sent = abort
        .split(['?', '&', ' '])
        .find_map(|part| part.strip_prefix("uploadId="))
        .map(|sent| percent_encoding::percent_decode_str(sent).decode_utf8_lossy());
    assert_eq!(sent.as_deref(), Some(ODD_UPLOAD_ID), "{call:?}: {abort}");
}

/// The store can name a throttled request by its code alone, on a status that
/// does not say so.
#[tokio::test]
async fn a_retried_attempt_is_counted_as_throttled_by_its_code() {
    let files = files();
    let body = error_document("SlowDown", "made-up", "");
    let answer = Answer::new(StatusCode::BAD_REQUEST, body);
    let stand_in = StandIn::refusing(Stage::Put, answer).once();
    let endpoint = stand_in.serve().await;

    let capture = capture_counters_guard();
    let (result, lines) = made(Call::PutBytes, &endpoint, patient(), &files).await;
    let counters = capture.finish();
    result.expect("the put goes through when it is tried again");

    let kinds: Vec<&String> = counters
        .iter()
        .filter(|counter| counter.name == "object_store.s3.attempt_failed")
        .flat_map(|counter| &counter.tags)
        .filter(|tag| tag.starts_with("failure_kind:"))
        .collect();
    assert_eq!(kinds, ["failure_kind:throttled"], "{lines:#?}");
}

/// The address of a port that refuses connections. The socket holds the port
/// without listening on it, so no other test can take it while this one runs.
fn closed() -> (tokio::net::TcpSocket, String) {
    let socket = tokio::net::TcpSocket::new_v4().expect("socket");
    socket.bind(([127, 0, 0, 1], 0).into()).expect("bind");
    let address = socket.local_addr().expect("address").to_string();
    (socket, address)
}

#[tokio::test]
async fn no_log_line_and_no_error_holds_the_user_info_or_the_query_of_an_endpoint() {
    let files = files();
    let (_held, closed) = closed();
    for endpoint in [
        format!("http://made-up-user:{PASSWORD}@{closed}"),
        format!("http://{closed}/?X-Amz-Signature={SIGNATURE}"),
    ] {
        for (call, message) in [
            (Call::PutFile, "uploading object with single put"),
            (Call::PutFile, "single put upload failed"),
            (Call::PutFileOfParts, "starting multipart upload"),
        ] {
            let outcome = failed(call, &endpoint, patient(), &files).await;
            let line = outcome.line(message);
            assert!(
                line.contains(&format!(" endpoint={closed} ")),
                "{call:?}: {line}"
            );
            for text in outcome.texts() {
                assert!(!text.contains(PASSWORD), "{call:?}: {text}");
                assert!(!text.contains(SIGNATURE), "{call:?}: {text}");
            }
        }
    }
}

/// What no text of a call with no answer holds: a credential, a header of
/// the request or of the answer, the body of the answer.
fn carried(outcome: &Outcome) -> Vec<String> {
    let texts = outcome.texts();
    let mut found = repeated(&texts);
    for text in &texts {
        let lower = text.to_lowercase();
        for part in ["authorization", "x-amz-", "credential=", "x-made-up-echo"] {
            if lower.contains(part) {
                found.push(format!("{part:?} in {text:?}"));
            }
        }
    }
    found
}

#[tokio::test]
async fn a_refused_connection_is_named_and_carries_no_header_and_no_credential() {
    let files = files();
    let (_held, address) = closed();
    let endpoint = format!("http://{address}");
    for call in [
        Call::Head,
        Call::GetBytes,
        Call::GetRange,
        Call::PutBytes,
        Call::PutFile,
        Call::PutFileOfParts,
        Call::PutStream,
        Call::Copy,
    ] {
        let outcome = failed(call, &endpoint, patient(), &files).await;
        let text = outcome.error.to_string().to_lowercase();
        assert!(text.contains("refused"), "{call:?}: {text}");
        let found = carried(&outcome);
        assert!(found.is_empty(), "{call:?}: {found:#?}");
    }
}

#[tokio::test]
async fn a_store_that_does_not_answer_is_named_as_a_timeout() {
    let files = files();
    // Connections wait in the backlog of a listener that takes none.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let endpoint = format!("http://{}", silent.local_addr().expect("address"));
    let brief = every_class(Duration::from_millis(300), Duration::from_secs(1));
    for call in [Call::GetBytes, Call::PutBytes] {
        let outcome = failed(call, &endpoint, brief, &files).await;
        let text = outcome.error.to_string().to_lowercase();
        assert!(text.contains("time"), "{call:?}: {text}");
        let found = carried(&outcome);
        assert!(found.is_empty(), "{call:?}: {found:#?}");
    }
}

/// A stand-in that answers each connection with a body of 38 bytes where it
/// says 64, and closes the connection.
async fn cuts_the_body(status_line: &'static str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind S3 stand-in");
    let address = listener.local_addr().expect("S3 stand-in address");
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.expect("accept connection");
            tokio::spawn(async move {
                let mut head = Vec::new();
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut chunk = [0xA5_u8; 1024];
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => head.extend_from_slice(&chunk[..read]),
                    }
                }
                let answer = format!(
                    "HTTP/1.1 {status_line}\r\nconnection: close\r\netag: {ETAG}\r\n\
                     x-amz-request-id: {REQUEST_ID}\r\nx-made-up-echo: {TOKEN}\r\n\
                     content-range: bytes 0-63/1000\r\ncontent-length: 64\r\n\r\n\
                     {MESSAGE_MARK} {KEY_ID}"
                );
                let _ = stream.write_all(answer.as_bytes()).await;
            });
        }
    });
    format!("http://{address}")
}

#[tokio::test]
async fn a_cut_body_is_named_and_carries_no_header_and_no_credential() {
    let files = files();
    for (call, status_line) in [
        (Call::GetBytes, "200 OK"),
        (Call::GetRange, "206 Partial Content"),
    ] {
        let endpoint = cuts_the_body(status_line).await;
        let outcome = failed(call, &endpoint, patient(), &files).await;
        match (call, &outcome.error) {
            (Call::GetBytes, ObjectStoreError::Get(_))
            | (Call::GetRange, ObjectStoreError::RangeBodyRead { .. }) => {}
            (_, other) => panic!("{call:?}: {other:?}"),
        }
        let found = carried(&outcome);
        assert!(found.is_empty(), "{call:?}: {found:#?}");
        assert!(
            outcome
                .lines
                .iter()
                .any(|line| line.contains("S3 request attempt failed")),
            "{call:?}: {:#?}",
            outcome.lines
        );
    }
}

#[test]
fn the_debug_text_of_the_credentials_shows_none_of_them() {
    let found = repeated(&[format!("{:?}", creds()), format!("{:#?}", creds())]);
    assert!(found.is_empty(), "{found:#?}");
}

/// Fails when a tag holds the made-up code, or when no error was counted as
/// `other`.
fn assert_counted_as_other(counters: &[CapturedCounter]) {
    let tags: Vec<&String> = counters.iter().flat_map(|counter| &counter.tags).collect();
    assert!(!tags.iter().any(|tag| tag.contains(KEY_ID)), "{tags:?}");
    assert!(
        tags.iter().any(|tag| *tag == "error_code:other"),
        "{tags:?}"
    );
}

/// A store can put any text in the place of an error code. The access key id
/// of the request has the form of a code. It leaves the crate in no error, in
/// no log line and in no metric tag.
#[tokio::test]
async fn a_made_up_code_leaves_the_crate_nowhere() {
    let files = files();
    let body = error_document(KEY_ID, "made-up", "");
    let code = format!("code other ({} bytes)", KEY_ID.len());
    let reads = [(Call::GetBytes, Stage::Get), (Call::GetRange, Stage::Get)];
    for (call, stage) in REFUSED.into_iter().chain(reads) {
        let answer = Answer::new(StatusCode::BAD_REQUEST, body.clone());
        let capture = capture_counters_guard();
        let outcome = refused(call, stage, answer, &files).await;
        let counters = capture.finish();

        let found = repeated(&outcome.texts());
        assert!(found.is_empty(), "{call:?} {stage:?}: {found:#?}");
        // The answer to a HEAD has no body, and so no code.
        if stage == Stage::Head {
            continue;
        }
        let said = format!("status 400, {code}, request id {REQUEST_ID}");
        let text = outcome.error.to_string();
        assert!(text.ends_with(&said), "{call:?} {stage:?}: {text}");
        let line = outcome.line("S3 object-store operation failed");
        for field in [" http_status=400", " error_code=other", said.as_str()] {
            assert!(line.contains(field), "{call:?} {stage:?} {field}: {line}");
        }
        assert_counted_as_other(&counters);
    }

    // An answer that is tried again has a log line for each attempt.
    for (call, stage) in [
        (Call::GetBytes, Stage::Get),
        (Call::PutBytes, Stage::Put),
        (Call::CopyOfParts, Stage::Part),
    ] {
        let answer = Answer::new(StatusCode::INTERNAL_SERVER_ERROR, body.clone());
        let outcome = refused(call, stage, answer, &files).await;
        let found = repeated(&outcome.texts());
        assert!(found.is_empty(), "{call:?}: {found:#?}");
        let line = outcome.line("S3 request attempt failed");
        let said = format!("status 500, {code}, request id {REQUEST_ID}");
        for field in [" http_status=500", " error_code=other", said.as_str()] {
            assert!(line.contains(field), "{call:?} {field}: {line}");
        }
    }
}

/// An upload in parts fails and the store refuses its abort too. The caller
/// gets the failure of the part, and the refusal of the abort is logged and
/// counted under the same rules.
#[rstest::rstest]
#[tokio::test]
async fn a_refused_abort_is_logged_and_repeats_no_text_of_the_answer(
    #[values(Call::PutFileOfParts, Call::PutStreamOfParts, Call::CopyOfParts)] call: Call,
) {
    let files = files();
    let part = error_document("InvalidPart", "made-up", "");
    let abort = error_document(KEY_ID, "made-up", "");
    let stand_in = StandIn::refusing(Stage::Part, Answer::new(StatusCode::BAD_REQUEST, part))
        .refusing_abort(Answer::new(StatusCode::FORBIDDEN, abort));
    let endpoint = stand_in.serve().await;
    let store = store_that_logs(patient());
    let creds = creds();
    let at = target(&endpoint);

    let capture = capture_counters_guard();
    let log = Log::default();
    let (result, lines) = logged_to(log.clone(), async {
        let result = match call {
            Call::PutFileOfParts => store.put_file(&creds, at, &files.large).await.map(|_| ()),
            Call::PutStreamOfParts => put_stream(&store, at, STREAM_PART + 19).await,
            _ => copy(&store, &endpoint, MULTIPART_PART_SIZE_MIN as u64 + 1).await,
        };
        // Not every call waits for its abort. Keep the log open until the
        // abort has reached the stand-in and its refusal has been logged.
        tokio::time::timeout(Duration::from_secs(10), async {
            while !stand_in
                .asked()
                .iter()
                .any(|request| request.starts_with("DELETE "))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the upload is aborted");
        tokio::time::timeout(Duration::from_secs(10), async {
            while !log
                .lines()
                .iter()
                .any(|line| line.contains("failed to abort multipart upload"))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the refused abort is logged");
        result
    })
    .await;
    let counters = capture.finish();
    let outcome = Outcome {
        error: result.expect_err("the stand-in refuses a part"),
        lines,
    };

    let text = outcome.error.to_string();
    assert!(text.contains("code InvalidPart,"), "{call:?}: {text}");
    let found = repeated(&outcome.texts());
    assert!(found.is_empty(), "{call:?}: {found:#?}");
    let said = format!(
        "status 403, code other ({} bytes), request id {REQUEST_ID}",
        KEY_ID.len()
    );
    let line = outcome.line("failed to abort multipart upload");
    assert!(line.contains(&said), "{call:?}: {line}");
    assert_counted_as_other(&counters);
}
