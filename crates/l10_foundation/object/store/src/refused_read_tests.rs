//! What an error and a log line say of a read that the store refused, or
//! that came back damaged, against an in-process S3 stand-in, over real
//! HTTP.
//!
//! Every credential here is made up. The stand-in writes them into its
//! answers as a store can, and the tests look for them, in each form that a
//! store can write them in, in every text that leaves the crate.

use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use pplx_space_metrics_emit::test_capture::capture_counters_guard;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};

use crate::metrics::S3AttemptFailureKind;
use crate::refused_request_tests::store_that_logs;
use crate::test_support::{Recorder, every_class, serve, store, target};
use crate::{
    DecodeAdmission, DecodeAdmissionError, DecodeGuard, FinishingWrite, ObjectCredentials,
    ObjectStore, ObjectStoreError,
};

pub(crate) const KEY_ID: &str = "MADEUPKEYID7731QXZ4";
pub(crate) const SECRET: &str = "fake/fake+fake=fake/fake+fake=fake/fake";

/// Holds `+`, `/`, `=`, `&` and `<`, which a store writes in more than one
/// way.
pub(crate) const TOKEN: &str = "made+up/session=token&part<two/Zm9vYmFyYmF6cXV4==";

/// The request id of every answer that does not say another.
pub(crate) const REQUEST_ID: &str = "7Q4M2Z8K1X5V9C3B";

/// In the message of every answer.
pub(crate) const MESSAGE_MARK: &str = "words-of-the-store";

const ETAG: &str = "\"made-up-etag\"";

pub(crate) fn creds() -> ObjectCredentials {
    ObjectCredentials {
        access_key_id: KEY_ID.to_string(),
        secret_access_key: SECRET.to_string(),
        session_token: Some(TOKEN.to_string()),
    }
}

/// `text` with the named escapes of XML.
pub(crate) fn xml_named(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// `text` with numeric escapes of XML for `+`, `/` and `=`.
pub(crate) fn xml_numeric(text: &str) -> String {
    xml_named(text)
        .replace('+', "&#43;")
        .replace('/', "&#x2F;")
        .replace('=', "&#61;")
}

/// `text` with each byte that is not a letter or a digit as `%XX`.
pub(crate) fn percent(text: &str, upper: bool) -> String {
    text.bytes()
        .map(|byte| match (byte.is_ascii_alphanumeric(), upper) {
            (true, _) => char::from(byte).to_string(),
            (false, true) => format!("%{byte:02X}"),
            (false, false) => format!("%{byte:02x}"),
        })
        .collect()
}

/// The bytes of `text` as hex with a space between them.
pub(crate) fn spaced_hex(text: &str, upper: bool) -> String {
    let bytes: Vec<String> = text
        .bytes()
        .map(|byte| {
            if upper {
                format!("{byte:02X}")
            } else {
                format!("{byte:02x}")
            }
        })
        .collect();
    bytes.join(" ")
}

/// Each made-up credential in each form.
fn credential_forms() -> Vec<String> {
    [KEY_ID, SECRET, TOKEN]
        .into_iter()
        .flat_map(|secret| {
            [
                secret.to_string(),
                xml_named(secret),
                xml_numeric(secret),
                percent(secret, true),
                percent(secret, false),
                spaced_hex(secret, true),
                spaced_hex(secret, false),
            ]
        })
        .collect()
}

/// What `texts` repeat of an answer: a credential in any form, or the
/// message.
pub(crate) fn repeated(texts: &[String]) -> Vec<String> {
    let mut forms = credential_forms();
    forms.push(MESSAGE_MARK.to_string());
    let mut found = Vec::new();
    for text in texts {
        for form in &forms {
            if text.contains(form.as_str()) {
                found.push(format!("{form:?} in {text:?}"));
            }
        }
    }
    found
}

/// `{}` and `{:?}` of `error` and of each error it came from.
pub(crate) fn error_texts(error: &(dyn Error + 'static)) -> Vec<String> {
    let mut texts = Vec::new();
    let mut next = Some(error);
    while let Some(error) = next {
        texts.push(error.to_string());
        texts.push(format!("{error:?}"));
        next = error.source();
    }
    texts
}

/// The log lines of this crate, each as its level and its fields.
#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<String>>>);

/// One line: the fields as they are, without escapes.
struct Line(String);

impl Visit for Line {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push_str(&format!(" {}={value}", field.name()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl Log {
    fn push(&self, line: Line) {
        self.0.lock().unwrap().push(line.0);
    }

    pub(crate) fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// Keeps the events and the span fields of this crate. The lines of the SDK
/// are not text of this crate.
impl tracing::Subscriber for Log {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().starts_with("pplx_space_object_store")
    }

    fn new_span(&self, span: &Attributes<'_>) -> Id {
        let mut line = Line(format!("span {}", span.metadata().name()));
        span.record(&mut line);
        self.push(line);
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, values: &Record<'_>) {
        let mut line = Line("span".to_string());
        values.record(&mut line);
        self.push(line);
    }

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = Line(event.metadata().level().to_string());
        event.record(&mut line);
        self.push(line);
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

/// With one subscriber alive, a log line that another test thread reaches
/// first is switched off for every thread. Two more subscribers that keep
/// nothing make each line ask the subscriber of its own thread.
fn keep_log_lines_on() {
    static INERT: OnceLock<[tracing::Dispatch; 2]> = OnceLock::new();
    let _ = INERT.get_or_init(|| {
        [
            tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new()),
            tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new()),
        ]
    });
}

/// Runs `call` on this thread and returns what it gave with the log lines of
/// the crate from it.
pub(crate) async fn logged<T>(call: impl Future<Output = T>) -> (T, Vec<String>) {
    logged_to(Log::default(), call).await
}

/// [`logged`] into a log that `call` can also read.
pub(crate) async fn logged_to<T>(log: Log, call: impl Future<Output = T>) -> (T, Vec<String>) {
    keep_log_lines_on();
    let guard = tracing::subscriber::set_default(log.clone());
    let result = call.await;
    drop(guard);
    (result, log.lines())
}

/// What a failed call left: its error and the log lines of the crate.
pub(crate) struct Outcome {
    pub(crate) error: ObjectStoreError,
    pub(crate) lines: Vec<String>,
}

impl Outcome {
    /// Every text that left the crate.
    pub(crate) fn texts(&self) -> Vec<String> {
        let mut texts = error_texts(&self.error);
        texts.extend(self.lines.iter().cloned());
        texts
    }

    /// The log line with `message`.
    pub(crate) fn line(&self, message: &str) -> &str {
        self.lines
            .iter()
            .find(|line| line.contains(message))
            .unwrap_or_else(|| panic!("no log line {message:?} in {:#?}", self.lines))
    }
}

/// One answer of the stand-in.
#[derive(Clone, Debug)]
pub(crate) struct Answer {
    pub(crate) status: StatusCode,
    pub(crate) headers: Vec<(&'static str, String)>,
    pub(crate) body: String,
}

impl Answer {
    /// An answer with `status`, the request id of these tests and `body`.
    pub(crate) fn new(status: StatusCode, body: String) -> Self {
        Self {
            status,
            headers: vec![
                ("x-amz-request-id", REQUEST_ID.to_string()),
                ("content-type", "application/xml".to_string()),
            ],
            body,
        }
    }

    /// This answer with `request_id` in the place of its request id.
    pub(crate) fn with_request_id(mut self, request_id: &str) -> Self {
        let name = "x-amz-request-id";
        self.headers.retain(|(other, _)| *other != name);
        self.headers.push((name, request_id.to_string()));
        self
    }

    pub(crate) fn response(&self) -> Response {
        let mut builder = Response::builder().status(self.status);
        for (name, value) in &self.headers {
            builder = builder.header(*name, value.as_str());
        }
        builder
            .body(Body::from(self.body.clone()))
            .expect("answer of the stand-in")
    }
}

/// The error document of a store for `code`, with `message` after the mark
/// and `more` after the message.
pub(crate) fn error_document(code: &str, message: &str, more: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code>\
         <Message>{MESSAGE_MARK} {message}</Message>{more}</Error>"
    )
}

/// A refusal, and the code that the crate can read from it.
pub(crate) struct Refusal {
    pub(crate) name: &'static str,
    pub(crate) status: StatusCode,
    pub(crate) code: Option<&'static str>,
    pub(crate) body: String,
}

impl Refusal {
    pub(crate) fn answer(&self) -> Answer {
        Answer::new(self.status, self.body.clone())
    }

    /// The end of an error text for this refusal.
    pub(crate) fn said(&self) -> String {
        format!(
            "status {}, code {}, request id {REQUEST_ID}",
            self.status.as_u16(),
            self.code.unwrap_or("none")
        )
    }
}

/// The refusals that hold a credential of the call.
pub(crate) fn refusals() -> Vec<Refusal> {
    let invalid_token = |name, token: String| Refusal {
        name,
        status: StatusCode::BAD_REQUEST,
        code: Some("InvalidToken"),
        body: error_document("InvalidToken", &token, ""),
    };
    let signed = format!("AWS4-HMAC-SHA256\n{KEY_ID}/made-up-scope\n{TOKEN}");
    let signature = format!(
        "<AWSAccessKeyId>{KEY_ID}</AWSAccessKeyId>\
         <StringToSign>{}</StringToSign>\
         <StringToSignBytes>{}</StringToSignBytes>\
         <CanonicalRequest>{}</CanonicalRequest>\
         <CanonicalRequestBytes>{}</CanonicalRequestBytes>",
        xml_named(&signed),
        spaced_hex(&signed, false),
        xml_named(&signed),
        spaced_hex(&signed, true),
    );
    vec![
        invalid_token("token with named escapes", xml_named(TOKEN)),
        invalid_token("token with numeric escapes", xml_numeric(TOKEN)),
        invalid_token("token as upper percent", percent(TOKEN, true)),
        invalid_token("token as lower percent", percent(TOKEN, false)),
        Refusal {
            name: "key id and secret in plain",
            status: StatusCode::FORBIDDEN,
            code: Some("InvalidAccessKeyId"),
            body: error_document("InvalidAccessKeyId", &format!("{KEY_ID} {SECRET}"), ""),
        },
        Refusal {
            name: "signed bytes as hex",
            status: StatusCode::FORBIDDEN,
            code: Some("SignatureDoesNotMatch"),
            body: error_document("SignatureDoesNotMatch", "made-up", &signature),
        },
        Refusal {
            name: "token in plain, in a body that is no error document",
            status: StatusCode::BAD_REQUEST,
            code: None,
            body: format!("{MESSAGE_MARK} {TOKEN}"),
        },
    ]
}

/// A stand-in that gives every request `answer`.
async fn answering(answer: Answer) -> String {
    serve(Router::new().fallback(move || {
        let answer = answer.clone();
        async move { answer.response() }
    }))
    .await
}

#[derive(Clone, Copy, Debug)]
enum Read {
    Whole,
    Range,
}

/// One read that the stand-in answers with `answer`.
async fn failed_read(read: Read, answer: Answer) -> Outcome {
    let endpoint = answering(answer).await;
    let recorder = Arc::new(Recorder::default());
    let reads = store(
        every_class(Duration::from_secs(2), Duration::from_secs(10)),
        Duration::from_millis(100),
        &recorder,
    );
    let creds = creds();
    let (result, lines) = logged(async {
        match read {
            Read::Whole => reads.get_bytes(&creds, target(&endpoint)).await.map(|_| ()),
            Read::Range => {
                let mut dst = vec![0xA5; 64];
                reads
                    .get_range_into(&creds, target(&endpoint), ETAG, 0, &mut dst)
                    .await
            }
        }
    })
    .await;
    Outcome {
        error: result.expect_err("the stand-in answers no read with the bytes asked for"),
        lines,
    }
}

#[tokio::test]
async fn a_refused_read_says_the_status_the_code_and_the_request_id() {
    for refusal in refusals() {
        for read in [Read::Whole, Read::Range] {
            let outcome = failed_read(read, refusal.answer()).await;
            let text = outcome.error.to_string();
            assert!(
                text.ends_with(&refusal.said()),
                "{} {read:?}: {text}",
                refusal.name
            );
            let denied = refusal.code == Some("InvalidAccessKeyId");
            assert_eq!(
                matches!(outcome.error, ObjectStoreError::PermissionDenied { .. }),
                denied,
                "{} {read:?}: {text}",
                refusal.name
            );
            assert_eq!(
                matches!(outcome.error, ObjectStoreError::Get(_)),
                !denied,
                "{} {read:?}: {text}",
                refusal.name
            );
        }
    }
}

#[tokio::test]
async fn a_refused_read_repeats_no_text_of_the_answer() {
    let mut found = Vec::new();
    for refusal in refusals() {
        for read in [Read::Whole, Read::Range] {
            let outcome = failed_read(read, refusal.answer()).await;
            assert!(
                !outcome.lines.is_empty(),
                "{} {read:?} is logged",
                refusal.name
            );
            for one in repeated(&outcome.texts()) {
                found.push(format!("{} {read:?}: {one}", refusal.name));
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
}

#[tokio::test]
async fn the_log_lines_of_a_refused_read_keep_the_status_the_code_and_the_request_id() {
    let refusals = refusals();
    let refusal = refusals.first().expect("a refusal");
    for read in [Read::Whole, Read::Range] {
        let outcome = failed_read(read, refusal.answer()).await;
        let line = outcome.line("S3 object-store operation failed");
        for field in [
            " http_status=400",
            " error_code=InvalidToken",
            " request_id=7Q4M2Z8K1X5V9C3B",
            " error=status 400, code InvalidToken, request id 7Q4M2Z8K1X5V9C3B",
        ] {
            assert!(line.contains(field), "{read:?} {field}: {line}");
        }
    }
    let outcome = failed_read(Read::Range, refusal.answer()).await;
    let line = outcome.line("ranged read failed");
    assert!(
        line.contains("status 400, code InvalidToken, request id 7Q4M2Z8K1X5V9C3B"),
        "{line}"
    );
}

#[tokio::test]
async fn a_content_range_for_other_bytes_is_not_repeated() {
    let mut answer = Answer::new(StatusCode::PARTIAL_CONTENT, "m".repeat(64));
    answer.headers.push(("etag", ETAG.to_string()));
    answer
        .headers
        .push(("content-range", format!("bytes {TOKEN}")));
    let outcome = failed_read(Read::Range, answer).await;
    assert!(
        matches!(outcome.error, ObjectStoreError::Get(_)),
        "{:?}",
        outcome.error
    );
    let found = repeated(&outcome.texts());
    assert!(found.is_empty(), "{found:#?}");
    let text = outcome.error.to_string();
    assert!(text.contains("range bytes=0-63"), "{text}");
    assert!(text.contains("Content-Range"), "{text}");
}

#[tokio::test]
async fn a_code_that_is_not_listed_is_not_repeated() {
    let too_long = "C".repeat(65);
    for (name, code) in [
        ("one character too long", too_long.clone()),
        ("a line break", "Invalid&#10;Token".to_string()),
        ("a space", "Invalid Token".to_string()),
        ("the token", xml_named(TOKEN)),
    ] {
        let body = error_document(&code, "made-up", "");
        let answer = Answer::new(StatusCode::BAD_REQUEST, body);
        for read in [Read::Whole, Read::Range] {
            let outcome = failed_read(read, answer.clone()).await;
            let text = outcome.error.to_string();
            assert!(
                text.contains("status 400, code other ("),
                "{name} {read:?}: {text}"
            );
            let said = format!(" bytes), request id {REQUEST_ID}");
            assert!(text.ends_with(&said), "{name} {read:?}: {text}");
            let texts = outcome.texts();
            let found = repeated(&texts);
            assert!(found.is_empty(), "{name} {read:?}: {found:#?}");
            for text in &texts {
                assert!(!text.contains(&too_long), "{name} {read:?}: {text}");
                assert!(!text.contains("Token\n"), "{name} {read:?}: {text}");
                assert!(!text.contains("Invalid Token"), "{name} {read:?}: {text}");
            }
        }
    }
}

#[tokio::test]
async fn a_request_id_of_another_form_is_not_repeated() {
    let body = || error_document("InvalidToken", "made-up", "");
    let longest = "7".repeat(128);
    let shown = Answer::new(StatusCode::BAD_REQUEST, body()).with_request_id(&longest);
    let outcome = failed_read(Read::Whole, shown).await;
    let text = outcome.error.to_string();
    assert!(text.ends_with(&format!("request id {longest}")), "{text}");

    let too_long = "7".repeat(129);
    for (name, request_id) in [
        ("one character too long", too_long.as_str()),
        ("the token", TOKEN),
        ("two values", "7Q4M2Z8K1X5V9C3B, made-up"),
    ] {
        let answer = Answer::new(StatusCode::BAD_REQUEST, body()).with_request_id(request_id);
        for read in [Read::Whole, Read::Range] {
            let outcome = failed_read(read, answer.clone()).await;
            let text = outcome.error.to_string();
            assert!(
                text.ends_with("status 400, code InvalidToken, request id not-shown"),
                "{name} {read:?}: {text}"
            );
            for text in outcome.texts() {
                assert!(!text.contains(request_id), "{name} {read:?}: {text}");
            }
        }
    }
}

/// The object of the damaged reads: 64 bytes of `x`.
const DATA: [u8; 64] = [b'x'; 64];

/// The checksums of [`DATA`] and of its first 16 bytes, which the SDK
/// computes from the bytes it reads.
const COMPUTED: [&str; 4] = [
    "dbc7ef63",
    "83e07ea8679f74f0",
    "00ac78db",
    "75449766323ae093",
];

/// A wrong checksum of an answer: the header, its made-up value and the hex
/// of the bytes that the value decodes to.
#[derive(Clone, Copy, Debug)]
struct Wrong {
    header: &'static str,
    value: &'static str,
    hex: &'static str,
}

/// A stand-in that answers a read of [`DATA`], whole or in part, with
/// `wrong` as its checksum.
async fn damaging(wrong: Wrong) -> String {
    serve(
        Router::new().fallback(move |headers: HeaderMap| async move {
            let range = headers
                .get("range")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("bytes="))
                .and_then(|span| span.split_once('-'))
                .map(|(first, last)| {
                    let first: usize = first.parse().expect("first byte");
                    let last: usize = last.parse().expect("last byte");
                    (first, last)
                });
            let builder = Response::builder()
                .header("etag", ETAG)
                .header(wrong.header, wrong.value);
            let (builder, body) = match range {
                Some((first, last)) => (
                    builder.status(StatusCode::PARTIAL_CONTENT).header(
                        "content-range",
                        format!("bytes {first}-{last}/{}", DATA.len()),
                    ),
                    DATA[first..=last].to_vec(),
                ),
                None => (builder.status(StatusCode::OK), DATA.to_vec()),
            };
            builder
                .body(Body::from(body))
                .expect("answer of the stand-in")
        }),
    )
    .await
}

struct Sink;

impl std::io::Write for Sink {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl FinishingWrite for Sink {
    fn finish(self: Box<Self>) -> std::io::Result<bool> {
        Ok(false)
    }
}

struct Admit;

#[async_trait::async_trait]
impl DecodeAdmission for Admit {
    async fn admit(&self, _size: u64) -> Result<Option<DecodeGuard>, DecodeAdmissionError> {
        Ok(None)
    }
}

/// Each way the crate reads the body of an object.
#[derive(Clone, Copy, Debug)]
enum Damaged {
    Bytes,
    Bounded,
    Range,
    File,
    FileInChunks,
    Writer,
}

/// The SDK checks a body against the checksum header of its answer and, on a
/// mismatch, prints both as hex. The read fails, says that the data is
/// damaged and repeats neither checksum.
#[rstest::rstest]
#[tokio::test]
async fn a_read_with_a_wrong_checksum_is_refused_as_damaged(
    #[values(
        Damaged::Bytes,
        Damaged::Bounded,
        Damaged::Range,
        Damaged::File,
        Damaged::FileInChunks,
        Damaged::Writer
    )]
    read: Damaged,
    #[values(
        Wrong {
            header: "x-amz-checksum-crc32c",
            value: "3q2+7w==",
            hex: "deadbeef",
        },
        // 15 bytes, so 30 hex digits.
        Wrong {
            header: "x-amz-checksum-crc32c",
            value: "TUFERVVQS0VZSUQ3NzMx",
            hex: "4d41444555504b4559494437373331",
        },
        Wrong {
            header: "x-amz-checksum-crc64nvme",
            value: "ASNFZ4mrze8=",
            hex: "0123456789abcdef",
        },
        Wrong {
            header: "x-amz-checksum-crc64nvme",
            value: "TUFERVVQS0VZSUQ3NzMx",
            hex: "4d41444555504b4559494437373331",
        }
    )]
    wrong: Wrong,
) {
    let endpoint = damaging(wrong).await;
    let mut reads = store_that_logs(every_class(
        Duration::from_secs(15),
        Duration::from_secs(30),
    ));
    if matches!(read, Damaged::FileInChunks) {
        reads.download_chunk_size = 16;
        reads.download_reader_concurrency = 2;
    }
    let creds = creds();
    let at = target(&endpoint);
    let dir = tempfile::tempdir().expect("directory for the download");
    let dst = dir.path().join("object");

    let capture = capture_counters_guard();
    let (result, lines) = logged(async {
        match read {
            Damaged::Bytes => reads.get_bytes(&creds, at).await.map(|_| ()),
            Damaged::Bounded => reads.get_bytes_bounded(&creds, at, 1024).await.map(|_| ()),
            Damaged::Range => {
                let mut buf = vec![0; DATA.len()];
                reads.get_range_into(&creds, at, ETAG, 0, &mut buf).await
            }
            Damaged::File | Damaged::FileInChunks => {
                reads.get_file(&creds, at, &dst).await.map(|_| ())
            }
            Damaged::Writer => reads
                .get_streamed_to_writer(
                    &creds,
                    at,
                    &Admit,
                    Box::new(|_| Ok(Box::new(Sink) as Box<dyn FinishingWrite>)),
                )
                .await
                .map(|_| ()),
        }
    })
    .await;
    let counters = capture.finish();
    let outcome = Outcome {
        error: result.expect_err("damaged data is refused"),
        lines,
    };

    let damaged = "body checksum mismatch: the data read is damaged";
    let text = outcome.error.to_string();
    assert!(text.contains(damaged), "{read:?}: {text}");
    let line = outcome.line("S3 request attempt failed");
    assert!(line.contains(damaged), "{read:?}: {line}");

    let mut texts = outcome.texts();
    assert!(!counters.is_empty(), "{read:?}: no metric was counted");
    texts.extend(counters.iter().flat_map(|counter| counter.tags.clone()));
    let values = [wrong.value, wrong.hex, "expected body checksum"];
    for value in values.into_iter().chain(COMPUTED) {
        for text in &texts {
            assert!(!text.contains(value), "{read:?}: {value:?} in {text:?}");
        }
    }
}

/// A damaged body is not a stalled one: the attempt report says so.
#[tokio::test]
async fn a_damaged_body_is_not_reported_as_a_stall() {
    let endpoint = damaging(Wrong {
        header: "x-amz-checksum-crc32c",
        value: "3q2+7w==",
        hex: "deadbeef",
    })
    .await;
    let recorder = Arc::new(Recorder::default());
    let timeouts = every_class(Duration::from_secs(15), Duration::from_secs(30));
    let reads = store(timeouts, Duration::from_secs(5), &recorder);

    reads
        .get_bytes(&creds(), target(&endpoint))
        .await
        .expect_err("damaged data is refused");

    let kinds: Vec<_> = recorder.failures().iter().map(|f| f.kind).collect();
    assert_eq!(kinds, [S3AttemptFailureKind::Other]);
}

/// What a sink received, and whether it was told that the body is complete.
#[derive(Clone, Default)]
struct Kept {
    bytes: Arc<Mutex<Vec<u8>>>,
    finished: Arc<Mutex<bool>>,
}

impl std::io::Write for Kept {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.bytes
            .lock()
            .map_err(|_| std::io::Error::other("bytes"))?
            .extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl FinishingWrite for Kept {
    fn finish(self: Box<Self>) -> std::io::Result<bool> {
        *self
            .finished
            .lock()
            .map_err(|_| std::io::Error::other("finished"))? = true;
        Ok(false)
    }
}

/// A sink has every byte of a damaged body before the read fails, so it is
/// the call's `Err`, with no `finish`, that says not to use them.
#[tokio::test]
async fn a_sink_is_not_finished_for_a_damaged_body() {
    let endpoint = damaging(Wrong {
        header: "x-amz-checksum-crc32c",
        value: "3q2+7w==",
        hex: "deadbeef",
    })
    .await;
    let recorder = Arc::new(Recorder::default());
    let timeouts = every_class(Duration::from_secs(15), Duration::from_secs(30));
    let reads = store(timeouts, Duration::from_secs(5), &recorder);
    let kept = Kept::default();
    let sink = kept.clone();

    reads
        .get_streamed_to_writer(
            &creds(),
            target(&endpoint),
            &Admit,
            Box::new(move |_| Ok(Box::new(sink) as Box<dyn FinishingWrite>)),
        )
        .await
        .expect_err("damaged data is refused");

    assert_eq!(*kept.bytes.lock().expect("bytes"), DATA);
    assert!(!*kept.finished.lock().expect("finished"));
}
