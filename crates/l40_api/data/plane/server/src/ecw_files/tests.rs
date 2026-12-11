use super::multipart::*;
use super::*;
use pplx_space_guest_process::MAX_GUEST_PATH_BYTES;
use pplx_space_sandbox_model::SandboxId;
use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration as StdDuration,
};

const MULTIPART_BOUNDARY: &str = "space-test-boundary";

fn multipart_body(parts: &[(&str, Option<&str>, &[u8])]) -> Vec<u8> {
    let mut body = Vec::new();
    for (name, filename, data) in parts {
        body.extend_from_slice(format!("--{MULTIPART_BOUNDARY}\r\n").as_bytes());
        body.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"{name}\"").as_bytes(),
        );
        if let Some(filename) = filename {
            body.extend_from_slice(format!("; filename=\"{filename}\"").as_bytes());
        }
        body.extend_from_slice(b"\r\n\r\n");
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{MULTIPART_BOUNDARY}--\r\n").as_bytes());
    body
}

fn chunked_body(chunks: Vec<Vec<u8>>) -> Body {
    Body::from_stream(stream::iter(chunks.into_iter().map(Ok::<_, Infallible>)))
}

/// The open message and each data message's chunk, as written to the guest.
async fn collect_spooled_write_chunks(
    upload: &StagedUpload,
    path: &str,
) -> (SpacedWriteOpen, Vec<Vec<u8>>) {
    let (read_failed, _read_failure) = tokio::sync::oneshot::channel();
    let requests = spooled_write_requests(
        SandboxId::new(),
        path.to_string(),
        upload.chunks(),
        None,
        read_failed,
    )
    .collect::<Vec<_>>()
    .await;
    let mut requests = requests.into_iter();
    let open = requests.next().unwrap().operation.unwrap().message.unwrap();
    let spaced_write_request::Message::Open(open) = open else {
        panic!("first request must open the file");
    };
    let chunks = requests
        .map(|request| {
            let spaced_write_request::Message::Data(chunk) =
                request.operation.unwrap().message.unwrap()
            else {
                panic!("requests after open must carry file data");
            };
            chunk
        })
        .collect();
    (open, chunks)
}

async fn collect_spooled_write(upload: &StagedUpload, path: &str) -> (SpacedWriteOpen, Vec<u8>) {
    let (open, chunks) = collect_spooled_write_chunks(upload, path).await;
    (open, chunks.concat())
}

#[test]
fn e2b_paths_pass_valid_wire_paths_through() {
    assert_eq!(e2b_request_root("src/lib.rs", None).unwrap(), "src/lib.rs");
    assert_eq!(e2b_request_root("/tmp/file", None).unwrap(), "/tmp/file");
    let root = GuestUserName::parse("root").unwrap();
    assert_eq!(
        e2b_request_root("project/main.py", Some(&root)).unwrap(),
        "project/main.py"
    );
}

#[test]
fn e2b_paths_reject_control_and_windows_paths() {
    e2b_request_root("/tmp/\nfile", None).unwrap_err();
    e2b_request_root("C:\\Users\\user\\file.txt", None).unwrap_err();
    e2b_request_root("C:/Users/user/file.txt", None).unwrap_err();
    e2b_request_root("\\\\server\\share\\file.txt", None).unwrap_err();
    e2b_request_root("//server/share/file.txt", None).unwrap_err();
}

#[tokio::test]
async fn multipart_single_file_is_spooled_with_filename_and_content() {
    let body = multipart_body(&[("file", Some("nested/a.txt"), b"hello")]);
    let split = body.len() / 2;
    let mut spool = SpoolFiles::default();
    let uploads = spool_multipart_uploads(
        chunked_body(vec![body[..split].to_vec(), body[split..].to_vec()]),
        MULTIPART_BOUNDARY,
        true,
        &mut spool,
    )
    .await
    .unwrap();
    let mut writes = resolve_multipart_uploads(uploads, None, None).unwrap();

    assert_eq!(writes.len(), 1);
    let (path, upload) = writes.pop().unwrap();
    let (open, data) = collect_spooled_write(&upload, &path).await;
    assert_eq!(path, "nested/a.txt");
    assert_eq!(open.path, "nested/a.txt");
    assert_eq!(data, b"hello");
}

#[tokio::test]
async fn multipart_multiple_files_are_spooled_independently() {
    let body = multipart_body(&[
        ("metadata", None, b"ignored"),
        ("file", Some("a.txt"), b"alpha"),
        ("file", Some("b.txt"), b"beta"),
    ]);
    let mut spool = SpoolFiles::default();
    let uploads = spool_multipart_uploads(
        chunked_body(body.chunks(17).map(<[u8]>::to_vec).collect()),
        MULTIPART_BOUNDARY,
        true,
        &mut spool,
    )
    .await
    .unwrap();
    let writes = resolve_multipart_uploads(uploads, None, None).unwrap();

    assert_eq!(writes.len(), 2);
    let mut actual = Vec::new();
    for (path, upload) in writes {
        let (open, data) = collect_spooled_write(&upload, &path).await;
        actual.push((open.path, data));
    }
    assert_eq!(
        actual,
        vec![
            ("a.txt".to_string(), b"alpha".to_vec()),
            ("b.txt".to_string(), b"beta".to_vec()),
        ]
    );
}

#[tokio::test]
async fn multipart_path_query_overrides_filename_and_rejects_multiple_files() {
    let single = multipart_body(&[("file", Some("ignored.txt"), b"content")]);
    let mut spool = SpoolFiles::default();
    let uploads =
        spool_multipart_uploads(Body::from(single), MULTIPART_BOUNDARY, false, &mut spool)
            .await
            .unwrap();
    let mut writes =
        resolve_multipart_uploads(uploads, Some("override.txt".to_string()), None).unwrap();
    let (path, upload) = writes.pop().unwrap();
    let (open, data) = collect_spooled_write(&upload, &path).await;
    assert_eq!(path, "override.txt");
    assert_eq!(open.path, "override.txt");
    assert_eq!(data, b"content");

    let multiple = multipart_body(&[
        ("file", Some("a.txt"), b"alpha"),
        ("file", Some("b.txt"), b"beta"),
    ]);
    let mut spool = SpoolFiles::default();
    let error =
        spool_multipart_uploads(Body::from(multiple), MULTIPART_BOUNDARY, false, &mut spool)
            .await
            .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error.message,
        "path query parameter only supports a single multipart upload"
    );
}

#[tokio::test]
async fn multipart_requires_filename_or_path() {
    let body = multipart_body(&[("file", None, b"content")]);
    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error.message,
        "multipart uploads require a filename or path query"
    );
}

#[tokio::test]
async fn malformed_multipart_and_missing_boundary_are_rejected() {
    assert_eq!(multipart_boundary("multipart/form-data"), None);
    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads(
        Body::from(multipart_body(&[("file", Some("a.txt"), b"content")])),
        "different-boundary",
        true,
        &mut spool,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(error.message, "Invalid multipart body");

    let missing_disposition = format!(
        "--{MULTIPART_BOUNDARY}\r\nContent-Type: application/octet-stream\r\n\r\ncontent\r\n--{MULTIPART_BOUNDARY}--\r\n"
    );
    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads(
        Body::from(missing_disposition),
        MULTIPART_BOUNDARY,
        true,
        &mut spool,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(error.message, "Missing multipart Content-Disposition");
}

#[tokio::test]
async fn multipart_whole_stream_limit_rejects_without_reading_the_rest() {
    let polls = Arc::new(AtomicUsize::new(0));
    let counted_polls = Arc::clone(&polls);
    let first = format!(
        "--{MULTIPART_BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\n{}",
        "a".repeat(128),
    )
    .into_bytes();
    let stream = stream::iter([
        first,
        vec![b'b'; 128],
        format!("\r\n--{MULTIPART_BOUNDARY}--\r\n").into_bytes(),
    ])
    .inspect(move |_| {
        counted_polls.fetch_add(1, Ordering::SeqCst);
    })
    .map(Ok::<_, Infallible>);

    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads_with_limit(
        Body::from_stream(stream),
        MULTIPART_BOUNDARY,
        8,
        true,
        &mut spool,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(polls.load(Ordering::SeqCst) < 3);
}

#[tokio::test]
async fn oversized_json_file_write_body_is_rejected() {
    let body = Body::from(vec![b'x'; E2B_JSON_FILE_WRITE_BODY_LIMIT_BYTES + 1]);
    let error = buffer_json_file_write_body(body).await.unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(error.message.contains("use multipart/form-data"));
}

#[tokio::test]
async fn multipart_limit_caps_the_whole_body_across_file_parts() {
    let body = multipart_body(&[
        ("file", Some("a.txt"), &[b'a'; 6]),
        ("file", Some("b.txt"), &[b'b'; 6]),
    ]);
    let limit = body.len() - 1;
    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads_with_limit(
        Body::from(body),
        MULTIPART_BOUNDARY,
        limit,
        true,
        &mut spool,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn multipart_part_without_header_terminator_is_rejected_before_buffering_the_body() {
    let frame_len = E2B_MULTIPART_PARSE_BUFFER_LIMIT_BYTES / 16;
    let frames = 4 * E2B_MULTIPART_PARSE_BUFFER_LIMIT_BYTES / frame_len;
    let polls = Arc::new(AtomicUsize::new(0));
    let counted_polls = Arc::clone(&polls);
    let header = format!(
        "--{MULTIPART_BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\nX-Padding: "
    )
    .into_bytes();
    let stream = stream::iter(
        std::iter::once(header).chain((0..frames).map(move |_| vec![b'a'; frame_len])),
    )
    .inspect(move |_| {
        counted_polls.fetch_add(1, Ordering::SeqCst);
    })
    .map(Ok::<_, Infallible>);

    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads(
        Body::from_stream(stream),
        MULTIPART_BOUNDARY,
        true,
        &mut spool,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(polls.load(Ordering::SeqCst) < frames / 2);
}

#[tokio::test]
async fn multipart_framing_lower_bound_never_exceeds_the_encoded_part() {
    let part = multipart_body(&[("file", Some("a.txt"), b"")]);
    let closing = format!("--{MULTIPART_BOUNDARY}--\r\n").len();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_DISPOSITION,
        "form-data; name=\"file\"; filename=\"a.txt\""
            .parse()
            .unwrap(),
    );
    let estimate = multipart_part_framing_lower_bound(MULTIPART_BOUNDARY, &headers)
        + MULTIPART_PART_DATA_TERMINATOR_BYTES;
    assert!(
        estimate <= part.len() - closing,
        "{estimate} vs {}",
        part.len() - closing
    );

    // httparse accepts bare-LF header lines inside the CRLF-terminated block,
    // so a non-final header can cost just `name:value\n`. Multer must accept
    // this shortest encoding, and the estimate must still fit inside it.
    let shortest = format!(
        "--{MULTIPART_BOUNDARY}\r\ncontent-type:a\ncontent-disposition:form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\n\r\n"
    );
    let mut spool = SpoolFiles::default();
    let uploads = spool_multipart_uploads(
        Body::from(format!("{shortest}--{MULTIPART_BOUNDARY}--\r\n")),
        MULTIPART_BOUNDARY,
        true,
        &mut spool,
    )
    .await
    .unwrap();
    assert_eq!(uploads.len(), 1);
    headers.insert(header::CONTENT_TYPE, "a".parse().unwrap());
    let estimate = multipart_part_framing_lower_bound(MULTIPART_BOUNDARY, &headers)
        + MULTIPART_PART_DATA_TERMINATOR_BYTES;
    assert!(
        estimate <= shortest.len(),
        "{estimate} vs {}",
        shortest.len()
    );
}

#[tokio::test]
async fn multipart_feed_pauses_once_unconsumed_bytes_pass_the_parse_buffer_cap() {
    use futures_util::FutureExt as _;

    let frame_len = E2B_MULTIPART_PARSE_BUFFER_LIMIT_BYTES / 16;
    let frames =
        vec![vec![b'a'; frame_len]; 4 * E2B_MULTIPART_PARSE_BUFFER_LIMIT_BYTES / frame_len];
    let consumed = Arc::new(AtomicUsize::new(0));
    let fed_total = Arc::new(AtomicUsize::new(0));
    let mut body = Box::pin(chunked_body(frames).into_data_stream());
    let mut stream = Box::pin(throttled_multipart_body(
        &mut body,
        Arc::clone(&consumed),
        Arc::clone(&fed_total),
    ));
    let mut fed = 0;
    while let Some(Some(frame)) = stream.next().now_or_never() {
        fed += frame.unwrap().len();
    }
    assert_eq!(fed_total.load(Ordering::Relaxed), fed);
    // Feeding pauses after the first frame that takes the buffer past the cap.
    assert_eq!(fed, E2B_MULTIPART_PARSE_BUFFER_LIMIT_BYTES + frame_len);

    // Progress by the parser resumes feeding.
    consumed.store(fed, Ordering::Relaxed);
    assert!(matches!(stream.next().now_or_never(), Some(Some(Ok(_)))));

    // A pause the parser cannot answer with progress fails the stream.
    while let Some(Some(frame)) = stream.next().now_or_never() {
        frame.unwrap();
    }
    assert!(matches!(stream.next().now_or_never(), Some(Some(Err(_)))));
}

#[tokio::test]
async fn multipart_file_part_with_filename_before_name_is_spooled() {
    // Multer's Content-Disposition parser loses `name` after a quoted filename
    // containing " name"; the part must still be recognized as the file.
    let body = format!(
        "--{MULTIPART_BOUNDARY}\r\nContent-Disposition: form-data; filename=\"my name.txt\"; name=\"file\"\r\n\r\ncontent\r\n--{MULTIPART_BOUNDARY}--\r\n"
    );
    let mut spool = SpoolFiles::default();
    let uploads = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap();
    assert_eq!(uploads.len(), 1);
    let upload = uploads.into_iter().next().unwrap();
    assert_eq!(upload.filename.as_deref(), Some("my name.txt"));
    let (_, data) = collect_spooled_write(&upload.upload, "/my name.txt").await;
    assert_eq!(data, b"content");
}

#[test]
fn content_disposition_parse_ignores_text_inside_quoted_values() {
    let parse = |value: &[u8]| {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_DISPOSITION,
            axum::http::HeaderValue::from_bytes(value).unwrap(),
        );
        ContentDispositionE2b::parse(&headers)
    };
    let parsed = |name: Option<&str>, filename: Option<&str>| ContentDispositionE2b {
        name: name.map(str::to_string),
        filename: filename.map(str::to_string),
        ..ContentDispositionE2b::default()
    };
    let cases: [(&[u8], ContentDispositionE2b); 14] = [
        // Under one quoted-pair rule, `name=file` inside a filename stays in
        // the filename in every parameter order.
        (
            br#"form-data; filename="a\"; name=file; x=\"rest"; name="meta""#,
            parsed(Some("meta"), Some(r#"a"; name=file; x="rest"#)),
        ),
        (
            br#"form-data; name="meta"; filename="a\"; name=file; x=\"rest""#,
            parsed(Some("meta"), Some(r#"a"; name=file; x="rest"#)),
        ),
        (
            br#"form-data; filename="a\"; name=\"file\"; x=y"; name=meta"#,
            parsed(Some("meta"), Some(r#"a"; name="file"; x=y"#)),
        ),
        (
            br#"form-data; name="file"; filename="a.txt""#,
            parsed(Some("file"), Some("a.txt")),
        ),
        (
            br#"form-data; filename="a name=b.txt"; name="file""#,
            parsed(Some("file"), Some("a name=b.txt")),
        ),
        (
            br#"form-data; filename="x;name=file;"; name="meta""#,
            parsed(Some("meta"), Some("x;name=file;")),
        ),
        (
            br#"form-data; name="a filename=x"; filename="real.txt""#,
            parsed(Some("a filename=x"), Some("real.txt")),
        ),
        (
            br#"form-data; filename="q\" name=x"; NAME=file"#,
            parsed(Some("file"), Some(r#"q" name=x"#)),
        ),
        // Browsers send `"` as `%22` and a backslash as itself.
        (
            br#"form-data; name="file"; filename="dir\report%22.txt""#,
            parsed(Some("file"), Some(r"dir\report%22.txt")),
        ),
        (
            "form-data; filename=\"\u{fc} name.txt\"; name=\"file\"".as_bytes(),
            parsed(Some("file"), Some("\u{fc} name.txt")),
        ),
        (
            br#"form-data; filename="a.txt""#,
            parsed(None, Some("a.txt")),
        ),
        // httpx doubles backslashes; Go also writes `\"`.
        (
            br#"form-data; name="file"; filename="dir\\""#,
            parsed(Some("file"), Some(r"dir\")),
        ),
        (
            br#"form-data; name="file"; filename="dir\\f""#,
            parsed(Some("file"), Some(r"dir\f")),
        ),
        (
            br#"form-data; name="file"; filename="a\\\"b""#,
            parsed(Some("file"), Some(r#"a\"b"#)),
        ),
    ];
    for (value, expected) in cases {
        let shown = String::from_utf8_lossy(value).into_owned();
        let got = parse(value).unwrap();
        assert_eq!(
            (got.name, got.filename),
            (expected.name, expected.filename),
            "{shown}"
        );
    }
    // Only an escaped backslash in the filename is flagged: it reads as one
    // backslash from httpx or Go but two from raw-backslash clients.
    for (value, flagged) in [
        (&br#"form-data; name="file"; filename="dir\\f""#[..], true),
        (br#"form-data; name="file"; filename="a\\\"b""#, true),
        (br#"form-data; name="a\\b"; filename="f.txt""#, false),
        (
            br#"form-data; name="file"; filename="dir\report.txt""#,
            false,
        ),
        (br#"form-data; name="file"; filename="a\"b""#, false),
    ] {
        let shown = String::from_utf8_lossy(value).into_owned();
        assert_eq!(
            parse(value).unwrap().filename_has_escaped_backslash,
            flagged,
            "{shown}"
        );
    }
    for malformed in [
        &br#"form-data; name="file"; filename="a.txt"#[..],
        br#"form-data; name="file"; filename="a.txt"x"#,
        br#"form-data; name="file"; filename=a.txt""#,
        br#"form-data; filename=a"b; name="file""#,
        b"form-data; name=\"file\"; filename=\"\xff.txt\"",
        // A raw filename ending in a backslash leaves its quote escaped.
        br#"form-data; name="file"; filename="dir\""#,
        br#"form-data; filename="dir\" ; name="file""#,
        // A repeated parameter is ambiguous about which one applies.
        br#"form-data; name=file; filename="a.txt"; filename="b.txt""#,
        br#"form-data; name="meta"; filename="a.txt"; name="file""#,
    ] {
        let shown = String::from_utf8_lossy(malformed).into_owned();
        let error = parse(malformed).unwrap_err();
        assert_eq!(
            error.message, "Invalid multipart Content-Disposition",
            "{shown}"
        );
    }
}

#[tokio::test]
async fn multipart_file_part_with_an_impossible_filename_is_rejected_before_spooling() {
    let filename = "f".repeat(MAX_GUEST_PATH_BYTES + 1);
    let body = multipart_body(&[("file", Some(filename.as_str()), b"content")]);
    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        error.message,
        format!("multipart filename exceeds {MAX_GUEST_PATH_BYTES} bytes")
    );
}

#[tokio::test]
async fn multipart_filename_is_ignored_when_a_path_query_names_the_file() {
    let filename = "f".repeat(MAX_GUEST_PATH_BYTES + 1);
    let body = multipart_body(&[("file", Some(filename.as_str()), b"content")]);
    let mut spool = SpoolFiles::default();
    let uploads = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, false, &mut spool)
        .await
        .unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].filename, None);
}

#[tokio::test]
async fn multipart_parts_are_classified_by_their_real_name_parameter() {
    // Multer reads `name` from inside these quoted filenames; the file part
    // must still be spooled and the `meta` part, which only mentions
    // `name=file` inside its filename, must not be.
    let mut body = Vec::new();
    for disposition in [
        r#"form-data; filename="a name=b.txt"; name="file""#,
        r#"form-data; filename="x;name=file;"; name="meta""#,
    ] {
        body.extend_from_slice(
            format!(
                "--{MULTIPART_BOUNDARY}\r\nContent-Disposition: {disposition}\r\n\r\ncontent\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(format!("--{MULTIPART_BOUNDARY}--\r\n").as_bytes());

    let mut spool = SpoolFiles::default();
    let uploads = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].filename.as_deref(), Some("a name=b.txt"));
}

#[test]
fn multipart_boundary_longer_than_rfc_2046_allows_is_rejected() {
    let boundary = "b".repeat(70);
    assert_eq!(
        multipart_boundary(&format!("multipart/form-data; boundary={boundary}")),
        Some(boundary.as_str())
    );
    assert_eq!(
        multipart_boundary(&format!("multipart/form-data; boundary={boundary}b")),
        None
    );
}

#[tokio::test]
async fn multipart_part_count_is_capped() {
    // Tiny parts cost the parser almost nothing each, so the part cap, not the
    // stream cap, is what stops them.
    let parts = vec![("file", Some("a.txt"), b"".as_slice()); E2B_MULTIPART_PART_LIMIT + 1];
    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads(
        Body::from(multipart_body(&parts)),
        MULTIPART_BOUNDARY,
        true,
        &mut spool,
    )
    .await
    .unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        error.message,
        "multipart uploads are limited to 1000 parts per request"
    );
}

#[tokio::test]
async fn multipart_framing_overhead_beyond_the_parse_buffer_is_accepted() {
    // Each ignored part carries ~4 KiB of headers, so the request's total
    // framing is several times the parse-buffer cap while no single part comes
    // close, and feeding must pause and resume across the body.
    let long_name = format!("note-{}", "x".repeat(4096));
    let mut parts = vec![(long_name.as_str(), None, b"".as_slice()); E2B_MULTIPART_PART_LIMIT - 1];
    parts.push(("file", Some("last.txt"), b"content".as_slice()));
    let body = multipart_body(&parts);
    let frames = body.chunks(64 * 1024).map(<[u8]>::to_vec).collect();

    let mut spool = SpoolFiles::default();
    let uploads =
        spool_multipart_uploads(chunked_body(frames), MULTIPART_BOUNDARY, true, &mut spool)
            .await
            .unwrap();
    assert_eq!(uploads.len(), 1);
    let upload = uploads.into_iter().next().unwrap();
    assert_eq!(upload.filename.as_deref(), Some("last.txt"));
    let (_, data) = collect_spooled_write(&upload.upload, "/last.txt").await;
    assert_eq!(data, b"content");
}

#[tokio::test]
async fn multipart_file_larger_than_the_parse_buffer_streams_in_frames() {
    let frame_len = 64 * 1024;
    let content = (0..3 * E2B_MULTIPART_PARSE_BUFFER_LIMIT_BYTES)
        .map(|index| (index % 251) as u8)
        .collect::<Vec<_>>();
    let body = multipart_body(&[
        (
            "note",
            None,
            &vec![b'n'; 2 * E2B_MULTIPART_PARSE_BUFFER_LIMIT_BYTES],
        ),
        ("file", Some("large.bin"), &content),
    ]);
    let frames = body.chunks(frame_len).map(<[u8]>::to_vec).collect();

    let mut spool = SpoolFiles::default();
    let uploads =
        spool_multipart_uploads(chunked_body(frames), MULTIPART_BOUNDARY, true, &mut spool)
            .await
            .unwrap();
    assert_eq!(uploads.len(), 1);
    let upload = uploads.into_iter().next().unwrap();
    assert_eq!(upload.filename.as_deref(), Some("large.bin"));
    let (_, data) = collect_spooled_write(&upload.upload, "/large.bin").await;
    assert_eq!(data, content);
}

#[tokio::test]
async fn oversized_json_file_write_returns_413_to_a_client_still_sending() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn handler(headers: HeaderMap, body: Body) -> Result<StatusCode, EcwProxyError> {
        read_json_file_write_request(&headers, body).await?;
        Ok(StatusCode::OK)
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let app = axum::Router::new().route("/files", axum::routing::post(handler));
        axum::serve(listener, app).await.unwrap();
    });

    // The client keeps sending far past the cap, with and without a declared
    // length, and must still read the 413 before the server closes the socket.
    let body_len = 16 * E2B_JSON_FILE_WRITE_BODY_LIMIT_BYTES;
    for chunked in [false, true] {
        let framing = if chunked {
            "transfer-encoding: chunked".to_string()
        } else {
            format!("content-length: {body_len}")
        };
        let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
        socket
            .write_all(
                format!(
                    "POST /files HTTP/1.1\r\nhost: data-plane\r\ncontent-type: application/json\r\n{framing}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let (mut reader, mut writer) = socket.into_split();
        let sender = tokio::spawn(async move {
            let chunk = vec![b'x'; 64 * 1024];
            let mut framed = format!("{:x}\r\n", chunk.len()).into_bytes();
            framed.extend_from_slice(&chunk);
            framed.extend_from_slice(b"\r\n");
            for _ in 0..body_len / chunk.len() {
                let frame = if chunked { &framed } else { &chunk };
                if writer.write_all(frame).await.is_err() {
                    return;
                }
            }
        });
        let mut response = Vec::new();
        let mut buf = [0u8; 4096];
        let read_response = async {
            while let Ok(read) = reader.read(&mut buf).await {
                if read == 0 {
                    break;
                }
                response.extend_from_slice(&buf[..read]);
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), read_response)
            .await
            .expect("server must close the connection after the 413");
        sender.await.unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 413 "),
            "chunked={chunked}: {response}"
        );
        assert!(response.contains("use multipart/form-data"), "{response}");
    }
}

#[test]
fn watcher_id_round_trips_root() {
    let watcher_id = encode_e2b_watcher_id("watch-1", "/workspace/src");
    assert_eq!(
        decode_e2b_watcher_id(&watcher_id).unwrap(),
        ("watch-1".to_string(), "/workspace/src".to_string()),
    );
}

#[test]
fn e2b_event_names_are_relative_to_watch_root() {
    assert_eq!(
        e2b_event_name("/workspace/src", "/workspace/src/lib.rs").as_deref(),
        Some("lib.rs")
    );
    assert_eq!(
        e2b_event_name("/workspace/src/", "/workspace/src/nested/mod.rs").as_deref(),
        Some("nested/mod.rs")
    );
    assert_eq!(
        e2b_event_name("/workspace/src", "/workspace/src").as_deref(),
        Some(".")
    );
    assert_eq!(
        e2b_event_name("/workspace/src", "already-relative.rs").as_deref(),
        Some("already-relative.rs")
    );
    assert_eq!(
        e2b_event_name("/workspace/src", "./relative.rs").as_deref(),
        Some("relative.rs")
    );
    assert!(e2b_event_name("/workspace/src", "/workspace/src2/lib.rs").is_none());
}

#[test]
fn e2b_event_from_spaced_filters_outside_root() {
    let event = SpacedFileEvent {
        path: "/workspace/src/lib.rs".to_string(),
        kind: SpacedFileEventKind::Modified as i32,
        observed_at: None,
    };
    let event = e2b_event_from_spaced("/workspace/src", event).unwrap();
    assert_eq!(event.name, "lib.rs");
    assert_eq!(
        E2bEventType::try_from(event.event_type).unwrap(),
        E2bEventType::Write
    );

    let outside = SpacedFileEvent {
        path: "/workspace/src2/lib.rs".to_string(),
        kind: SpacedFileEventKind::Modified as i32,
        observed_at: None,
    };
    assert!(e2b_event_from_spaced("/workspace/src", outside).is_none());
}

#[test]
fn content_length_precheck_rejects_oversized_uploads() {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_LENGTH,
        (E2B_FILE_CONTENT_LIMIT_BYTES + 1)
            .to_string()
            .parse()
            .unwrap(),
    );
    let error = reject_oversized_content_length(
        &headers,
        E2B_FILE_CONTENT_LIMIT_BYTES,
        file_too_large_error,
    )
    .unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn octet_stream_upload_is_spooled_and_written_in_chunks() {
    let sandbox_id = SandboxId::new();
    let mut spool = SpoolFiles::default();
    let upload = spool_body_upload(
        chunked_body(vec![b"hello ".to_vec(), b"world".to_vec()]),
        &mut spool,
    )
    .await
    .unwrap();
    assert_eq!(upload.len(), b"hello world".len());
    let (read_failed, _read_failure) = tokio::sync::oneshot::channel();
    let requests = spooled_write_requests(
        sandbox_id,
        "/tmp/hello.txt".to_string(),
        upload.chunks(),
        Some(GuestUserName::parse("user").unwrap()),
        read_failed,
    )
    .collect::<Vec<_>>()
    .await;

    assert_eq!(requests.len(), 2);
    let open = requests[0]
        .operation
        .as_ref()
        .unwrap()
        .message
        .as_ref()
        .unwrap();
    let spaced_write_request::Message::Open(open) = open else {
        panic!("first request must open the file");
    };
    assert_eq!(open.path, "/tmp/hello.txt");
    assert_eq!(open.user.as_deref(), Some("user"));

    let data = requests[1]
        .operation
        .as_ref()
        .unwrap()
        .message
        .as_ref()
        .unwrap();
    let spaced_write_request::Message::Data(data) = data else {
        panic!("second request must carry upload data");
    };
    assert_eq!(data, b"hello world");
}

#[tokio::test]
async fn in_memory_write_requests_are_replayable() {
    let requests = ReplayableSpacedWrite::new(
        SandboxId::new(),
        "/tmp/replayed.txt".to_string(),
        b"replayed body".to_vec(),
        Some(GuestUserName::parse("user").unwrap()),
    );

    let first = requests
        .stream()
        .map(|request| request.encode_to_vec())
        .collect::<Vec<_>>()
        .await;
    let second = requests
        .stream()
        .map(|request| request.encode_to_vec())
        .collect::<Vec<_>>()
        .await;

    assert_eq!(first, second);
    assert_eq!(first.len(), 2);
}

#[tokio::test]
async fn spool_read_failure_signals_the_transfer_instead_of_ending_the_stream() {
    use futures_util::FutureExt as _;

    let (read_failed, mut read_failure) = tokio::sync::oneshot::channel();
    let mut stream = Box::pin(spooled_write_requests(
        SandboxId::new(),
        "/workspace/a".to_string(),
        stream::iter([
            Ok(b"first chunk".to_vec()),
            Err(std::io::Error::other("injected spool read failure")),
        ]),
        None,
        read_failed,
    ));
    let open = stream.next().await.unwrap();
    assert!(matches!(
        open.operation.unwrap().message.unwrap(),
        spaced_write_request::Message::Open(_)
    ));
    let data = stream.next().await.unwrap();
    let spaced_write_request::Message::Data(data) = data.operation.unwrap().message.unwrap() else {
        panic!("second request must carry data");
    };
    assert_eq!(data, b"first chunk");

    // The failed read neither yields nor ends the stream, and tells the
    // transfer, which drops the call.
    assert!(stream.next().now_or_never().is_none());
    assert_eq!(read_failure.try_recv(), Ok(()));
}

#[test]
fn spooled_write_must_acknowledge_every_staged_byte() {
    check_spooled_write_len(11, 11).unwrap();
    let error = check_spooled_write_len(10, 11).unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    check_spooled_write_len(12, 11).unwrap_err();
}

/// The whole part, as one attempt would stream it.
async fn read_staged(upload: &StagedUpload) -> std::io::Result<Vec<u8>> {
    let chunks = upload.chunks().collect::<Vec<_>>().await;
    Ok(chunks
        .into_iter()
        .collect::<std::io::Result<Vec<_>>>()?
        .concat())
}

#[tokio::test]
async fn staged_parts_leave_no_spool_dir_entries() {
    let dir = tempfile::tempdir().unwrap();
    let parts = (0..64usize)
        .map(|index| {
            let content = vec![u8::try_from(index).unwrap(); 1000 + index];
            (format!("{index}.txt"), content)
        })
        .collect::<Vec<_>>();
    let body = multipart_body(
        &parts
            .iter()
            .map(|(name, content)| ("file", Some(name.as_str()), content.as_slice()))
            .collect::<Vec<_>>(),
    );
    let mut spool = SpoolFiles::in_dir(dir.path().to_path_buf());
    let uploads = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap();
    assert!(spool.has_file());
    // Every part is staged and readable, and none of them has a name.
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    assert_eq!(uploads.len(), parts.len());
    for (upload, (_, content)) in uploads.iter().zip(&parts) {
        assert_eq!(upload.upload.len(), content.len());
        assert_eq!(&read_staged(&upload.upload).await.unwrap(), content);
    }
}

#[tokio::test]
async fn every_write_attempt_streams_the_whole_part_in_write_chunks() {
    let content = (0..E2B_FILE_WRITE_CHUNK_BYTES * 2 + 17)
        .map(|index| u8::try_from(index % 251).unwrap())
        .collect::<Vec<_>>();
    let mut spool = SpoolFiles::default();
    // A small part first, so this one starts mid-file.
    spool_body_upload(chunked_body(vec![b"first".to_vec()]), &mut spool)
        .await
        .unwrap();
    let upload = spool_body_upload(chunked_body(vec![content.clone()]), &mut spool)
        .await
        .unwrap();

    // An attempt abandoned after its first chunk doesn't move the retry.
    let mut abandoned = Box::pin(upload.chunks());
    let first = abandoned.next().await.unwrap().unwrap();
    assert_eq!(first.len(), E2B_FILE_WRITE_CHUNK_BYTES);
    let (_open, chunks) = collect_spooled_write_chunks(&upload, "/workspace/large").await;
    assert_eq!(
        chunks.iter().map(Vec::len).collect::<Vec<_>>(),
        [E2B_FILE_WRITE_CHUNK_BYTES, E2B_FILE_WRITE_CHUNK_BYTES, 17]
    );
    assert_eq!(chunks.concat(), content);
    // The abandoned attempt, resumed, still reads its own position.
    let rest = abandoned.next().await.unwrap().unwrap();
    assert_eq!(
        rest,
        content[E2B_FILE_WRITE_CHUNK_BYTES..2 * E2B_FILE_WRITE_CHUNK_BYTES]
    );
}

#[tokio::test]
async fn staged_part_cut_short_in_the_spool_file_fails_the_read() {
    let mut spool = SpoolFiles::default();
    let mut upload = spool_body_upload(chunked_body(vec![b"hello".to_vec()]), &mut spool)
        .await
        .unwrap();
    // Claims more than the file holds.
    upload.overstate_len(1);
    let chunks = upload.chunks().collect::<Vec<_>>().await;
    let [Ok(first), Err(error)] = chunks.as_slice() else {
        panic!("expected one chunk, then a read error: {chunks:?}");
    };
    assert_eq!(first, b"hello");
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
}

#[tokio::test]
async fn no_part_starts_after_an_unfinished_one() {
    let mut spool = SpoolFiles::default();
    {
        let mut abandoned = spool.create().await.unwrap();
        abandoned.write_chunk(b"partial").await.unwrap();
    }
    // Where the abandoned part's bytes ended isn't known, so nothing is
    // staged after them.
    let error = spool.create().await.unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn a_part_whose_write_failed_never_finishes() {
    let mut spool = SpoolFiles::default();
    // Read-only, so every write fails.
    spool
        .replace_writer(std::fs::File::open("/dev/null").unwrap())
        .await;
    let mut upload = spool.create().await.unwrap();
    // tokio accepts the first chunk and fails its write in the background,
    // then reports that failure, once, on the next write.
    upload.write_chunk(b"first").await.unwrap();
    upload.write_chunk(b"second").await.unwrap_err();
    // tokio has forgotten that failure, so a third write would be accepted;
    // the upload refuses it.
    upload.write_chunk(b"third").await.unwrap_err();
    // The flush now has nothing left to report, so only the upload itself
    // remembers that its bytes never landed.
    let error = upload.finish().await.unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn a_part_whose_write_was_cancelled_never_finishes() {
    use futures_util::FutureExt as _;

    // Nothing reads the pipe, so once its buffer fills, tokio's background
    // write blocks until the read end closes.
    let (pipe_reader, pipe_writer) = std::io::pipe().unwrap();
    let mut spool = SpoolFiles::default();
    spool
        .replace_writer(std::fs::File::from(std::os::fd::OwnedFd::from(pipe_writer)))
        .await;
    let mut upload = spool.create().await.unwrap();
    // More than tokio takes in one poll: it accepts the first piece, then
    // waits on the blocked write, so the write is abandoned partway.
    let chunk = vec![1; 2 * E2B_FILE_WRITE_CHUNK_BYTES];
    assert!(upload.write_chunk(&chunk).now_or_never().is_none());
    // Without the part refusing, this flush would wait on the blocked write.
    let error = tokio::time::timeout(StdDuration::from_secs(5), upload.finish())
        .await
        .expect("finish must refuse a cancelled part without flushing")
        .unwrap_err();
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    // Ends the blocked write, which then fails with a broken pipe.
    drop(pipe_reader);
}

#[tokio::test]
async fn spool_file_is_released_when_a_later_part_fails() {
    let mut body = multipart_body(&[
        ("file", Some("a.txt"), b"a"),
        ("file", Some("b.txt"), b"b"),
        ("file", Some("c.txt"), b"c"),
    ]);
    // Replace the closing delimiter with a part whose header block never ends.
    body.truncate(body.len() - format!("--{MULTIPART_BOUNDARY}--\r\n").len());
    body.extend_from_slice(
        format!("--{MULTIPART_BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"")
            .as_bytes(),
    );
    let mut spool = SpoolFiles::default();
    let file = spool.tracked_file().await;
    spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap_err();
    // The failed request dropped its staged parts; only the guard holds it.
    assert_eq!(file.strong_count(), 1);

    drop(spool);
    assert_eq!(file.strong_count(), 0);
}

#[tokio::test]
async fn spool_file_is_released_when_the_request_is_cancelled() {
    let staged = multipart_body(&[("file", Some("a.txt"), b"a"), ("file", Some("b.txt"), b"b")]);
    // Both parts' headers arrive and the body stalls inside the second
    // part's data, so the first part is staged but the request never finishes.
    let prefix = staged[..staged.len() - format!("--{MULTIPART_BOUNDARY}--\r\n").len()].to_vec();
    let body =
        Body::from_stream(stream::iter([Ok::<_, Infallible>(prefix)]).chain(stream::pending()));
    let mut spool = SpoolFiles::default();
    let file = spool.tracked_file().await;
    let request = tokio::spawn(async move {
        spool_multipart_uploads(body, MULTIPART_BOUNDARY, true, &mut spool).await
    });
    // The guard plus the first staged part.
    for _ in 0..500 {
        if file.strong_count() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(file.strong_count(), 2);

    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(file.strong_count(), 0);
}

#[tokio::test]
async fn embedded_name_file_in_a_filename_does_not_make_a_part_a_file() {
    let body = format!(
        "--{MULTIPART_BOUNDARY}\r\nContent-Disposition: form-data; filename=\"a\\\"; name=file; x=\\\"rest\"; name=\"meta\"\r\n\r\ncontent\r\n--{MULTIPART_BOUNDARY}--\r\n"
    );
    let mut spool = SpoolFiles::default();
    let uploads = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap();
    assert!(uploads.is_empty());
}

#[tokio::test]
async fn spool_read_failure_fails_a_write_that_has_not_finished() {
    let (read_failed, read_failure) = tokio::sync::oneshot::channel();
    read_failed.send(()).unwrap();
    // The call never finishes on its own; only the read failure ends it.
    let write =
        std::future::pending::<Result<tonic::Response<spaced_ops::WriteResponse>, tonic::Status>>();
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fail_on_spool_read_failure(write, read_failure),
    )
    .await
    .expect("a spool read failure must end the write without waiting for the call");
    let Err(EcwRouteAttemptError::Proxy(error)) = outcome else {
        panic!("a spool read failure must fail the write");
    };
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn write_completes_when_the_spool_was_read_to_the_end() {
    let (read_failed, read_failure) = tokio::sync::oneshot::channel::<()>();
    // The stream finished, so its sender is gone.
    drop(read_failed);
    // Pending on its first poll, so the read-failure arm is always polled
    // while the call is still running, whichever order `select!` picks.
    let write = async {
        tokio::task::yield_now().await;
        Ok(tonic::Response::new(spaced_ops::WriteResponse {
            bytes_written: 11,
        }))
    };
    let response = fail_on_spool_read_failure(write, read_failure)
        .await
        .unwrap_or_else(|_| panic!("a complete read must not fail the write"));
    assert_eq!(response.bytes_written, 11);
}

#[tokio::test]
async fn invalid_multipart_filename_is_rejected_before_spooling() {
    // Both pass multipart header parsing and fail only guest-path validation:
    // a tab is a control character httparse allows in header values.
    for (filename, message) in [
        (
            "C:\\Users\\a.txt",
            "windows-style guest paths are not supported for linux sandboxes",
        ),
        ("a\tb.txt", "guest path must be bounded and control-free"),
    ] {
        let body = multipart_body(&[("file", Some(filename), b"content")]);
        let mut spool = SpoolFiles::default();
        let error = spool_multipart_uploads(Body::from(body), MULTIPART_BOUNDARY, true, &mut spool)
            .await
            .unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST, "{filename:?}");
        assert_eq!(error.message, message, "{filename:?}");
        assert!(!spool.has_file(), "{filename:?}");
    }
}

#[tokio::test]
async fn filename_with_an_escaped_backslash_is_rejected_only_when_it_names_the_destination() {
    let header = r#"form-data; name="file"; filename="dir\\f.txt""#;
    let body = || {
        format!(
            "--{MULTIPART_BOUNDARY}\r\nContent-Disposition: {header}\r\n\r\ncontent\r\n--{MULTIPART_BOUNDARY}--\r\n"
        )
    };
    let mut spool = SpoolFiles::default();
    let error = spool_multipart_uploads(Body::from(body()), MULTIPART_BOUNDARY, true, &mut spool)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(
        error.message.contains("one backslash or two"),
        "{}",
        error.message
    );
    assert!(!spool.has_file());

    // With a path query the filename is ignored, so the part is written.
    let mut spool = SpoolFiles::default();
    let uploads =
        spool_multipart_uploads(Body::from(body()), MULTIPART_BOUNDARY, false, &mut spool)
            .await
            .unwrap();
    assert_eq!(uploads.len(), 1);
}

/// Spools a complete multipart body, then sends `epilogue_len` more bytes
/// once the request has parked with nothing left to do.
///
/// Callers pause Tokio's clock. A paused current-thread runtime advances it
/// only when every task is parked and no blocking spool I/O is in flight, so
/// the sleep below returns after the parser has consumed the buffered body
/// through its closing delimiter. The request is then either finished or
/// waiting for body bytes the parser no longer reads.
async fn spool_with_late_epilogue(
    epilogue_len: usize,
    limit_over_multipart: usize,
) -> Result<Vec<MultipartUploadPartE2b>, EcwProxyError> {
    let multipart = multipart_body(&[("file", Some("a.txt"), b"content")]);
    let limit = multipart.len() + limit_over_multipart;
    let (epilogue, epilogue_received) = tokio::sync::oneshot::channel::<Vec<u8>>();
    let frames = stream::once(async { multipart })
        .chain(stream::once(epilogue_received).filter_map(|epilogue| async { epilogue.ok() }))
        .map(Ok::<_, Infallible>);
    let request = tokio::spawn(async move {
        let mut spool = SpoolFiles::default();
        spool_multipart_uploads_with_limit(
            Body::from_stream(frames),
            MULTIPART_BOUNDARY,
            limit,
            true,
            &mut spool,
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    // A request that stopped reading at the closing delimiter has already
    // dropped the body, so this send can fail; its result is then `Ok`.
    if epilogue.send(vec![b'e'; epilogue_len]).is_err() {
        assert!(request.is_finished());
    }
    request.await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn multipart_epilogue_counts_toward_the_whole_body_limit() {
    let error = spool_with_late_epilogue(10, 9).await.unwrap_err();
    assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test(start_paused = true)]
async fn multipart_epilogue_within_the_whole_body_limit_is_accepted() {
    let uploads = spool_with_late_epilogue(10, 10).await.unwrap();
    assert_eq!(uploads.len(), 1);
}

#[tokio::test]
async fn watch_stream_ends_unavailable_when_the_drain_deadline_passes() {
    let limiter = std::sync::Arc::new(crate::state::AttachedStreamLimiter::new(4, 4, 4));
    let permit = limiter
        .try_acquire_label(ECW_FILE_WATCH_STREAM_KIND)
        .expect("stream permit");
    let shutdown_token = CancellationToken::new();
    let interval = tokio::time::interval_at(
        tokio::time::Instant::now() + StdDuration::from_secs(3600),
        StdDuration::from_secs(3600),
    );
    let mut stream = Box::pin(e2b_watch_connect_stream(
        futures_util::stream::pending::<Result<SpacedFileEvent, tonic::Status>>(),
        interval,
        "/tmp".to_string(),
        permit,
        shutdown_token.clone(),
    ));
    let start = stream.next().await.expect("start message").unwrap();
    assert_eq!(
        start,
        ecw_connect::connect_json_message(json!({ "start": {} }), false)
    );
    assert!(
        futures_util::poll!(stream.next()).is_pending(),
        "a live watch keeps running until the deadline"
    );

    shutdown_token.cancel();

    let end = stream.next().await.expect("end-stream message").unwrap();
    assert_eq!(end, ecw_connect::connect_shutdown_end_stream());
    assert!(stream.next().await.is_none());
    drop(stream);
    assert_eq!(limiter.active_total(), 0);
}

/// node-api in front of a restarting sandbox-manager: it answers each of the
/// first `refusals` writes with `refusal`, before reading its body, and every
/// later write with the number of data bytes it received.
struct WriteBackend {
    endpoint: crate::BackendEndpoint,
    writes: Arc<AtomicUsize>,
    received: Arc<std::sync::Mutex<Vec<u64>>>,
}

async fn spawn_write_backend(refusals: usize, refusal: fn() -> tonic::Status) -> WriteBackend {
    spawn_upload_backend(refusals, refusal, None).await
}

/// [`spawn_write_backend`], whose directory creation answers `mkdir_refusal`
/// when given.
async fn spawn_upload_backend(
    refusals: usize,
    refusal: fn() -> tonic::Status,
    mkdir_refusal: Option<fn() -> tonic::Status>,
) -> WriteBackend {
    fn grpc_ok(message: impl prost::Message) -> axum::response::Response {
        let encoded = message.encode_to_vec();
        let mut frame = vec![0u8];
        frame.extend_from_slice(&u32::try_from(encoded.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(&encoded);
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        let frames = stream::iter([
            Ok::<_, Infallible>(http_body::Frame::data(Bytes::from(frame))),
            Ok(http_body::Frame::trailers(trailers)),
        ]);
        axum::response::Response::builder()
            .header(header::CONTENT_TYPE, "application/grpc")
            .body(Body::new(http_body_util::StreamBody::new(frames)))
            .unwrap()
    }
    let writes = Arc::new(AtomicUsize::new(0));
    let received = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (counted, recorded) = (Arc::clone(&writes), Arc::clone(&received));
    let backend = axum::Router::new()
        .route(
            "/space.node.api.v1.WorkerApi/SpacedMkdir",
            axum::routing::post(move || async move {
                match mkdir_refusal {
                    Some(refusal) => refusal().into_http::<Body>(),
                    None => grpc_ok(spaced_ops::MkdirResponse::default()),
                }
            }),
        )
        .route(
            "/space.node.api.v1.WorkerApi/SpacedWrite",
            axum::routing::post(move |body: Body| {
                let write = counted.fetch_add(1, Ordering::SeqCst);
                let recorded = Arc::clone(&recorded);
                async move {
                    if write < refusals {
                        return refusal().into_http::<Body>();
                    }
                    let mut wire = body.collect().await.unwrap().to_bytes();
                    let mut bytes = 0u64;
                    while !wire.is_empty() {
                        let len = u32::from_be_bytes(wire[1..5].try_into().unwrap()) as usize;
                        let message = SpacedWriteRequest::decode(&wire[5..5 + len]).unwrap();
                        if let Some(spaced_write_request::Message::Data(data)) =
                            message.operation.and_then(|operation| operation.message)
                        {
                            bytes += data.len() as u64;
                        }
                        wire = wire.slice(5 + len..);
                    }
                    recorded.lock().unwrap().push(bytes);
                    grpc_ok(spaced_ops::WriteResponse {
                        bytes_written: bytes,
                    })
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = crate::tests::backend_endpoint(&listener.local_addr().unwrap().to_string());
    tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    WriteBackend {
        endpoint,
        writes,
        received,
    }
}

/// The restart drain's refusal, as node-api relays it from sandbox-manager.
fn restart_drain_refusal() -> tonic::Status {
    pplx_space_sbx_mgr_client::restart_retry_on_successor_status(
        "sandbox-manager state changes are draining; retry on successor",
    )
}

fn enter_insecure_internal_rpc_test() -> bool {
    pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        ("SPACE_INTERNAL_TOKEN", Some(std::ffi::OsStr::new("test"))),
    ])
}

/// A sandbox-manager restart refuses a write before dispatching it while its
/// predecessor drains. The data plane holds the whole upload, so it sends it
/// again until the successor accepts it.
#[tokio::test]
async fn a_held_upload_the_restart_drain_refused_is_resent_to_the_successor() {
    if !enter_insecure_internal_rpc_test() {
        return;
    }
    let backend = spawn_write_backend(2, restart_drain_refusal).await;
    let state = crate::tests::test_data_plane_state().await;
    let route = crate::tests::ecw_resolved_route(SandboxId::new(), 1, backend.endpoint.clone());
    let content = vec![7u8; E2B_FILE_WRITE_CHUNK_BYTES + 11];

    spaced_write_bytes(
        &state,
        route,
        "/tmp/held".to_string(),
        content.clone(),
        None,
    )
    .await
    .expect("the successor accepts the resent upload");

    assert_eq!(backend.writes.load(Ordering::SeqCst), 3);
    assert_eq!(
        *backend.received.lock().unwrap(),
        [u64::try_from(content.len()).unwrap()]
    );
}

/// A spooled upload is resent from the start of its part.
#[tokio::test]
async fn a_spooled_upload_the_restart_drain_refused_is_resent_from_its_start() {
    if !enter_insecure_internal_rpc_test() {
        return;
    }
    let backend = spawn_write_backend(1, restart_drain_refusal).await;
    let state = crate::tests::test_data_plane_state().await;
    let route = crate::tests::ecw_resolved_route(SandboxId::new(), 1, backend.endpoint.clone());
    let content = (0..E2B_FILE_WRITE_CHUNK_BYTES * 2 + 5)
        .map(|index| u8::try_from(index % 251).unwrap())
        .collect::<Vec<_>>();
    let mut spool = SpoolFiles::default();
    let upload = spool_body_upload(chunked_body(vec![content.clone()]), &mut spool)
        .await
        .unwrap();

    spaced_write_spooled(&state, route, "/tmp/spooled".to_string(), &upload, None)
        .await
        .expect("the successor accepts the whole resent part");

    assert_eq!(backend.writes.load(Ordering::SeqCst), 2);
    assert_eq!(
        *backend.received.lock().unwrap(),
        [u64::try_from(content.len()).unwrap()]
    );
}

/// Any other refusal may follow a write that ran, so it is answered once.
#[tokio::test]
async fn an_upload_refused_without_the_restart_drain_marker_is_not_resent() {
    if !enter_insecure_internal_rpc_test() {
        return;
    }
    fn interrupted() -> tonic::Status {
        tonic::Status::unavailable("sandbox-manager handoff interrupted an in-flight RPC")
    }
    let backend = spawn_write_backend(usize::MAX, interrupted).await;
    let state = crate::tests::test_data_plane_state().await;
    let route = crate::tests::ecw_resolved_route(SandboxId::new(), 1, backend.endpoint.clone());

    spaced_write_bytes(&state, route, "/tmp/once".to_string(), vec![1, 2, 3], None)
        .await
        .expect_err("an unmarked refusal reaches the caller");

    assert_eq!(backend.writes.load(Ordering::SeqCst), 1);
    assert!(backend.received.lock().unwrap().is_empty());
}

// A read the guest refuses for its path answers 400, as envd answers a read of
// a directory, whether the guest refused the open (a FIFO or socket, which it
// marks) or the first read (a directory, which a guest of any release fails
// only then). Every other refusal keeps its answer: an unmarked open failure
// and a fenced stream read as the sandbox not running.
#[test]
fn a_read_refused_for_its_path_is_a_bad_request() {
    let marked = || {
        let mut status = tonic::Status::failed_precondition("Illegal seek (os error 29)");
        status.metadata_mut().insert(
            pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
            tonic::metadata::MetadataValue::from_static(
                pplx_space_guest_process::status::GUEST_PATH_REFUSED,
            ),
        );
        status
    };
    for error in [
        file_read_open_error(marked()),
        file_read_start_error(marked()),
    ] {
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.message, "Illegal seek (os error 29)");
    }
    let directory = file_read_start_error(tonic::Status::failed_precondition(
        "Is a directory (os error 21)",
    ));
    assert_eq!(directory.status, StatusCode::BAD_REQUEST);
    assert_eq!(directory.message, "Is a directory (os error 21)");

    for unchanged in [
        file_read_open_error(tonic::Status::failed_precondition("sandbox is stopping")),
        file_read_start_error(tonic::Status::aborted(
            "sandbox lifecycle teardown closed the stream",
        )),
    ] {
        assert_eq!(unchanged.status, StatusCode::BAD_GATEWAY);
        assert_eq!(unchanged.message, "Sandbox is not running");
    }
}

// The Windows guest reports a file another of its processes holds open or
// locked on the read's first message, with the code a refused path has. Its
// reason keeps it from reading as a bad request: it answers 409 with the
// guest's reason, which can clear on retry.
#[test]
fn a_read_of_a_file_the_guest_holds_is_a_conflict() {
    let mut in_use = tonic::Status::failed_precondition("guest file is in use");
    in_use.metadata_mut().insert(
        pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            pplx_space_guest_process::status::GUEST_FILE_IN_USE,
        ),
    );
    let error = file_read_start_error(in_use);
    assert_eq!(error.status, StatusCode::CONFLICT);
    assert_eq!(error.message, "guest file is in use");
}

/// A status as the guest sends it for a path it refuses (see
/// `GUEST_PATH_REFUSED`).
fn guest_path_refused(message: &str) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            pplx_space_guest_process::status::GUEST_PATH_REFUSED,
        ),
    );
    status
}

fn directory_refusal() -> tonic::Status {
    guest_path_refused("Is a directory (os error 21)")
}

fn not_a_directory_refusal() -> tonic::Status {
    guest_path_refused("Not a directory (os error 20)")
}

/// The status the guest sends when a parent directory to create exists as a
/// file: its own message, marked as a refused path.
fn parent_is_a_file_refusal() -> tonic::Status {
    guest_path_refused("path exists but is not a directory: /tmp/file")
}

// A write the guest refuses for its path answers 400, as envd answers an
// upload to a directory and as a read of one answers: a directory (EISDIR) or
// a path through a file (ENOTDIR), which the guest marks. Every other refusal
// keeps its answer: an unmarked FAILED_PRECONDITION, which a hop also sends,
// and a hop's "sandbox is stopping" read as the sandbox not running.
#[test]
fn a_write_refused_for_its_path_is_a_bad_request() {
    for message in [
        "Is a directory (os error 21)",
        "Not a directory (os error 20)",
    ] {
        let error = raw_file_write_error(guest_path_refused(message));
        assert_eq!(
            (error.status, error.message.as_str()),
            (StatusCode::BAD_REQUEST, message),
        );
    }

    // A guest from before the marker answered an existing non-directory where
    // it creates a parent directory with this status unmarked, which stays a
    // 502, as does any unmarked FAILED_PRECONDITION.
    for unchanged in [
        raw_file_write_error(tonic::Status::failed_precondition(
            "Is a directory (os error 21)",
        )),
        raw_file_write_error(tonic::Status::failed_precondition(
            "path exists but is not a directory: /tmp/file",
        )),
        raw_file_write_error(tonic::Status::failed_precondition("sandbox is stopping")),
    ] {
        assert_eq!(unchanged.status, StatusCode::BAD_GATEWAY);
        assert_eq!(unchanged.message, "Sandbox is not running");
    }
}

/// An upload to a directory is refused once, with the guest's reason, whether
/// the data plane holds the whole body or stages it.
#[tokio::test]
async fn an_upload_to_a_directory_answers_a_bad_request() {
    if !enter_insecure_internal_rpc_test() {
        return;
    }
    let backend = spawn_write_backend(usize::MAX, directory_refusal).await;
    let state = crate::tests::test_data_plane_state().await;
    let route = crate::tests::ecw_resolved_route(SandboxId::new(), 1, backend.endpoint.clone());

    let held = spaced_write_bytes(&state, route.clone(), "/tmp/dir".to_string(), vec![1], None)
        .await
        .expect_err("the guest refuses a directory");
    assert_eq!(
        (held.status, held.message.as_str()),
        (StatusCode::BAD_REQUEST, "Is a directory (os error 21)"),
    );

    let mut spool = SpoolFiles::default();
    let upload = spool_body_upload(chunked_body(vec![vec![1u8; 16]]), &mut spool)
        .await
        .unwrap();
    let spooled = spaced_write_spooled(&state, route, "/tmp/dir".to_string(), &upload, None)
        .await
        .expect_err("the guest refuses a directory");
    assert_eq!(
        (spooled.status, spooled.message.as_str()),
        (StatusCode::BAD_REQUEST, "Is a directory (os error 21)"),
    );
    assert_eq!(backend.writes.load(Ordering::SeqCst), 2);
}

/// The parent directory call an upload makes first maps its failures as the
/// write does, so a refusal the guest marks there answers 400 without a write.
#[tokio::test]
async fn a_marked_refusal_from_the_parent_directory_call_answers_a_bad_request() {
    if !enter_insecure_internal_rpc_test() {
        return;
    }
    let backend = spawn_upload_backend(0, directory_refusal, Some(not_a_directory_refusal)).await;
    let state = crate::tests::test_data_plane_state().await;
    let route = crate::tests::ecw_resolved_route(SandboxId::new(), 1, backend.endpoint.clone());

    let error = spaced_write_bytes(&state, route, "/tmp/dir/child".to_string(), vec![1], None)
        .await
        .expect_err("the guest refuses the parent directory");

    assert_eq!(
        (error.status, error.message.as_str()),
        (StatusCode::BAD_REQUEST, "Not a directory (os error 20)"),
    );
    assert_eq!(backend.writes.load(Ordering::SeqCst), 0);
}

/// An upload below a path component that is a file is refused where its
/// parent directory is created: the guest's mkdir answers that the path exists
/// but is not a directory. The upload answers 400 with that message and
/// writes nothing.
#[tokio::test]
async fn an_upload_below_a_file_answers_a_bad_request() {
    if !enter_insecure_internal_rpc_test() {
        return;
    }
    let backend = spawn_upload_backend(0, directory_refusal, Some(parent_is_a_file_refusal)).await;
    let state = crate::tests::test_data_plane_state().await;
    let route = crate::tests::ecw_resolved_route(SandboxId::new(), 1, backend.endpoint.clone());

    let error = spaced_write_bytes(&state, route, "/tmp/file/child".to_string(), vec![1], None)
        .await
        .expect_err("the guest refuses the parent directory");

    assert_eq!(
        (error.status, error.message.as_str()),
        (
            StatusCode::BAD_REQUEST,
            "path exists but is not a directory: /tmp/file",
        ),
    );
    assert_eq!(backend.writes.load(Ordering::SeqCst), 0);
}
