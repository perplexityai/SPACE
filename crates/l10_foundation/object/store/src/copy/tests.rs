use super::*;
use crate::ObjectStore;
use crate::test_support::{Recorder, credentials, every_class, serve, store, target};
use axum::Router;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::IntoResponse;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

#[test]
fn copy_source_keeps_path_separators_and_encodes_digest_colons() {
    assert_eq!(
        copy_source_value(
            "example-template-artifacts",
            "templates/seed/sha256:3c36fb1e/rootfs.ext4.zst",
        ),
        "example-template-artifacts/templates/seed/sha256%3A3c36fb1e/rootfs.ext4.zst",
    );
}

#[test]
fn copy_source_encodes_characters_that_would_break_the_header() {
    // Not shapes a validated TemplateName/ContentHash can produce; the
    // encoder is the boundary that keeps that true even if a caller ever
    // hands over a raw key.
    assert_eq!(
        copy_source_value("bucket", "a b/c?d#e%f"),
        "bucket/a%20b/c%3Fd%23e%25f",
    );
}

/// The whole reason the cutover exists: every size above one part must plan
/// into ranges of at most one part, including sizes that are not a whole
/// number of parts.
#[test]
fn every_multipart_copy_part_stays_within_one_part() {
    let part_size = crate::MULTIPART_PART_SIZE_MIN;
    for size in [
        part_size as u64 + 1,
        20 * 1024 * 1024,
        6 * 1024 * 1024 * 1024,
    ] {
        let ranges = download_chunk_ranges(size, part_size);
        assert!(
            ranges.len() > 1,
            "size={size} planned to {} part(s)",
            ranges.len()
        );
        let mut offset = 0;
        for range in &ranges {
            assert_eq!(range.offset, offset, "size={size} gap or overlap");
            assert!(
                range.length <= part_size as u64,
                "size={size} part {} is {} bytes",
                range.part_number,
                range.length,
            );
            offset += range.length;
        }
        assert_eq!(offset, size, "size={size} parts do not cover the object");
    }
}

#[test]
fn copy_part_size_clamps_at_max_single_copy_bytes() {
    let recorder = Arc::new(Recorder::default());
    let mut s3 = store(
        every_class(Duration::from_secs(2), Duration::from_secs(10)),
        Duration::from_secs(1),
        &recorder,
    );
    s3.multipart_part_size = crate::MULTIPART_PART_SIZE_MAX;
    assert_eq!(s3.copy_part_size() as u64, MAX_SINGLE_COPY_BYTES);
}

#[tokio::test]
async fn copy_errors_retain_their_classification_across_the_multipart_boundary() {
    const SOURCE_ETAG: &str = "\"source-etag-v1\"";

    for failing in [
        S3Operation::CopyObject,
        S3Operation::UploadPartCopy,
        S3Operation::CreateMultipartUpload,
        S3Operation::CompleteMultipartUpload,
    ] {
        let missing_code = match failing {
            S3Operation::CopyObject | S3Operation::UploadPartCopy => "NoSuchKey",
            _ => "NoSuchBucket",
        };
        let mut cases = vec![
            (StatusCode::FORBIDDEN, "AccessDenied"),
            (StatusCode::NOT_FOUND, missing_code),
            (StatusCode::SERVICE_UNAVAILABLE, "SlowDown"),
        ];
        if matches!(
            failing,
            S3Operation::CopyObject | S3Operation::UploadPartCopy
        ) {
            cases.push((StatusCode::PRECONDITION_FAILED, "PreconditionFailed"));
        }
        for (status, code) in cases {
            let failures = Arc::new(AtomicUsize::new(0));
            let aborted = Arc::new(Notify::new());
            let endpoint = serve(copy_error_server(
                failing,
                status,
                code,
                SOURCE_ETAG,
                &failures,
                &aborted,
            ))
            .await;
            let recorder = Arc::new(Recorder::default());
            let mut store = store(
                every_class(Duration::from_secs(2), Duration::from_secs(10)),
                Duration::from_secs(1),
                &recorder,
            );
            // One part is the cutover: a source of exactly one part is a single
            // `CopyObject`, one byte more is a multipart copy.
            let part_size = crate::MULTIPART_PART_SIZE_MIN;
            store.multipart_part_size = part_size;
            store.multipart_concurrency = 1;
            let source = ObjectTarget {
                key: "source",
                ..target(&endpoint)
            };
            let dest = ObjectTarget {
                key: "destination",
                ..target(&endpoint)
            };
            let size = if failing == S3Operation::CopyObject {
                part_size as u64
            } else {
                part_size as u64 + 1
            };
            let source_meta = ObjectMeta {
                size,
                etag: Some(SOURCE_ETAG.to_string()),
            };
            let error = store
                .copy_object(&credentials(), source, dest, &source_meta)
                .await
                .unwrap_err();
            match status {
                StatusCode::FORBIDDEN => assert!(
                    matches!(error, ObjectStoreError::PermissionDenied { .. }),
                    "{failing:?} {code}: {error:?}"
                ),
                StatusCode::NOT_FOUND => {
                    let expected_key = match failing {
                        S3Operation::CopyObject | S3Operation::UploadPartCopy => {
                            "synthetic-bucket/source"
                        }
                        _ => "destination",
                    };
                    assert!(
                        matches!(&error, ObjectStoreError::NotFound { key } if key == expected_key),
                        "{failing:?} {code}: {error:?}"
                    );
                }
                _ => assert!(
                    matches!(
                        error,
                        ObjectStoreError::Copy(_) | ObjectStoreError::Multipart(_)
                    ),
                    "{failing:?} {code}: {error:?}"
                ),
            }
            assert_eq!(
                failures.load(Ordering::SeqCst),
                if status == StatusCode::SERVICE_UNAVAILABLE {
                    3
                } else {
                    1
                }
            );
            if matches!(
                failing,
                S3Operation::UploadPartCopy | S3Operation::CompleteMultipartUpload
            ) {
                tokio::time::timeout(Duration::from_secs(5), aborted.notified())
                    .await
                    .expect("failed multipart copy must abort its upload");
            }
        }
    }
}

fn copy_error_server(
    failing: S3Operation,
    status: StatusCode,
    code: &'static str,
    expected_etag: &'static str,
    failures: &Arc<AtomicUsize>,
    aborted: &Arc<Notify>,
) -> Router {
    let failures = failures.clone();
    let aborted = aborted.clone();
    Router::new().fallback(move |method: Method, uri: Uri, headers: HeaderMap| {
        let failures = failures.clone();
        let aborted = aborted.clone();
        async move {
            let operation = match method {
                Method::PUT if uri.query().is_some_and(|query| query.contains("partNumber=")) => {
                    S3Operation::UploadPartCopy
                }
                Method::PUT => S3Operation::CopyObject,
                Method::POST if uri.query().is_some_and(|query| query.contains("uploads")) => {
                    S3Operation::CreateMultipartUpload
                }
                Method::POST => S3Operation::CompleteMultipartUpload,
                Method::DELETE => {
                    aborted.notify_one();
                    return StatusCode::NO_CONTENT.into_response();
                }
                _ => panic!("unexpected copy request: {method} {uri}"),
            };
            if matches!(
                operation,
                S3Operation::CopyObject | S3Operation::UploadPartCopy
            ) {
                assert_eq!(
                    headers
                        .get("x-amz-copy-source-if-match")
                        .and_then(|value| value.to_str().ok()),
                    Some(expected_etag),
                    "{operation:?} must pin source ETag with x-amz-copy-source-if-match"
                );
            }
            if operation == failing {
                failures.fetch_add(1, Ordering::SeqCst);
                return (
                    status,
                    [("content-type", "application/xml")],
                    format!("<Error><Code>{code}</Code><Message>synthetic copy rejection</Message></Error>"),
                ).into_response();
            }
            let body = match operation {
                S3Operation::CreateMultipartUpload => "<InitiateMultipartUploadResult><UploadId>synthetic-upload</UploadId></InitiateMultipartUploadResult>",
                S3Operation::UploadPartCopy => "<CopyPartResult><ETag>synthetic-etag</ETag></CopyPartResult>",
                _ => panic!("unexpected successful copy request: {operation:?}"),
            };
            (StatusCode::OK, [("content-type", "application/xml")], body).into_response()
        }
    })
}
