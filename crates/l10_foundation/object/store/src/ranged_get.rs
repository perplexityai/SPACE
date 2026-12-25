//! One ranged read of a pinned object, straight into the caller's buffer.
//!
//! The other read paths of this crate fetch a whole object: into memory, to
//! a file, or to a writer.
//! [`S3ObjectStore::get_range_into`] serves the other kind of reader: one
//! that keeps a large immutable object in the store and reads parts of it on
//! demand, many times, for as long as the object is in use. Such a reader
//! owns its buffer, splits one read into several ranges, and runs the ranges
//! side by side; each range is one call here, and the bytes land in the
//! caller's slice without a second copy.
//!
//! Every request is pinned to the entity tag the caller read with
//! [`crate::ObjectStore::head`], so a reader never mixes the bytes of two
//! versions of one key: once the object is overwritten, the next range fails
//! with [`ObjectStoreError::ObjectChanged`]. The call does not rest on the
//! endpoint for that. It takes an answer only when the answer itself says
//! that it is the range that was asked for, of the version that was pinned:
//! status 206, a `Content-Range` with the first and the last byte of the
//! request, and the pinned entity tag.
//!
//! The call spawns no task of its own. The pause between two tries and the
//! copy into the caller's buffer run in the future the caller polls, and
//! dropping that future drops the request. The HTTP client under the call
//! does spawn: a task of its own drives each connection, and the client
//! keeps that task and the connection for later requests. A call polled on a
//! second runtime can reuse such a connection, and while the first runtime
//! does not run its task, that try waits until the attempt timeout ends it.
//! Callers run as many ranges at a time as they want by polling several calls
//! together.

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Instant;

use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::primitives::ByteStreamError;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::Intercept;
use aws_smithy_runtime_api::client::interceptors::context::FinalizerInterceptorContextRef;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::config_bag::ConfigBag;
use tracing::warn;

use crate::attempts::AttemptTarget;
use crate::failure::cause_chain;
use crate::{
    CHUNK_RETRY_BACKOFF, ObjectCredentials, ObjectStoreError, ObjectTarget, S3ObjectStore,
    S3Operation, S3SdkError, classify_get_error,
};

/// HTTP status S3 answers with when an `If-Match` entity tag no longer
/// matches the object.
const PRECONDITION_FAILED: u16 = 412;

/// HTTP status of an answer that holds the range that was asked for. An
/// answer with status 200 holds the object from its first byte.
const PARTIAL_CONTENT: u16 = 206;

/// Keeps the HTTP status of the last answer to one request. The typed output
/// of the SDK does not carry it.
#[derive(Debug)]
struct AnswerStatus(Arc<AtomicU16>);

impl Intercept for AnswerStatus {
    fn name(&self) -> &'static str {
        "pplx-space-object-store-ranged-read-status"
    }

    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let status = context
            .response()
            .map_or(0, |response| response.status().as_u16());
        self.0.store(status, Ordering::Relaxed);
        Ok(())
    }
}

/// Why one try of a ranged read failed.
enum RangeFailure {
    /// The response body failed mid-read: a stall cut, reset, or early EOF.
    Body(ByteStreamError),
    /// Anything else, which a new try cannot fix.
    Fatal(ObjectStoreError),
}

impl S3ObjectStore {
    /// Reads `dst.len()` bytes of the object at `offset` into `dst`.
    ///
    /// `etag` is the entity tag of the object version to read, as
    /// [`crate::ObjectMeta::etag`] gave it. The request carries it as
    /// `If-Match`; if the object has changed since, the call fails with
    /// [`ObjectStoreError::ObjectChanged`] and is not tried again. An `etag`
    /// that names no single version, the empty string or `*`, is refused
    /// with [`ObjectStoreError::Get`] before any request, also when `dst` is
    /// empty.
    ///
    /// `Ok` means that every byte of `dst` was read from that version at
    /// that offset, by what the answer itself says. An answer is taken only
    /// with status 206, with the entity tag `etag`, and with a
    /// `Content-Range` whose first and last byte are those of the request.
    /// An answer with another entity tag is
    /// [`ObjectStoreError::ObjectChanged`]; one with none is
    /// [`ObjectStoreError::MissingField`]; one with another status or
    /// another range is [`ObjectStoreError::Get`]. None of these is tried
    /// again.
    ///
    /// Otherwise an empty `dst` returns at once and sends no request.
    ///
    /// A range that reaches past the end of the object is an error:
    /// [`ObjectStoreError::RangeLengthMismatch`] when the answer advertises
    /// the shorter length, and [`ObjectStoreError::Get`], for its
    /// `Content-Range`, when it advertises none. A range that starts past the
    /// end is [`ObjectStoreError::Get`]. The caller knows the object's size
    /// from `head` and asks only for bytes that exist. What is in `dst`
    /// counts only after `Ok`: after any error, or a dropped call, it holds
    /// unspecified bytes.
    ///
    /// The text of an error names the key and the range that the caller
    /// gave. The text of an error repeats no message, no body and no
    /// `Content-Range` of an answer. For a request that the store refused it
    /// says the HTTP status, the error code and the request id, as
    /// [`crate::StoreFailure`] writes them; [`ObjectStoreError::NotFound`] and
    /// [`ObjectStoreError::ObjectChanged`] leave them out, and the log line of
    /// the refusal has them.
    ///
    /// A response body that fails mid-read is fetched again, up to three
    /// tries in all with a short pause between them, like one chunk of a
    /// ranged download. The SDK has already retried a failed request, and an
    /// endpoint that returns the wrong number of bytes would repeat it, so
    /// neither is tried again here.
    ///
    /// The time of a call has no upper bound of its own. Each request waits
    /// for its response headers under the request timeouts of this store. A
    /// body that stops is cut by stalled-stream protection and counts as one
    /// failed try, but a body that keeps arriving slowly is read to its end.
    /// A caller that needs a deadline puts its own timeout around the call;
    /// dropping the future is safe at any point. A call that is dropped in
    /// the pause before a new try has already reported the failed try to the
    /// attempt observer as one that another try follows.
    pub async fn get_range_into(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
        etag: &str,
        offset: u64,
        dst: &mut [u8],
    ) -> Result<(), ObjectStoreError> {
        // `If-Match: *` matches every version, and a request with an empty
        // tag is not pinned to one.
        if matches!(etag.trim(), "" | "*") {
            return Err(ObjectStoreError::Get(format!(
                "a ranged read of {} needs the entity tag of one version, not {etag:?}",
                target.key,
            )));
        }
        if dst.is_empty() {
            return Ok(());
        }
        let Some(end) = offset.checked_add(dst.len() as u64 - 1) else {
            return Err(ObjectStoreError::Get(format!(
                "a range of {} bytes at offset {offset} of {} ends past the largest offset",
                dst.len(),
                target.key,
            )));
        };
        let range = format!("bytes={offset}-{end}");
        let attempt_target = AttemptTarget {
            bucket: Some(target.bucket.to_string()),
            key: Some(target.key.to_string()),
            range: Some(range.clone()),
            ..AttemptTarget::default()
        };

        let started_at = Instant::now();
        let mut attempt = 1;
        loop {
            let attempt_started_at = Instant::now();
            let error = match self.get_range_once(creds, &target, etag, &range, dst).await {
                Ok(()) => {
                    if attempt > 1 {
                        self.attempts.body_read_recovered(
                            &attempt_target,
                            attempt,
                            started_at.elapsed(),
                        );
                    }
                    return Ok(());
                }
                Err(RangeFailure::Fatal(error)) => return Err(error),
                Err(RangeFailure::Body(error)) => error,
            };
            let backoff = CHUNK_RETRY_BACKOFF.get(attempt as usize - 1);
            self.attempts.body_read_failed(
                &attempt_target,
                attempt,
                backoff.is_some(),
                attempt_started_at.elapsed(),
                &error,
            );
            let Some(backoff) = backoff else {
                return Err(ObjectStoreError::RangeBodyRead {
                    range,
                    message: cause_chain(&error),
                });
            };
            tokio::time::sleep(backoff.mul_f64(rand::random_range(0.5..=1.0))).await;
            attempt += 1;
        }
    }

    /// One request and one read of its body, from the start of `dst`.
    async fn get_range_once(
        &self,
        creds: &ObjectCredentials,
        target: &ObjectTarget<'_>,
        etag: &str,
        range: &str,
        dst: &mut [u8],
    ) -> Result<(), RangeFailure> {
        let started_at = Instant::now();
        let status = Arc::new(AtomicU16::new(0));
        let resp = match self
            .base
            .get_object()
            .bucket(target.bucket)
            .key(target.key)
            .range(range)
            .if_match(etag)
            .customize()
            .interceptor(AnswerStatus(status.clone()))
            .config_override(self.op_config(creds, target, S3Operation::GetObject))
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                let changed = is_precondition_failed(&err);
                let error = classify_get_error(err, target.bucket, target.key);
                warn!(
                    key = target.key,
                    range,
                    elapsed_ms = started_at.elapsed().as_millis(),
                    error = %error,
                    "ranged read failed"
                );
                return Err(RangeFailure::Fatal(if changed {
                    ObjectStoreError::ObjectChanged {
                        key: target.key.to_string(),
                        etag: etag.to_string(),
                    }
                } else {
                    error
                }));
            }
        };

        check_version(
            &resp,
            status.load(Ordering::Relaxed),
            target.key,
            etag,
            range,
        )
        .map_err(RangeFailure::Fatal)?;

        let expected = dst.len();
        let mismatch = |got: usize| {
            RangeFailure::Fatal(ObjectStoreError::RangeLengthMismatch {
                range: range.to_string(),
                got,
                expected: expected as u64,
            })
        };
        // Refuse a wrong advertised length before reading a byte, and never
        // write past the caller's slice.
        if let Some(advertised) = resp.content_length()
            && u64::try_from(advertised).ok() != Some(expected as u64)
        {
            return Err(mismatch(usize::try_from(advertised).unwrap_or(usize::MAX)));
        }
        check_span(&resp, target.key, range).map_err(RangeFailure::Fatal)?;
        let mut body = resp.body;
        let mut filled = 0_usize;
        while let Some(part) = body.try_next().await.map_err(RangeFailure::Body)? {
            let next = filled.saturating_add(part.len());
            let Some(room) = dst.get_mut(filled..next) else {
                return Err(mismatch(next));
            };
            room.copy_from_slice(&part);
            filled = next;
        }
        if filled != expected {
            return Err(mismatch(filled));
        }
        Ok(())
    }
}

/// Whether the answer says of itself that it holds a range of the version
/// with entity tag `etag`. `If-Match` and `Range` ask for that, but an
/// endpoint or a proxy can ignore either header and still answer with
/// success.
fn check_version(
    resp: &GetObjectOutput,
    status: u16,
    key: &str,
    etag: &str,
    range: &str,
) -> Result<(), ObjectStoreError> {
    if status != PARTIAL_CONTENT {
        return Err(ObjectStoreError::Get(format!(
            "range {range} of {key} was answered with status {status}, not {PARTIAL_CONTENT}"
        )));
    }
    match resp.e_tag() {
        None => Err(ObjectStoreError::MissingField("e_tag")),
        Some(answered) if answered != etag => Err(ObjectStoreError::ObjectChanged {
            key: key.to_string(),
            etag: etag.to_string(),
        }),
        Some(_) => Ok(()),
    }
}

/// Whether the answer says of itself that its bytes are those of `range`:
/// `bytes=first-last` was asked for, and `bytes first-last/size` is the
/// `Content-Range` of the answer for it. The error for another
/// `Content-Range` does not repeat the header: it is text of the store.
fn check_span(resp: &GetObjectOutput, key: &str, range: &str) -> Result<(), ObjectStoreError> {
    let asked = range.strip_prefix("bytes=");
    let answered = resp
        .content_range()
        .and_then(|content_range| content_range.strip_prefix("bytes "))
        .and_then(|span| span.split_once('/'))
        .map(|(span, _size)| span);
    if asked.is_none() || answered != asked {
        let found = match resp.content_range() {
            Some(_) => "a Content-Range for other bytes",
            None => "no Content-Range",
        };
        return Err(ObjectStoreError::Get(format!(
            "range {range} of {key} was answered with {found}"
        )));
    }
    Ok(())
}

/// Whether S3 refused the request because the pinned entity tag no longer
/// matches the object.
fn is_precondition_failed(err: &S3SdkError<GetObjectError>) -> bool {
    err.raw_response()
        .is_some_and(|response| response.status().as_u16() == PRECONDITION_FAILED)
}

#[cfg(test)]
mod tests;
