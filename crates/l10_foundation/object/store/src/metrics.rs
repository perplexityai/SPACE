use pplx_space_metrics_emit::{counter, metric_vocabulary, tag};

/// The error codes that this crate repeats: in an error, in a log line and
/// as a value of the `error_code` tag. Any other code reads
/// [`OTHER_ERROR_CODE`].
///
/// An error code is text of the store. A store can put a secret of the
/// request there, in a form that looks like a code, and a tag value that the
/// store chooses is a new time series for each value. So a code is repeated
/// only when it is on this list: the codes that this crate decides on, the
/// codes of S3 that tell an operator what failed, and the names this crate
/// gives a failure that has no code. A code is added here by its name.
const ERROR_CODE_TAGS: &[&str] = &[
    // What the crate reads as a missing object, a refused credential, a
    // failed condition or a throttled request.
    "AccessDenied",
    "InvalidAccessKeyId",
    "InvalidClientTokenId",
    "NoSuchBucket",
    "NoSuchKey",
    "PreconditionFailed",
    "RequestLimitExceeded",
    "RequestThrottled",
    "RequestThrottledException",
    "SlowDown",
    "Throttling",
    "ThrottlingException",
    "TooManyRequests",
    "TooManyRequestsError",
    "TooManyRequestsException",
    // Other codes of S3.
    "AccountProblem",
    "AllAccessDisabled",
    "AuthorizationHeaderMalformed",
    "AuthorizationQueryParametersError",
    "BadDigest",
    "ConditionalRequestConflict",
    "EntityTooLarge",
    "EntityTooSmall",
    "ExpiredToken",
    "IncompleteBody",
    "InternalError",
    "InvalidArgument",
    "InvalidBucketName",
    "InvalidBucketState",
    "InvalidDigest",
    "InvalidObjectState",
    "InvalidPart",
    "InvalidPartOrder",
    "InvalidPayer",
    "InvalidRange",
    "InvalidRequest",
    "InvalidSecurity",
    "InvalidStorageClass",
    "InvalidToken",
    "InvalidURI",
    "KMS.DisabledException",
    "KMS.KMSInvalidStateException",
    "KMS.NotFoundException",
    "KeyTooLongError",
    "MalformedXML",
    "MaxMessageLengthExceeded",
    "MetadataTooLarge",
    "MethodNotAllowed",
    "MissingContentLength",
    "MissingSecurityHeader",
    "NoSuchUpload",
    "NoSuchVersion",
    // The SDK gives this code to a HEAD that found nothing.
    "NotFound",
    "NotImplemented",
    "NotSignedUp",
    "ObjectNotInActiveTierError",
    "OperationAborted",
    "PermanentRedirect",
    "RequestTimeTooSkewed",
    "RequestTimeout",
    "ServiceUnavailable",
    "SignatureDoesNotMatch",
    "TemporaryRedirect",
    "TokenRefreshRequired",
    "XAmzContentSHA256Mismatch",
    // A failure with no code of the store.
    "construction",
    "dispatch",
    "http_429",
    "http_4xx",
    "http_503",
    "http_5xx",
    "http_other",
    "timeout",
    "unknown",
];

/// What stands for a code that is not in [`ERROR_CODE_TAGS`].
pub(crate) const OTHER_ERROR_CODE: &str = "other";

/// What is repeated of `code`: the code when it is one of
/// [`ERROR_CODE_TAGS`], and `other` when it is not.
pub(crate) fn error_code_tag(code: &str) -> &'static str {
    ERROR_CODE_TAGS
        .iter()
        .copied()
        .find(|known| *known == code)
        .unwrap_or(OTHER_ERROR_CODE)
}

/// One S3 SDK error observed by the shared object-store client.
///
/// Target bucket/key stays in structured logs, not metric tags, to keep
/// custom metric cardinality bounded. For the same reason the `error_code`
/// tag takes a code only from a fixed list; any other code reads `other`.
pub fn s3_error(operation: &str, error_kind: &str, error_code: &str, http_status: &str) {
    counter(
        "object_store.s3.error",
        1,
        &[
            tag("operation", operation),
            tag("error_kind", error_kind),
            tag("error_code", error_code_tag(error_code)),
            tag("http_status", http_status),
        ],
    );
}

metric_vocabulary!(
    /// Why one S3 request attempt inside the SDK's retry loop failed.
    S3AttemptFailureKind {
        /// Upload stalled-stream protection cut the attempt: the request
        /// body made no progress for the grace period.
        StalledStream => "stalled_stream",
        /// The attempt exceeded the per-attempt timeout, typically while
        /// waiting for a response after the body was sent.
        AttemptTimeout => "attempt_timeout",
        /// The operation-wide deadline expired while this attempt was in
        /// flight.
        OperationTimeout => "operation_timeout",
        /// Transport failure: connect error or timeout, refused or reset
        /// connection, or a connection the peer closed before the response
        /// completed (such as a reused keep-alive connection the server had
        /// already closed).
        Io => "io",
        /// The endpoint answered with a non-throttling 5xx status.
        Http5xx => "http_5xx",
        /// The endpoint throttled the request (429, 503, or an S3
        /// throttling error code).
        Throttled => "throttled",
        /// The endpoint answered with a non-throttling 4xx status.
        Http4xx => "http_4xx",
        /// Anything else, such as an unreadable response body.
        Other => "other",
    }
);

/// One failed S3 request attempt that is part of a retry sequence: either
/// the SDK retries after it (`will_retry:true`), or it is the last attempt
/// of an operation that already retried (`will_retry:false`).
///
/// A first attempt that fails and ends the operation is not counted here;
/// [`s3_error`] already records that operation failure. Bucket, key, and
/// upload identity stay in the paired WARN log, not in tags.
pub fn s3_attempt_failed(operation: &str, failure_kind: S3AttemptFailureKind, will_retry: bool) {
    counter(
        "object_store.s3.attempt_failed",
        1,
        &[
            tag("operation", operation),
            tag("failure_kind", failure_kind),
            tag("will_retry", if will_retry { "true" } else { "false" }),
        ],
    );
}

#[cfg(test)]
mod tests;
