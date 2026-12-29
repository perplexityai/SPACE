use pplx_space_public_api::routes::{RENAME_FILE, WRITE_FILE, WRITE_FILE_BATCH};

use super::*;

/// The sandbox replays a keyed operation by key alone, and can remember a key
/// after its binding has expired. The key it sees therefore changes with the
/// request, so a reused key's different request never reaches the first
/// request's record, while a retry of the same request keeps its key.
#[test]
fn the_sandbox_key_changes_with_the_request() {
    let fingerprint = |data: &[u8]| {
        let mut digest = RequestDigest::default();
        digest.field(b"/workspace/a").field(data);
        digest.finish().unwrap()
    };
    let key = IdempotencyKey::parse("client-key").unwrap();
    let first = guest_key(WRITE_FILE, &key, &fingerprint(b"first")).unwrap();
    assert_eq!(
        guest_key(WRITE_FILE, &key, &fingerprint(b"first")).unwrap(),
        first
    );
    assert_ne!(first, key);
    for other in [
        guest_key(WRITE_FILE, &key, &fingerprint(b"other")).unwrap(),
        guest_key(WRITE_FILE_BATCH, &key, &fingerprint(b"first")).unwrap(),
        guest_key(RENAME_FILE, &key, &fingerprint(b"first")).unwrap(),
        guest_key(
            WRITE_FILE,
            &IdempotencyKey::parse("other-key").unwrap(),
            &fingerprint(b"first"),
        )
        .unwrap(),
    ] {
        assert_ne!(other, first);
    }
}

/// Each Native `files:` route is exactly one [`FileOperation`], named by its
/// action.
// A retry of a write may reach a server of another version, which must
// compute the fingerprint the first one bound the key to: a write without
// `mode` keeps the digest it had before the field existed (pinned here, as
// that algorithm computes it), and `mode` is part of the request.
#[test]
fn a_write_without_mode_keeps_its_fingerprint() {
    let user = GuestUserName::parse("sandbox").unwrap();
    let chunks = [b"he".to_vec(), b"llo".to_vec()];
    let fingerprint =
        |mode| write_fingerprint("/workspace/a", false, true, Some(&user), mode, &chunks).unwrap();
    assert_eq!(
        fingerprint(None).as_str(),
        "f92bf89827b1fba271950c17bdd2da365633f3cb9e1e53b07c3aad44f261669f"
    );
    assert_ne!(fingerprint(Some(0o600)), fingerprint(None));
    assert_ne!(fingerprint(Some(0o600)), fingerprint(Some(0o644)));
}

#[test]
fn every_files_route_is_one_operation() {
    let mut routes: Vec<&str> = pplx_space_public_api::routes::NATIVE_V1_OPERATIONS
        .iter()
        .map(|route| route.path())
        .filter(|path| path.contains("/files:"))
        .collect();
    routes.sort_unstable();
    let mut operations: Vec<&str> = FileOperation::ALL
        .iter()
        .map(|operation| {
            let path = operation.route().path();
            assert!(
                path.ends_with(&format!("/files:{operation}")),
                "{operation} is {path}"
            );
            path
        })
        .collect();
    operations.sort_unstable();
    assert_eq!(operations, routes);
}

/// A status the client made because its connection failed, with `error` as
/// its source, as tonic makes one.
fn client_transport_status(
    mut status: tonic::Status,
    error: impl std::error::Error + Send + Sync + 'static,
) -> tonic::Status {
    status.set_source(std::sync::Arc::new(error));
    status
}

#[test]
fn a_runtime_the_connection_to_failed_is_answered_as_unreachable_and_retryable() {
    use http::StatusCode;

    // The connection failed with the call on it: the runtime may have
    // received it.
    let broke = WorkerFailure::from_status(&client_transport_status(
        tonic::Status::unknown("transport error"),
        std::io::Error::from(std::io::ErrorKind::ConnectionReset),
    ));
    assert_eq!(broke.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(broke.retry_after(), Some(std::time::Duration::from_secs(1)));
    assert!(!broke.is_refused_before_start());
    assert!(matches!(
        file_call_error(&broke).kind,
        FileCallErrorKind::TransportLost { .. }
    ));
    // Not unprotected-mutation retryable: it may have taken effect.
    assert!(unprotected_mutation_error(&broke).not_retryable);

    // No connection was opened, so the call was never sent.
    let not_sent = WorkerFailure::from_status(&client_transport_status(
        tonic::Status::unavailable("tcp connect error"),
        std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
    ));
    assert_eq!(not_sent.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(not_sent.is_refused_before_start());
    assert!(!unprotected_mutation_error(&not_sent).not_retryable);

    // The same code and words from the runtime itself are its own answer.
    let answered = WorkerFailure::from_status(&tonic::Status::unknown("transport error"));
    assert_eq!(answered.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
fn an_older_guests_directory_not_empty_is_answered_as_a_current_guest_answers_it() {
    use http::StatusCode;

    let message = "Directory not empty (os error 39)";
    let current = WorkerFailure::from_status(&tonic::Status::failed_precondition(message));
    let older = WorkerFailure::from_status(&tonic::Status::internal(message));
    assert_eq!(older.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(older, current);
    assert_eq!(file_call_error(&older), file_call_error(&current));
    assert_eq!(
        unprotected_mutation_error(&older),
        unprotected_mutation_error(&current)
    );

    // Only that exact refusal: another errno, other words around it, or
    // another code keep the server error they answer today.
    for other in [
        tonic::Status::internal("Device or resource busy (os error 16)"),
        tonic::Status::internal("rename failed: Directory not empty (os error 39)"),
        tonic::Status::unknown(message),
        tonic::Status::data_loss(message),
    ] {
        assert_eq!(
            WorkerFailure::from_status(&other).status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "{other:?}"
        );
    }
}

/// The reason a sandbox refusal reaches the Native error with, from what
/// guests of every version send: reason metadata, the errno ending an
/// `io::Error` rendering, and the guest's fixed refusal messages. Anything
/// else names none, and the response reports `other`.
#[test]
fn a_sandbox_refusal_names_its_reason() {
    use pplx_space_guest_process::status as guest;
    use pplx_space_public_api_http::PublicApiError;
    use pplx_space_public_api_http::metrics::ErrorReason;

    fn failed_precondition(message: impl Into<String>) -> tonic::Status {
        tonic::Status::failed_precondition(message)
    }

    // The guest answers an I/O error with the `io::Error` rendering. The
    // numbers are Linux errnos; only the `(os error N)` ending is read, so
    // the host's own wording for the number does not matter.
    let errno = |errno: i32| std::io::Error::from_raw_os_error(errno).to_string();
    let marked = |code: tonic::Code, reason: &'static str| {
        let mut status = tonic::Status::new(code, "synthetic refusal");
        status.metadata_mut().insert(
            guest::ERROR_REASON_METADATA_KEY,
            tonic::metadata::MetadataValue::from_static(reason),
        );
        status
    };
    let cases = [
        (
            failed_precondition(errno(21)),
            Some(ErrorReason::PathIsDirectory),
        ),
        (
            failed_precondition(errno(20)),
            Some(ErrorReason::NotADirectory),
        ),
        (
            failed_precondition(format!(
                "{}/synthetic/file",
                guest::NOT_A_DIRECTORY_MESSAGE_PREFIX
            )),
            Some(ErrorReason::NotADirectory),
        ),
        // A path that itself ends like an errno rendering stays the
        // guest's not-a-directory refusal.
        (
            failed_precondition(format!(
                "{}/synthetic/file (os error 21)",
                guest::NOT_A_DIRECTORY_MESSAGE_PREFIX
            )),
            Some(ErrorReason::NotADirectory),
        ),
        (failed_precondition(errno(39)), Some(ErrorReason::NotEmpty)),
        // What a guest whose errno mapping predates ENOTEMPTY sends.
        (
            tonic::Status::internal("Directory not empty (os error 39)"),
            Some(ErrorReason::NotEmpty),
        ),
        (
            failed_precondition(errno(18)),
            Some(ErrorReason::CrossDevice),
        ),
        (
            failed_precondition(errno(40)),
            Some(ErrorReason::SymlinkLoop),
        ),
        (failed_precondition(errno(8)), Some(ErrorReason::ExecFormat)),
        (
            marked(tonic::Code::FailedPrecondition, guest::GUEST_PATH_REFUSED),
            Some(ErrorReason::PathRefused),
        ),
        (
            marked(tonic::Code::FailedPrecondition, guest::GUEST_FILE_IN_USE),
            Some(ErrorReason::FileInUse),
        ),
        (
            marked(tonic::Code::ResourceExhausted, guest::GUEST_STORAGE_FULL),
            Some(ErrorReason::StorageFull),
        ),
        (
            failed_precondition(guest::IDEMPOTENCY_KEY_EXPIRED_MESSAGE),
            Some(ErrorReason::IdempotencyKeyExpired),
        ),
        (
            failed_precondition(format!(
                "write_batch{}",
                guest::IDEMPOTENCY_KEY_REQUIRED_MESSAGE_SUFFIX
            )),
            Some(ErrorReason::IdempotencyKeyRequired),
        ),
        (
            failed_precondition(guest::OUTCOME_UNKNOWN_MESSAGE),
            Some(ErrorReason::OutcomeUnknown),
        ),
        (
            failed_precondition(guest::PROCESS_STDIN_CLOSED_MESSAGE),
            Some(ErrorReason::ProcessInputClosed),
        ),
        (
            failed_precondition(guest::PROCESS_NOT_PTY_MESSAGE),
            Some(ErrorReason::ProcessNotPty),
        ),
        (
            marked(
                tonic::Code::FailedPrecondition,
                guest::PROCESS_REPLAY_EXPIRED,
            ),
            Some(ErrorReason::ProcessReplayExpired),
        ),
        // A hop's own refusal, another errno, an errno under another code,
        // and an admission limit sharing storage-full's code name none.
        (failed_precondition("guest_not_ready"), None),
        (failed_precondition(errno(16)), None),
        (tonic::Status::internal(errno(21)), None),
        (tonic::Status::not_found(errno(2)), None),
        (tonic::Status::resource_exhausted("too many requests"), None),
    ];

    for (status, expected) in cases {
        let failure = WorkerFailure::from_status(&status);
        assert_eq!(
            PublicApiError::from(file_call_error(&failure)).error_reason(),
            expected,
            "{status:?}"
        );
    }
}

/// A relay toward the guest whose own connection failed before the guest
/// answered says so, and the client is answered as for a connection this
/// service lost: a retryable 503 counted as the node's transport, with a
/// retry hint.
#[tokio::test]
async fn a_connection_a_relay_lost_is_answered_as_a_retryable_transport_failure() {
    use http::StatusCode;
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorEnvelope};
    use pplx_space_public_api_http::PublicApiError;
    use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};

    let lost = WorkerFailure::from_status(
        &pplx_space_common_grpc::RelayTransportLost.into_status("connection lost"),
    );
    assert_eq!(lost.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(lost.is_transport_lost());
    assert!(!lost.is_refused_before_start());
    // A mutation the sandbox replays by key is retried with that key.
    assert!(!file_call_error(&lost).not_retryable);
    // One it cannot replay may have taken effect.
    assert!(unprotected_mutation_error(&lost).not_retryable);

    let public = PublicApiError::from(file_call_error(&lost));
    assert_eq!(
        public.classification(),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            ResponseOrigin::Node,
            ResponseKind::BackendTransport
        )
    );
    let response = axum::response::IntoResponse::into_response(public);
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers().get(http::header::RETRY_AFTER).unwrap(),
        "1"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).unwrap();
    assert_eq!(envelope.code, PublicErrorCode::ServiceUnavailable);
    assert!(envelope.retryable);

    // An unmarked `Unavailable` is the answering server's own refusal.
    let refused = WorkerFailure::from_status(&tonic::Status::unavailable("connection lost"));
    assert!(!refused.is_transport_lost());
    assert!(matches!(
        file_call_error(&refused).kind,
        FileCallErrorKind::Unavailable { .. }
    ));
}
