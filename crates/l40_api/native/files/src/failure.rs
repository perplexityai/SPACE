//! How a failed sandbox call for a Native file operation reaches the client.

use std::{fmt, time::Duration};

use http::StatusCode;
use pplx_space_guest_process::status as guest_status;
use pplx_space_public_api_http::metrics::ErrorReason;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

/// A failed call to the sandbox, as [`file_call_error`] reads it.
pub trait FileCallFailure: fmt::Display {
    /// The HTTP status the failure stands for.
    fn status(&self) -> StatusCode;
    /// The retry hint the failure carries, if any.
    fn retry_after(&self) -> Option<Duration>;
    /// The guest reported the requested path missing.
    fn is_guest_path_not_found(&self) -> bool;
    /// The backend refused the request before doing any of its work.
    fn is_refused_before_start(&self) -> bool;
    /// A statement in the answering server's own database lost a lock race.
    fn is_lock_contention(&self) -> bool;
    /// Sandbox-manager's restart handoff refused the call before dispatch,
    /// so the sandbox never saw it and its successor will serve it again.
    fn is_refused_for_successor(&self) -> bool;
    /// A connection on the way to the sandbox was lost before the sandbox
    /// answered: this service's own, or one a relay reported
    /// ([`pplx_space_common_grpc::RelayTransportLost`]).
    fn is_transport_lost(&self) -> bool {
        false
    }
    /// The sandbox was refused the call because it is at rest and its wake
    /// policy does not let this request wake it, with the state it was in.
    fn sandbox_not_running(&self) -> Option<(SandboxId, SandboxLifecycle)> {
        None
    }
    /// Why the call was refused, when its status says
    /// ([`WorkerFailure::from_status`]).
    fn error_reason(&self) -> Option<ErrorReason> {
        None
    }
}

/// How long a caller waits before sending again a call whose connection to
/// the runtime failed: a new connection is dialed for the next call.
const TRANSPORT_FAILURE_RETRY_AFTER: Duration = Duration::from_secs(1);

/// A worker's gRPC status, read as an HTTP failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerFailure {
    status: StatusCode,
    message: String,
    retry_after: Option<Duration>,
    refused_before_start: bool,
    refused_for_successor: bool,
    guest_path_not_found: bool,
    transport_lost: bool,
    error_reason: Option<ErrorReason>,
}

impl WorkerFailure {
    pub fn from_status(status: &tonic::Status) -> Self {
        if is_guest_storage_full(status) {
            // Retrying cannot succeed until something frees space in the
            // sandbox, so this must not surface as a retryable rate limit.
            return Self {
                status: StatusCode::PRECONDITION_FAILED,
                message: format!("sandbox storage is full: {}", status.message()),
                retry_after: None,
                refused_before_start: false,
                refused_for_successor: false,
                guest_path_not_found: false,
                transport_lost: false,
                error_reason: error_reason(status),
            };
        }
        if is_older_guest_directory_not_empty(status) {
            // The answer a current guest gives the same refusal, message
            // included: the path's state refuses the call, which the caller
            // fixes, so it is not a server fault to retry.
            return Self {
                status: StatusCode::PRECONDITION_FAILED,
                message: status.message().to_owned(),
                retry_after: None,
                refused_before_start: false,
                refused_for_successor: false,
                guest_path_not_found: false,
                transport_lost: false,
                error_reason: error_reason(status),
            };
        }
        if pplx_space_common_grpc::is_client_transport_failure(status) {
            // The client's own connection to the runtime failed before the
            // runtime answered: the runtime could not be reached, which a
            // retry over a new connection can fix. A call that was never sent
            // was refused before it started.
            return Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                message: status.message().to_owned(),
                retry_after: Some(TRANSPORT_FAILURE_RETRY_AFTER),
                refused_before_start: pplx_space_common_grpc::is_client_connect_failure(status),
                refused_for_successor: false,
                guest_path_not_found: false,
                transport_lost: true,
                error_reason: None,
            };
        }
        // The backend's own message, not tonic's `code: …, message: …`
        // rendering, and its retry hint (a refusal made before anything
        // started carries one) as `Retry-After`. A restart-handoff refusal
        // carries none; the successor is seconds away, so a client that
        // still sees one is told to try again as after a failed connection.
        let refused_for_successor =
            pplx_space_sbx_mgr_protocol::is_restart_retry_on_successor(status);
        Self {
            status: http_status_for_grpc_code(status.code()),
            message: status.message().to_owned(),
            retry_after: pplx_space_common_grpc::retry_after(status)
                .map(|try_again| try_again.clamp(Duration::from_secs(1), Duration::from_secs(60)))
                .or(refused_for_successor.then_some(TRANSPORT_FAILURE_RETRY_AFTER)),
            refused_before_start: pplx_space_common_grpc::is_refused_before_start(status),
            refused_for_successor,
            guest_path_not_found: pplx_space_rpc_status_protocol::is_guest_path_not_found(status),
            // A relay toward the guest lost its connection before the guest
            // answered; its retry hint is read above.
            transport_lost: pplx_space_common_grpc::RelayTransportLost::from_status(status)
                .is_some(),
            error_reason: error_reason(status),
        }
    }

    pub fn into_message(self) -> String {
        self.message
    }
}

impl fmt::Display for WorkerFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl FileCallFailure for WorkerFailure {
    fn status(&self) -> StatusCode {
        self.status
    }

    fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    fn is_guest_path_not_found(&self) -> bool {
        self.guest_path_not_found
    }

    fn is_refused_before_start(&self) -> bool {
        self.refused_before_start
    }

    fn is_lock_contention(&self) -> bool {
        false
    }

    fn is_refused_for_successor(&self) -> bool {
        self.refused_for_successor
    }

    fn is_transport_lost(&self) -> bool {
        self.transport_lost
    }

    fn error_reason(&self) -> Option<ErrorReason> {
        self.error_reason
    }
}

/// Whether a guest filesystem call failed because the sandbox's disk or quota
/// is full, as the guest marks it.
fn is_guest_storage_full(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::ResourceExhausted
        && status
            .metadata()
            .get(pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY)
            .and_then(|reason| reason.to_str().ok())
            == Some(pplx_space_guest_process::status::GUEST_STORAGE_FULL)
}

/// What a Linux guest whose errno mapping predates ENOTEMPTY sends, as
/// `Internal`, when a directory that still has entries refuses the call (a
/// rename onto it, or a non-recursive remove): Rust's rendering of the
/// `io::Error` for errno 39, with nothing added. Current guests answer the
/// same refusal as `FailedPrecondition`; guests that are not updated keep
/// this exact text, so it is matched whole, and anything else stays a
/// server error.
const OLDER_GUEST_DIRECTORY_NOT_EMPTY: &str = "Directory not empty (os error 39)";

/// Whether `status` is an older guest's [`OLDER_GUEST_DIRECTORY_NOT_EMPTY`]
/// refusal.
fn is_older_guest_directory_not_empty(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Internal && status.message() == OLDER_GUEST_DIRECTORY_NOT_EMPTY
}

/// Why a sandbox call was refused, from what every guest version sends.
///
/// Reason metadata wins where the guest or a hop set it. Otherwise a guest
/// filesystem refusal is read from its errno: the guest answers an I/O error
/// with the `io::Error` rendering, which ends in ` (os error N)` whatever the
/// guest's libc calls the error, and a FAILED_PRECONDITION with that ending
/// comes only from the guest's errno mapping. The guest's own refusals carry
/// no metadata, so they are read from the fixed messages
/// [`pplx_space_guest_process::status`] shares with the guest. Reason
/// metadata cannot replace these for current guests either: a process start
/// keeps the first reason a status carries, so tagging the errno would hide
/// which request field the start failed on.
fn error_reason(status: &tonic::Status) -> Option<ErrorReason> {
    let marked = status
        .metadata()
        .get(guest_status::ERROR_REASON_METADATA_KEY)
        .and_then(|reason| reason.to_str().ok());
    match (status.code(), marked) {
        (tonic::Code::ResourceExhausted, Some(guest_status::GUEST_STORAGE_FULL)) => {
            return Some(ErrorReason::StorageFull);
        }
        (tonic::Code::FailedPrecondition, Some(guest_status::GUEST_PATH_REFUSED)) => {
            return Some(ErrorReason::PathRefused);
        }
        (tonic::Code::FailedPrecondition, Some(guest_status::GUEST_FILE_IN_USE)) => {
            return Some(ErrorReason::FileInUse);
        }
        (tonic::Code::FailedPrecondition, Some(guest_status::PROCESS_REPLAY_EXPIRED)) => {
            return Some(ErrorReason::ProcessReplayExpired);
        }
        (tonic::Code::Internal, _) if is_older_guest_directory_not_empty(status) => {
            return Some(ErrorReason::NotEmpty);
        }
        (tonic::Code::FailedPrecondition, _) => {}
        _ => return None,
    }
    // The guest's own refusals first: the not-a-directory refusal ends with
    // a path, which may itself end like an `io::Error` rendering.
    let message = status.message();
    match message {
        guest_status::IDEMPOTENCY_KEY_EXPIRED_MESSAGE => Some(ErrorReason::IdempotencyKeyExpired),
        guest_status::OUTCOME_UNKNOWN_MESSAGE => Some(ErrorReason::OutcomeUnknown),
        guest_status::PROCESS_STDIN_CLOSED_MESSAGE => Some(ErrorReason::ProcessInputClosed),
        guest_status::PROCESS_NOT_PTY_MESSAGE => Some(ErrorReason::ProcessNotPty),
        message if message.starts_with(guest_status::NOT_A_DIRECTORY_MESSAGE_PREFIX) => {
            Some(ErrorReason::NotADirectory)
        }
        message if message.ends_with(guest_status::IDEMPOTENCY_KEY_REQUIRED_MESSAGE_SUFFIX) => {
            Some(ErrorReason::IdempotencyKeyRequired)
        }
        message => guest_errno(message).and_then(errno_reason),
    }
}

/// The errno at the end of an `io::Error` rendering, `… (os error N)`.
fn guest_errno(message: &str) -> Option<i32> {
    message
        .strip_suffix(')')?
        .rsplit_once(" (os error ")?
        .1
        .parse()
        .ok()
}

/// The reason for a Linux guest errno its mapping answers as
/// FAILED_PRECONDITION. The numbers are Linux's on every architecture SPACE
/// runs guests on, not the host's `libc` constants, which differ on macOS.
fn errno_reason(errno: i32) -> Option<ErrorReason> {
    match errno {
        8 => Some(ErrorReason::ExecFormat),
        18 => Some(ErrorReason::CrossDevice),
        20 => Some(ErrorReason::NotADirectory),
        21 => Some(ErrorReason::PathIsDirectory),
        39 => Some(ErrorReason::NotEmpty),
        40 => Some(ErrorReason::SymlinkLoop),
        _ => None,
    }
}

fn http_status_for_grpc_code(code: tonic::Code) -> StatusCode {
    match code {
        tonic::Code::Ok => StatusCode::INTERNAL_SERVER_ERROR,
        tonic::Code::Cancelled => StatusCode::REQUEST_TIMEOUT,
        tonic::Code::Unknown => StatusCode::INTERNAL_SERVER_ERROR,
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        tonic::Code::AlreadyExists => StatusCode::CONFLICT,
        tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
        tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        tonic::Code::FailedPrecondition => StatusCode::PRECONDITION_FAILED,
        tonic::Code::Aborted => StatusCode::CONFLICT,
        tonic::Code::OutOfRange => StatusCode::BAD_REQUEST,
        tonic::Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
        tonic::Code::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        tonic::Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        tonic::Code::DataLoss => StatusCode::INTERNAL_SERVER_ERROR,
        tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
    }
}

/// What a Native file operation answers for a failed sandbox call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileCallError {
    pub kind: FileCallErrorKind,
    /// The operation may have taken effect, so the answer must not invite a
    /// retry; see [`unprotected_mutation_error`].
    pub not_retryable: bool,
    /// Why the sandbox refused the call, when its status says.
    pub error_reason: Option<ErrorReason>,
}

/// The public error a failed file call becomes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileCallErrorKind {
    InvalidRequest(String),
    Forbidden(String),
    /// The guest's own missing-path answer, inside a sandbox the caller owns.
    PathNotFound(String),
    NotFound(String),
    Conflict(String),
    /// The sandbox is at rest and this request may not wake it; answered
    /// with the details `createCommand` gives the same refusal.
    SandboxNotRunning {
        sandbox_id: SandboxId,
        lifecycle: SandboxLifecycle,
    },
    FailedPrecondition(String),
    RateLimited {
        message: String,
        retry_after: Option<Duration>,
    },
    Unavailable {
        message: String,
        retry_after: Option<Duration>,
    },
    /// A connection on the way to the sandbox was lost before it answered.
    /// The operation may have taken effect, so mutations retry only with the
    /// same key.
    TransportLost {
        message: String,
        retry_after: Option<Duration>,
    },
    /// The sandbox did not answer within the budget; the operation may still
    /// complete, so mutations retry only with the same key.
    TimedOut {
        retry_after: Option<Duration>,
    },
    /// The sandbox answered with another server error.
    BackendFailed,
    /// A lock race in the answering server's own database, not the sandbox
    /// fleet.
    LockContention,
    Internal,
}

impl From<FileCallErrorKind> for FileCallError {
    fn from(kind: FileCallErrorKind) -> Self {
        Self {
            kind,
            not_retryable: false,
            error_reason: None,
        }
    }
}

/// The public error for a failed sandbox call made after the caller's
/// ownership of the sandbox was checked.
pub fn file_call_error(failure: &impl FileCallFailure) -> FileCallError {
    // A lock race is this service's own database, not the sandbox fleet. The
    // status match below cannot tell it from an out-of-capacity 503, so it
    // would attribute it to the cluster or the node.
    if failure.is_lock_contention() {
        return FileCallErrorKind::LockContention.into();
    }
    if let Some((sandbox_id, lifecycle)) = failure.sandbox_not_running() {
        return FileCallErrorKind::SandboxNotRunning {
            sandbox_id,
            lifecycle,
        }
        .into();
    }
    let retry_after = failure.retry_after();
    let kind = match failure.status() {
        StatusCode::BAD_REQUEST => FileCallErrorKind::InvalidRequest(failure.to_string()),
        StatusCode::FORBIDDEN => FileCallErrorKind::Forbidden(failure.to_string()),
        // Every caller checked ownership before reaching the sandbox, so only
        // the guest's own missing-path answer is told apart from the rest.
        StatusCode::NOT_FOUND if failure.is_guest_path_not_found() => {
            FileCallErrorKind::PathNotFound(failure.to_string())
        }
        StatusCode::NOT_FOUND => FileCallErrorKind::NotFound(failure.to_string()),
        StatusCode::CONFLICT => FileCallErrorKind::Conflict(failure.to_string()),
        StatusCode::PRECONDITION_FAILED => {
            FileCallErrorKind::FailedPrecondition(failure.to_string())
        }
        StatusCode::TOO_MANY_REQUESTS => FileCallErrorKind::RateLimited {
            message: failure.to_string(),
            retry_after,
        },
        StatusCode::SERVICE_UNAVAILABLE if failure.is_transport_lost() => {
            FileCallErrorKind::TransportLost {
                message: failure.to_string(),
                retry_after,
            }
        }
        StatusCode::SERVICE_UNAVAILABLE => FileCallErrorKind::Unavailable {
            message: failure.to_string(),
            retry_after,
        },
        StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => {
            FileCallErrorKind::TimedOut { retry_after }
        }
        status if status.is_server_error() => {
            tracing::warn!(error = %failure, "native file operation failed");
            FileCallErrorKind::BackendFailed
        }
        _ => FileCallErrorKind::Internal,
    };
    FileCallError {
        error_reason: failure.error_reason(),
        ..kind.into()
    }
}

/// For a mutation whose `Idempotency-Key` the sandbox does not see (mkdir,
/// remove, file-change tracking), a failure that may have left the change
/// applied must not invite a blind retry: a repeated remove can delete a file
/// recreated in between. A server error or timeout stays retryable only when
/// the backend said it refused the request before doing anything; a retry
/// hint is not that evidence. A 429, from any layer, is answered before work.
pub fn unprotected_mutation_error(failure: &impl FileCallFailure) -> FileCallError {
    let ambiguous = !failure.is_refused_before_start()
        && (failure.status().is_server_error() || failure.status() == StatusCode::REQUEST_TIMEOUT);
    let mut error = file_call_error(failure);
    error.not_retryable = ambiguous;
    error
}
