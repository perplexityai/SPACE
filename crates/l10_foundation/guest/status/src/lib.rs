//! Stable guest error metadata shared by native guests and API relays.
//!
//! Its own crate, with no dependencies, so the gRPC transport can mark and
//! read these reasons; `pplx-space-guest-process` re-exports it as `status`.

/// gRPC metadata key naming why a call failed where its code alone is
/// ambiguous. Hops relay a status unchanged, so the key reaches the API.
pub const ERROR_REASON_METADATA_KEY: &str = "space-error-reason";

/// [`ERROR_REASON_METADATA_KEY`] value of a RESOURCE_EXHAUSTED that is the
/// sandbox's disk or quota being full (ENOSPC, EDQUOT), as opposed to the
/// admission limits that share the code.
pub const GUEST_STORAGE_FULL: &str = "guest-storage-full";

/// [`ERROR_REASON_METADATA_KEY`] value of a NOT_FOUND that is the guest
/// filesystem reporting the requested path (or a component of it) missing,
/// as opposed to the sandbox or its runtime being unknown to a hop.
pub const GUEST_PATH_NOT_FOUND: &str = "guest-path-not-found";

/// [`ERROR_REASON_METADATA_KEY`] value of a FAILED_PRECONDITION that is the
/// guest filesystem refusing to read the requested path for what it is (a
/// FIFO, a terminal or a socket), as opposed to a hop finding the sandbox
/// unable to take the call.
pub const GUEST_PATH_REFUSED: &str = "guest-path-refused";

/// [`ERROR_REASON_METADATA_KEY`] value of a FAILED_PRECONDITION that is
/// another guest process holding the file open or locked (a Windows sharing
/// or lock violation), which can clear on retry, as opposed to the path
/// itself being refused.
pub const GUEST_FILE_IN_USE: &str = "guest-file-in-use";

/// [`ERROR_REASON_METADATA_KEY`] value of an OUT_OF_RANGE that ends a
/// process output stream whose cursor is past the output the process has
/// written, as opposed to a message too large for a hop to decode.
pub const PROCESS_OUTPUT_CURSOR_AHEAD: &str = "process-output-cursor-ahead";

/// [`ERROR_REASON_METADATA_KEY`] value of a RESOURCE_EXHAUSTED that ends a
/// process output stream whose cursor is before the oldest output the
/// guest still retains, as opposed to a hop's refusal or a transport reset
/// with the same code. [`PROCESS_OUTPUT_FIRST_SEQUENCE_METADATA_KEY`] says
/// where the retained output starts.
pub const PROCESS_OUTPUT_LAGGED: &str = "process-output-lagged";

/// Metadata key, on a [`PROCESS_OUTPUT_LAGGED`] status, of the cursor of
/// the oldest output the guest still retains, in decimal. Absent when the
/// guest no longer holds the process's output at all.
pub const PROCESS_OUTPUT_FIRST_SEQUENCE_METADATA_KEY: &str = "space-process-output-first-sequence";

/// Message of the guest's [`PROCESS_OUTPUT_LAGGED`] status. Guests older
/// than that reason send it untagged, so it identifies their lag status.
pub const PROCESS_OUTPUT_LAGGED_MESSAGE: &str =
    "process output stream fell behind retained output buffer";

/// [`ERROR_REASON_METADATA_KEY`] value of a request refused before any of
/// its work started: an admission limit, or a guest or registry shutting
/// down. This request did nothing, so the caller may retry it, after the
/// retry hint the status carries and with the same operation identity (an
/// earlier attempt may still have run); hops return it as-is rather than
/// retrying it for the caller.
pub const REQUEST_REFUSED: &str = "request-refused";

/// [`ERROR_REASON_METADATA_KEY`] value of a FAILED_PRECONDITION refusing
/// guest work because the sandbox is not running and the request may not
/// wake it: its wake policy does not allow the request's activity, or the
/// sandbox is deleting or failed. Repeating the request cannot help until
/// the caller wakes or replaces the sandbox.
pub const SANDBOX_NOT_RUNNING: &str = "sandbox-not-running";

/// [`ERROR_REASON_METADATA_KEY`] value of a process start that failed
/// because of its `command`: the executable is missing, not executable, or
/// in a format the kernel cannot run.
pub const PROCESS_START_COMMAND: &str = "process-start-command";

/// [`ERROR_REASON_METADATA_KEY`] value of a process start that failed
/// because its working directory is missing or not a directory.
pub const PROCESS_START_CWD: &str = "process-start-cwd";

/// [`ERROR_REASON_METADATA_KEY`] value of a process start that failed
/// because the account it asked to run as does not exist.
pub const PROCESS_START_USER: &str = "process-start-user";

/// [`ERROR_REASON_METADATA_KEY`] value of a FAILED_PRECONDITION answering a
/// repeated start whose process the guest no longer holds: the command may
/// have run, so it is not a start that failed.
pub const PROCESS_REPLAY_EXPIRED: &str = "process-replay-expired";

/// [`ERROR_REASON_METADATA_KEY`] value of a FAILED_PRECONDITION refusing a
/// request that expected another instance of the guest agent. The agent
/// restarted and lost its retry records, so the caller cannot tell from it
/// whether an earlier attempt ran.
pub const INSTANCE_MISMATCH: &str = "instance-mismatch";

/// [`ERROR_REASON_METADATA_KEY`] value of a FAILED_PRECONDITION refusing a
/// start whose confinement the guest cannot apply. Nothing ran.
pub const CONFINEMENT_UNAVAILABLE: &str = "confinement-unavailable";

/// [`ERROR_REASON_METADATA_KEY`] value of an UNAVAILABLE a relay on the way
/// to the guest answers because its own connection to the next hop failed
/// before that hop answered, as opposed to a refusal any hop or the guest
/// made over a working connection. The call may have reached the guest, so
/// the caller retries it only with the same operation identity.
pub const RELAY_TRANSPORT_LOST: &str = "relay-transport-lost";

/// Message of the guest's FAILED_PRECONDITION for a retry whose
/// idempotency record has expired. Shared with the API, which reads it to
/// say why the call was refused: guests send it with no reason metadata.
pub const IDEMPOTENCY_KEY_EXPIRED_MESSAGE: &str = "idempotency_key expired";

/// Message of the guest's FAILED_PRECONDITION for a retry of an operation
/// whose earlier attempt was interrupted, so its effect is unknown. Read by
/// the API as [`IDEMPOTENCY_KEY_EXPIRED_MESSAGE`] is.
pub const OUTCOME_UNKNOWN_MESSAGE: &str = "operation interrupted; outcome unknown";

/// End of the guest's FAILED_PRECONDITION message for a mutation sent with
/// no idempotency key; the operation's name precedes it. Read by the API as
/// [`IDEMPOTENCY_KEY_EXPIRED_MESSAGE`] is.
pub const IDEMPOTENCY_KEY_REQUIRED_MESSAGE_SUFFIX: &str =
    " requires idempotency_key for retry safety";

/// Start of the guest's FAILED_PRECONDITION message for a parent directory
/// that exists as something other than a directory; the path follows it.
/// Read by the API as [`IDEMPOTENCY_KEY_EXPIRED_MESSAGE`] is.
pub const NOT_A_DIRECTORY_MESSAGE_PREFIX: &str = "path exists but is not a directory: ";

/// Message of the guest's FAILED_PRECONDITION for input sent to a process
/// whose stdin was not enabled or is closed. Read by the API as
/// [`IDEMPOTENCY_KEY_EXPIRED_MESSAGE`] is.
pub const PROCESS_STDIN_CLOSED_MESSAGE: &str = "process stdin is not enabled or closed";

/// Message of the guest's FAILED_PRECONDITION for a terminal resize sent to
/// a process without a PTY. Read by the API as
/// [`IDEMPOTENCY_KEY_EXPIRED_MESSAGE`] is.
pub const PROCESS_NOT_PTY_MESSAGE: &str = "process is not pty-backed";
