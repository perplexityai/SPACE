use std::time::Duration;

use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Status};

pub const RETRY_AFTER_MS_METADATA: &str = "x-space-retry-after-ms";
const NODE_API_ERROR_METADATA: &str = "space-node-api-error";
const UDS_PER_SANDBOX_LIMIT_EXCEEDED: &str = "uds_per_sandbox_limit_exceeded";

/// A guest application listener refused TCP establishment. This is not a
/// platform transport failure and must not invalidate runtime routing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GuestServiceUnavailable;

const GUEST_SERVICE_ERROR_METADATA: &str = "space-guest-service-error";
const GUEST_CONNECTION_REFUSED: &str = "connection_refused";

impl GuestServiceUnavailable {
    pub fn from_status(status: &Status) -> Option<Self> {
        (status.code() == Code::FailedPrecondition
            && status
                .metadata()
                .get(GUEST_SERVICE_ERROR_METADATA)
                .and_then(|value| value.to_str().ok())
                == Some(GUEST_CONNECTION_REFUSED))
        .then_some(Self)
    }

    pub fn into_status(self) -> Status {
        let mut status = Status::failed_precondition("Sandbox service is not reachable");
        status.metadata_mut().insert(
            GUEST_SERVICE_ERROR_METADATA,
            MetadataValue::from_static(GUEST_CONNECTION_REFUSED),
        );
        status
    }
}

/// An UNAVAILABLE its server answers by design while a dependency it owns is
/// still being prepared, which the caller retries shortly and expects to
/// succeed. The gRPC trace layers log it at debug rather than as a failed
/// call. Its caller still handles it as UNAVAILABLE: the marker changes no
/// retry decision. Only the server that refuses sets the marker. spaced-host
/// removes it with [`Self::strip`] from every status it relays from a guest or
/// from host control; a hop that forwards a status unchanged, such as
/// sandbox-manager forwarding the node credential agent's answer to the
/// gateway, keeps it. A marker on any other code is ignored, so it cannot
/// quiet a platform failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryableNotReady;

const RETRY_CLASS_METADATA: &str = "space-retry-class";
const RETRY_CLASS_NOT_READY: &str = "not_ready";

impl RetryableNotReady {
    pub fn from_status(status: &Status) -> Option<Self> {
        (status.code() == Code::Unavailable
            && status
                .metadata()
                .get(RETRY_CLASS_METADATA)
                .and_then(|value| value.to_str().ok())
                == Some(RETRY_CLASS_NOT_READY))
        .then_some(Self)
    }

    pub fn mark(self, mut status: Status) -> Status {
        status.metadata_mut().insert(
            RETRY_CLASS_METADATA,
            MetadataValue::from_static(RETRY_CLASS_NOT_READY),
        );
        status
    }

    /// Remove the marker from a status this hop relays rather than refuses.
    pub fn strip(mut status: Status) -> Status {
        status.metadata_mut().remove(RETRY_CLASS_METADATA);
        status
    }
}

/// A relay on the way to the guest lost its own connection to the next hop
/// before that hop answered ([`pplx_space_guest_status::RELAY_TRANSPORT_LOST`]).
/// The status the relay's client made for that loss carries its transport
/// error only as a local source, which does not cross the wire: relayed as
/// it is, it reaches the API as a bare `Internal` or `Unknown`, which reads
/// as the server's own fault. The relay answers it with [`Self::into_status`]
/// instead, and hops after it relay that unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RelayTransportLost;

// The relay drops the failed connection; the next call dials a new one.
const RELAY_TRANSPORT_LOST_RETRY_AFTER: Duration = Duration::from_secs(1);

impl RelayTransportLost {
    pub fn from_status(status: &Status) -> Option<Self> {
        (status.code() == Code::Unavailable
            && status
                .metadata()
                .get(pplx_space_guest_status::ERROR_REASON_METADATA_KEY)
                .and_then(|value| value.to_str().ok())
                == Some(pplx_space_guest_status::RELAY_TRANSPORT_LOST))
        .then_some(Self)
    }

    /// UNAVAILABLE, marked, with a retry hint. Not a refusal made before the
    /// call started: the next hop may have received it.
    pub fn into_status(self, message: impl Into<String>) -> Status {
        let mut status = Status::unavailable(message.into());
        status.metadata_mut().insert(
            pplx_space_guest_status::ERROR_REASON_METADATA_KEY,
            MetadataValue::from_static(pplx_space_guest_status::RELAY_TRANSPORT_LOST),
        );
        with_retry_after(status, RELAY_TRANSPORT_LOST_RETRY_AFTER)
    }
}

/// Classify only errors from a TCP connect to an authenticated guest endpoint.
/// Internal RPC socket errors must never pass through this boundary.
pub fn guest_service_connect_status(error: &std::io::Error) -> Status {
    if error.kind() == std::io::ErrorKind::ConnectionRefused {
        GuestServiceUnavailable.into_status()
    } else {
        Status::unavailable(format!("service port ingress connect failed: {error}"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RateLimited {
    pub try_again: Option<Duration>,
}

impl RateLimited {
    pub fn from_status(status: &Status) -> Option<Self> {
        if status.code() != Code::ResourceExhausted {
            return None;
        }
        Some(Self {
            try_again: retry_after_from_metadata(status.metadata())
                .or_else(|| retry_after_from_message(status.message())),
        })
    }
}

pub fn rate_limited_status(message: impl Into<String>, try_again: Option<Duration>) -> Status {
    let status = Status::resource_exhausted(message.into());
    match try_again {
        Some(try_again) => with_retry_after(status, try_again),
        None => status,
    }
}

/// Attach a retry hint to any `Status` via [`RETRY_AFTER_MS_METADATA`]. The
/// refusing server knows when its precondition will next be satisfiable
/// (for example the end of a quiescence window); a reconciling client that
/// reads it with [`retry_after`] can back the item off exactly that long
/// instead of applying its flat defer back-off to every refusal.
pub fn with_retry_after(mut status: Status, try_again: Duration) -> Status {
    if let Ok(value) = MetadataValue::try_from(try_again.as_millis().to_string()) {
        status.metadata_mut().insert(RETRY_AFTER_MS_METADATA, value);
    }
    status
}

/// Mark `status` as a request refused before any of its work started (see
/// [`pplx_space_guest_status::REQUEST_REFUSED`]), with a retry hint.
/// Hops relay it unchanged and do not retry it; the public surfaces answer it
/// as retryable, with `Retry-After`.
pub fn refused_before_start(mut status: Status, try_again: Duration) -> Status {
    status.metadata_mut().insert(
        pplx_space_guest_status::ERROR_REASON_METADATA_KEY,
        MetadataValue::from_static(pplx_space_guest_status::REQUEST_REFUSED),
    );
    with_retry_after(status, try_again)
}

/// Whether `status` was marked by [`refused_before_start`].
pub fn is_refused_before_start(status: &Status) -> bool {
    status
        .metadata()
        .get(pplx_space_guest_status::ERROR_REASON_METADATA_KEY)
        .and_then(|value| value.to_str().ok())
        == Some(pplx_space_guest_status::REQUEST_REFUSED)
}

/// The retry hint carried by [`RETRY_AFTER_MS_METADATA`], if the server set
/// one (see [`with_retry_after`]). Metadata only: the message-text fallback
/// exists solely for the rate-limit status.
pub fn retry_after(status: &Status) -> Option<Duration> {
    retry_after_from_metadata(status.metadata())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UdsPerSandboxLimitExceeded;

impl UdsPerSandboxLimitExceeded {
    pub fn from_metadata(metadata: &MetadataMap) -> Option<Self> {
        uds_per_sandbox_limit_exceeded_from_metadata(metadata).then_some(Self)
    }

    pub fn from_status(status: &Status) -> Option<Self> {
        if status.code() != Code::ResourceExhausted {
            return None;
        }
        Self::from_metadata(status.metadata())
    }
}

/// The node API refuses the call before it reaches the guest, so it is also a
/// [`refused_before_start`] refusal.
pub fn uds_per_sandbox_limit_exceeded_status(message: impl Into<String>) -> Status {
    let mut status = refused_before_start(
        Status::resource_exhausted(message.into()),
        UDS_PER_SANDBOX_RETRY_AFTER,
    );
    status.metadata_mut().insert(
        NODE_API_ERROR_METADATA,
        MetadataValue::from_static(UDS_PER_SANDBOX_LIMIT_EXCEEDED),
    );
    status
}

// A slot frees when one of the sandbox's other calls ends.
const UDS_PER_SANDBOX_RETRY_AFTER: Duration = Duration::from_secs(1);

fn retry_after_from_metadata(metadata: &MetadataMap) -> Option<Duration> {
    let millis = metadata
        .get(RETRY_AFTER_MS_METADATA)?
        .to_str()
        .ok()?
        .parse::<u64>()
        .ok()?;
    Some(Duration::from_millis(millis))
}

fn retry_after_from_message(message: &str) -> Option<Duration> {
    let marker = "retry_after_ms=";
    let start = message.find(marker)? + marker.len();
    let digits: String = message
        .get(start..)?
        .chars()
        .take_while(|ch| ch.is_ascii_digit())
        .collect();
    if digits.is_empty() {
        return None;
    }
    Some(Duration::from_millis(digits.parse().ok()?))
}

fn uds_per_sandbox_limit_exceeded_from_metadata(metadata: &MetadataMap) -> bool {
    metadata
        .get(NODE_API_ERROR_METADATA)
        .and_then(|value| value.to_str().ok())
        == Some(UDS_PER_SANDBOX_LIMIT_EXCEEDED)
}

#[cfg(test)]
mod tests;
