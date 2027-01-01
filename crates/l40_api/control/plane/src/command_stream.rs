//! Lets `POST /v1/sandboxes/{sandbox_id}/commands` answer with the new
//! command's event stream, so a client creates and attaches in one round trip.
//!
//! The API opens the same data-plane events stream a client would, with the
//! session token it just minted, and relays the bytes unchanged. Guarded
//! streams require HTTPS and never fall back to a bearer handle. For ordinary
//! commands, a failure returns the JSON handle: the client then attaches
//! itself, exactly as in the two-request flow. A command whose route is not
//! ready within a moment, as on a sandbox being woken, is one: its handle
//! comes back at once instead of after a wait the client's attach repeats.

use std::time::Duration;

use axum::{
    body::{Body, Bytes},
    http::{HeaderValue, StatusCode, Uri, header},
    response::Response,
};

use futures_util::StreamExt;
use http_body_util::BodyExt;
use pplx_space_public_api::{PublicCommand, data_plane_session_events_path};
use tokio_util::sync::CancellationToken;

pub const DATA_PLANE_INTERNAL_URL_ENV: &str = "SPACE_DATA_PLANE_INTERNAL_URL";

/// Event name and frame `type` of the first frame, which carries the command
/// handle. Tagged like every data-plane frame so clients that dispatch on
/// `type` skip it as unknown. It has no `id`, so `Last-Event-ID` resumption on
/// the events endpoint is unaffected.
pub const COMMAND_EVENT: &str = "command";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
// The data plane answers once the process has started. Past this, the client
// is better served by the handle and its own attach than by a stalled request.
const OPEN_TIMEOUT: Duration = Duration::from_secs(30);
const PREFER: header::HeaderName = header::HeaderName::from_static("prefer");
/// How long the data plane may wait for the command's route before
/// answering that it is not ready, asked for with `Prefer: wait` (RFC 7240).
/// A sandbox with a route resolves well inside it. One without, being woken,
/// placed or restored, or stuck, is better served by the handle now and the
/// client's own attach, which waits for the route and says why it is not
/// ready, than by this request waiting first: the two waits would add up.
const ROUTE_WAIT_SECS: u64 = 2;

#[derive(Debug, thiserror::Error)]
#[error(
    "{DATA_PLANE_INTERNAL_URL_ENV} requires an HTTP or HTTPS origin without path or query: {0:?}"
)]
pub struct CommandStreamConfigError(String);

#[derive(Debug, thiserror::Error)]
enum OpenError {
    #[error("command has no attach token")]
    NoAttach,
    #[error("invalid data-plane request: {0}")]
    Request(#[from] axum::http::Error),
    #[error("data-plane request failed: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("guarded commands require HTTPS")]
    Insecure,
    #[error("data-plane stream did not open within {OPEN_TIMEOUT:?}")]
    Timeout,
    #[error("data-plane stream answered {status} ({content_type:?})")]
    Rejected {
        status: StatusCode,
        content_type: Option<HeaderValue>,
    },
    #[error("failed to serialize command: {0}")]
    Serialize(#[from] serde_json::Error),
}

/// Relays command event streams from the data plane. Disabled (`None` from
/// [`Self::from_env`]) unless the data plane's in-cluster origin is configured.
#[derive(Clone)]
pub struct CommandStreamProxy {
    client: reqwest::Client,
    origin: String,
    shutdown: CancellationToken,
}

impl CommandStreamProxy {
    pub fn from_env(shutdown: CancellationToken) -> Result<Option<Self>, CommandStreamConfigError> {
        match std::env::var(DATA_PLANE_INTERNAL_URL_ENV) {
            Ok(value) if !value.trim().is_empty() => Self::new(value.trim(), shutdown).map(Some),
            _ => Ok(None),
        }
    }

    pub fn new(
        origin: &str,
        shutdown: CancellationToken,
    ) -> Result<Self, CommandStreamConfigError> {
        let invalid = || CommandStreamConfigError(origin.to_string());
        let uri: Uri = origin.parse().map_err(|_| invalid())?;
        let authority = uri.authority().ok_or_else(invalid)?;
        let scheme = uri.scheme_str().ok_or_else(invalid)?;
        if !matches!(scheme, "http" | "https")
            || authority.as_str().contains('@')
            || origin.contains('#')
            || !matches!(uri.path(), "" | "/")
            || uri.query().is_some()
        {
            return Err(invalid());
        }
        Ok(Self {
            client: reqwest::Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .build()
                .map_err(|_| invalid())?,
            origin: format!("{scheme}://{authority}"),
            shutdown,
        })
    }

    pub(crate) fn supports_guarded(&self) -> bool {
        self.origin.starts_with("https://")
    }

    /// Returns a `201 text/event-stream` response for `command`, or `None` when
    /// the stream could not be opened and the caller should answer with JSON.
    pub(crate) async fn stream(
        &self,
        command: &PublicCommand,
        proof: Option<&str>,
    ) -> Option<Response> {
        match self.open(command, proof).await {
            Ok(response) => Some(response),
            Err(error) => {
                tracing::warn!(
                    session_id = %command.session_id,
                    error = %error,
                    "command event stream unavailable; returning the command handle"
                );
                None
            }
        }
    }

    async fn open(
        &self,
        command: &PublicCommand,
        proof: Option<&str>,
    ) -> Result<Response, OpenError> {
        if proof.is_some() && !self.supports_guarded() {
            return Err(OpenError::Insecure);
        }
        let token = &command.attach.as_ref().ok_or(OpenError::NoAttach)?.token;
        let request = self
            .client
            .get(format!(
                "{}{}",
                self.origin,
                data_plane_session_events_path(command.session_id)
            ))
            .bearer_auth(token)
            .header(header::ACCEPT, "text/event-stream")
            .header(PREFER, format!("wait={ROUTE_WAIT_SECS}"));
        let request = match proof {
            Some(proof) => request.header("x-space-guarded-subject", proof),
            None => request,
        };
        let upstream = tokio::time::timeout(OPEN_TIMEOUT, request.send())
            .await
            .map_err(|_| OpenError::Timeout)??;
        let content_type = upstream.headers().get(header::CONTENT_TYPE).cloned();
        let is_event_stream = content_type
            .as_ref()
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"));
        if !upstream.status().is_success() || !is_event_stream {
            return Err(OpenError::Rejected {
                status: upstream.status(),
                content_type,
            });
        }

        let mut handle = serde_json::to_value(command)?;
        if proof.is_some()
            && let Some(fields) = handle.as_object_mut()
        {
            fields.remove("attach");
        }
        let frame = serde_json::json!({ "type": COMMAND_EVENT, "command": handle });
        let first = Bytes::from(format!("event: {COMMAND_EVENT}\ndata: {frame}\n\n"));
        let shutdown = self.shutdown.clone();
        // A relayed stream would otherwise hold the graceful drain open for
        // as long as the command runs; ending it lets the client re-attach to
        // the events endpoint, which the data plane keeps serving.
        let body = futures_util::stream::once(async move { Ok::<_, reqwest::Error>(first) })
            .chain(reqwest::Body::from(upstream).into_data_stream())
            .take_until(async move { shutdown.cancelled().await });

        Response::builder()
            .status(StatusCode::CREATED)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::from_stream(body))
            .map_err(OpenError::Request)
    }
}

#[cfg(test)]
mod tests;
