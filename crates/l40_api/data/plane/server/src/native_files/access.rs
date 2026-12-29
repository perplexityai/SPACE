//! The lifecycle API's native file access RPCs, served on its activation
//! listener, as the files routes call them.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::{
    body::Body,
    http::{HeaderName, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use pplx_space_bearer_token::{SpaceBearerToken, insert_space_bearer_token};
use pplx_space_common_grpc::internal_transport::{ClientTransport, Service, TransportError};
use pplx_space_common_grpc::{
    ClientConnectFailureCause, ExpectedConnectFailure, GrpcClientTrace,
    client_connect_failure_cause, trace_grpc_client_transport as wrap_grpc_client_channel,
};
use pplx_space_native_files::FileOperation;
use pplx_space_node_api_client::proto::{
    AuthorizeNativeFileRequestRequest, NativeFileAuthorization, NativeFileOperation,
    NativeFileRequest, NativeHttpHeader, NativeHttpResponse, PrepareNativeFileCallRequest,
    authorize_native_file_request_response,
    native_file_access_api_client::NativeFileAccessApiClient, prepare_native_file_call_response,
};
use pplx_space_public_api::RequestFingerprint;
use pplx_space_public_api_http::PublicApiError;
use tonic::transport::{Channel, Endpoint};

use super::Refusal;
use super::call::Grant;

/// The API's activation listener, which serves these RPCs beside the ingress
/// activation ones.
const ENDPOINT_ENV: &str = "SPACE_INGRESS_ACTIVATION_ENDPOINT";
/// The TCP dial's bound. The listener is in the cluster, where a dial
/// answers in milliseconds; one that has not answered within a second is
/// dropped by the network, and every call waiting on it would pay the
/// bound before its 503.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// How long after a dial fails the channel fails the next ones without
/// dialing, so the calls queued behind it get their 503 with it rather than
/// each a [`CONNECT_TIMEOUT`] after the one before. Once it has passed, the
/// next call dials again: files calls reach an API that answers again within
/// it plus a dial.
const FAILED_DIAL_HOLD: Duration = Duration::from_millis(500);
/// The least time between two warnings that the activation listener could
/// not be dialed. While it cannot, every files call fails that way.
const UNREACHABLE_WARNING_INTERVAL: Duration = Duration::from_secs(10);
/// How the channel keeps finding out whether its connection still reaches
/// the API: production's [`KeepAlive`].
const KEEP_ALIVE: KeepAlive = KeepAlive {
    interval: Duration::from_secs(2),
    timeout: Duration::from_secs(2),
};
/// Authorization reads credentials and the sandbox row.
const AUTHORIZE_TIMEOUT: Duration = Duration::from_secs(15);
/// Preparation can wake the sandbox. The API bounds that wait below its node
/// RPC timeout and answers a structured, retryable error when it runs out, so
/// this waits a little longer than that timeout for the answer.
const PREPARE_TIMEOUT: Duration = pplx_space_rpc_contracts::restore_ownership::NODE_RPC_TIMEOUT
    .saturating_add(Duration::from_secs(15));
/// `Retry-After` when the API could not be asked. A retry may reach another
/// replica, or the API's own routes.
const UNAVAILABLE_RETRY_AFTER: Duration = Duration::from_secs(1);

/// Headers that describe this hop's connection rather than the request.
const HOP_BY_HOP: [HeaderName; 6] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    header::TE,
    header::TRAILER,
    header::UPGRADE,
];

#[derive(Debug, thiserror::Error)]
pub enum NativeFileAccessConfigError {
    #[error("{ENDPOINT_ENV} is required to serve Native files")]
    MissingEndpoint,
    #[error("{ENDPOINT_ENV} is not a valid endpoint: {0}")]
    Endpoint(#[source] tonic::transport::Error),
    #[error("native file access transport: {0}")]
    Transport(#[source] TransportError),
}

/// HTTP/2 pings on the activation connection, sent once it has carried
/// nothing for `interval`, idle or not, and answered within `timeout` or the
/// connection is closed. A network that starts dropping a live connection's
/// packets, as an egress policy applied to it can, resets nothing, so without
/// them every call sent on it waits out its own deadline (15 s for
/// authorize) before its 503, and the next call is sent on it again. With
/// them a call on such a connection fails within `interval + timeout` of the
/// connection's last answer, and the next call dials a new one, which fails
/// within [`CONNECT_TIMEOUT`] while the API stays unreachable, as does every
/// call queued behind it ([`FAILED_DIAL_HOLD`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct KeepAlive {
    pub(crate) interval: Duration,
    pub(crate) timeout: Duration,
}

impl KeepAlive {
    pub(crate) fn configure(self, endpoint: Endpoint) -> Endpoint {
        endpoint
            .http2_keep_alive_interval(self.interval)
            .keep_alive_timeout(self.timeout)
            .keep_alive_while_idle(true)
    }
}

#[derive(Clone)]
pub(crate) struct NativeFileAccessClient {
    client: NativeFileAccessApiClient<GrpcClientTrace<Channel>>,
    unreachable: Arc<UnreachableWarnings>,
}

impl NativeFileAccessClient {
    /// One reusable channel to the API's activation listener, dialed on first
    /// use.
    pub(crate) async fn from_env() -> Result<Self, NativeFileAccessConfigError> {
        let address = std::env::var(ENDPOINT_ENV)
            .ok()
            .filter(|address| !address.trim().is_empty())
            .ok_or(NativeFileAccessConfigError::MissingEndpoint)?;
        Self::connect(address, KEEP_ALIVE).await
    }

    /// [`Self::from_env`] for the listener at `address`, pinged as
    /// `keep_alive` says.
    pub(crate) async fn connect(
        address: String,
        keep_alive: KeepAlive,
    ) -> Result<Self, NativeFileAccessConfigError> {
        let endpoint = keep_alive.configure(
            Endpoint::from_shared(address)
                .map_err(NativeFileAccessConfigError::Endpoint)?
                .connect_timeout(CONNECT_TIMEOUT),
        );
        let channel = ClientTransport::from_env(Service::IngressActivation, endpoint.uri())
            .await
            .and_then(|transport| transport.connect_endpoint(endpoint))
            .map_err(NativeFileAccessConfigError::Transport)?
            .connect_lazy_holding_failed_dials(FAILED_DIAL_HOLD);
        Ok(Self::new(channel))
    }

    pub(crate) fn new(channel: Channel) -> Self {
        Self {
            client: NativeFileAccessApiClient::new(wrap_grpc_client_channel(channel)),
            unreachable: Arc::default(),
        }
    }

    /// Who the request acts for, or the response the API refused it with.
    pub(super) async fn authorize(
        &self,
        request: NativeFileRequest,
    ) -> Result<NativeFileAuthorization, Refusal> {
        use authorize_native_file_request_response::Outcome;

        let rpc = rpc_request(
            AuthorizeNativeFileRequestRequest {
                request: Some(request),
            },
            AUTHORIZE_TIMEOUT,
        )?;
        let response = self
            .client
            .clone()
            .authorize_native_file_request(rpc)
            .await
            .map_err(|status| Refusal::from(rpc_failure("authorize", &status, &self.unreachable)))?
            .into_inner();
        match response.outcome {
            Some(Outcome::Authorized(authorization)) => Ok(authorization),
            Some(Outcome::Refused(refused)) => Err(rendered(refused).into()),
            None => Err(missing_outcome("authorize").into()),
        }
    }

    /// Where the sandbox call goes, or the response the API refused it with.
    pub(super) async fn prepare(
        &self,
        request: NativeFileRequest,
        fingerprint: Option<&RequestFingerprint>,
    ) -> Result<Grant, Refusal> {
        use prepare_native_file_call_response::Outcome;

        let rpc = rpc_request(
            PrepareNativeFileCallRequest {
                request: Some(request),
                request_fingerprint: fingerprint.map(|fingerprint| fingerprint.as_str().to_owned()),
            },
            PREPARE_TIMEOUT,
        )?;
        let response = self
            .client
            .clone()
            .prepare_native_file_call(rpc)
            .await
            .map_err(|status| Refusal::from(rpc_failure("prepare", &status, &self.unreachable)))?
            .into_inner();
        match response.outcome {
            Some(Outcome::Granted(grant)) => Grant::from_proto(grant).map_err(|error| {
                tracing::warn!(%error, "native file access granted an unusable route");
                Refusal::from(PublicApiError::internal())
            }),
            Some(Outcome::Refused(refused)) => Err(rendered(refused).into()),
            None => Err(missing_outcome("prepare").into()),
        }
    }
}

/// What the API is asked about `parts`, a request for `operation`.
pub(super) fn file_request(operation: FileOperation, parts: &Parts) -> NativeFileRequest {
    NativeFileRequest {
        operation: proto_operation(operation) as i32,
        // Every files route ends `/{sandbox_id}/files:<action>`.
        sandbox_id: parts
            .uri
            .path()
            .rsplit('/')
            .nth(1)
            .unwrap_or_default()
            .to_owned(),
        headers: parts
            .headers
            .iter()
            .filter(|(name, _)| !HOP_BY_HOP.contains(name))
            .map(|(name, value)| NativeHttpHeader {
                name: name.as_str().to_owned(),
                value: value.as_bytes().to_vec(),
            })
            .collect(),
        request_id: pplx_space_public_api_http::current_request_id().unwrap_or_default(),
    }
}

fn proto_operation(operation: FileOperation) -> NativeFileOperation {
    match operation {
        FileOperation::Stat => NativeFileOperation::Stat,
        FileOperation::List => NativeFileOperation::List,
        FileOperation::Walk => NativeFileOperation::Walk,
        FileOperation::Read => NativeFileOperation::Read,
        FileOperation::Write => NativeFileOperation::Write,
        FileOperation::WriteBatch => NativeFileOperation::WriteBatch,
        FileOperation::Mkdir => NativeFileOperation::Mkdir,
        FileOperation::Remove => NativeFileOperation::Remove,
        FileOperation::Rename => NativeFileOperation::Rename,
        FileOperation::ChangesEnable => NativeFileOperation::ChangesEnable,
        FileOperation::ChangesDisable => NativeFileOperation::ChangesDisable,
        FileOperation::Modified => NativeFileOperation::Modified,
    }
}

fn rpc_request<T>(message: T, timeout: Duration) -> Result<tonic::Request<T>, Refusal> {
    let mut request = tonic::Request::new(message);
    request.set_timeout(timeout);
    ExpectedConnectFailure.mark(&mut request);
    insert_space_bearer_token(request.metadata_mut(), SpaceBearerToken::ClusterApi).map_err(
        |error| {
            tracing::warn!(%error, "cannot attach the native file access credential");
            Refusal::from(unavailable())
        },
    )?;
    Ok(request)
}

/// The response the API rendered, as it rendered it.
fn rendered(refused: NativeHttpResponse) -> Response {
    let mut response = Response::new(Body::from(refused.body));
    *response.status_mut() = u16::try_from(refused.status)
        .ok()
        .and_then(|status| StatusCode::from_u16(status).ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers_mut();
    for NativeHttpHeader { name, value } in refused.headers {
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_bytes(&value),
        ) else {
            continue;
        };
        // This response's own body sets its framing.
        if HOP_BY_HOP.contains(&name)
            || name == header::CONTENT_LENGTH
            || name == header::TRANSFER_ENCODING
        {
            continue;
        }
        headers.append(name, value);
    }
    response
}

/// The API could not be asked, or did not answer: nothing was decided, so the
/// request may be sent again.
fn rpc_failure(
    rpc: &'static str,
    status: &tonic::Status,
    unreachable: &UnreachableWarnings,
) -> Response {
    if let Some(cause) = client_connect_failure_cause(status) {
        unreachable.warn(rpc, cause, status);
        return unavailable();
    }
    tracing::warn!(
        rpc,
        code = ?status.code(),
        grpc_message = status.message(),
        "native file access call failed"
    );
    match status.code() {
        tonic::Code::InvalidArgument
        | tonic::Code::Internal
        | tonic::Code::PermissionDenied
        | tonic::Code::Unauthenticated
        | tonic::Code::FailedPrecondition => PublicApiError::internal().into_response(),
        _ => unavailable(),
    }
}

/// Warnings that a call could not dial the activation listener, at most one
/// per [`UNREACHABLE_WARNING_INTERVAL`], each counting the calls that failed
/// so since the last. The calls are marked [`ExpectedConnectFailure`], so
/// their traces leave these failures to this report; any other transport
/// failure stays an error.
#[derive(Debug, Default)]
struct UnreachableWarnings(Mutex<UnreachableWarned>);

#[derive(Debug, Default)]
struct UnreachableWarned {
    at: Option<Instant>,
    suppressed: u64,
}

impl UnreachableWarnings {
    fn warn(&self, rpc: &'static str, cause: ClientConnectFailureCause, status: &tonic::Status) {
        let mut warned = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        if warned
            .at
            .is_some_and(|at| now.duration_since(at) < UNREACHABLE_WARNING_INTERVAL)
        {
            warned.suppressed += 1;
            return;
        }
        warned.at = Some(now);
        let suppressed = std::mem::take(&mut warned.suppressed);
        drop(warned);
        tracing::warn!(
            rpc,
            %cause,
            grpc_message = status.message(),
            suppressed,
            "native file access cannot reach the API's activation listener"
        );
    }
}

fn missing_outcome(rpc: &'static str) -> Response {
    tracing::warn!(rpc, "native file access answered without an outcome");
    PublicApiError::internal().into_response()
}

fn unavailable() -> Response {
    PublicApiError::service_unavailable("native file access is unavailable; retry the request")
        .with_retry_after(UNAVAILABLE_RETRY_AFTER)
        .into_response()
}
