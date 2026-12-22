//! The slice of the SPACE native API that sandbox lifecycle uses.
//!
//! [`SpaceApi`] is the seam between the driver's lifecycle logic and SPACE:
//! [`HttpSpaceApi`] calls a real control plane, and the lifecycle tests supply
//! an in-memory implementation.

use std::fmt;
use std::time::Duration;

use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::{
    CreateSandboxRequest, IdempotencyKey, OperationId, PageCursor, PublicErrorCode,
    PublicErrorEnvelope, PublicOperationRecord, PublicPage, PublicSandbox, PublicSandboxId,
    SandboxNetworkPolicyPatch, SandboxOperationResponse, UpdateSandboxRequest,
};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use reqwest::{Method, StatusCode};
use url::Url;

use crate::config::SpaceApiEndpoint;

const IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";
/// Sandboxes requested per list page; the API's own ceiling.
const LIST_PAGE_LIMIT: &str = "1000";
/// Bounds one HTTP exchange, connect through body. Lifecycle waits poll with
/// several short requests instead of holding one open.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a SPACE native API call did not produce a usable answer.
#[derive(Debug, thiserror::Error)]
pub enum SpaceApiError {
    /// No HTTP response arrived, so a mutation may or may not have been
    /// accepted. Retry it with the same idempotency key.
    #[error("SPACE API request did not complete")]
    Transport(#[source] reqwest::Error),
    /// SPACE answered with its error envelope.
    #[error("SPACE API refused the request with {code} (HTTP {status}): {message}")]
    Refused {
        status: u16,
        code: PublicErrorCode,
        message: String,
        /// SPACE's own retry decision for this refusal.
        retryable: bool,
    },
    /// The response was neither the expected body nor an error envelope.
    #[error("SPACE API answered HTTP {status} with a body the driver cannot read")]
    UnreadableResponse {
        status: u16,
        #[source]
        source: Option<serde_json::Error>,
    },
}

impl SpaceApiError {
    /// The error code SPACE answered with, when it answered with one.
    #[must_use]
    pub fn code(&self) -> Option<&PublicErrorCode> {
        match self {
            Self::Refused { code, .. } => Some(code),
            Self::Transport(_) | Self::UnreadableResponse { .. } => None,
        }
    }

    /// Whether repeating the same request later can succeed.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(_) => true,
            Self::Refused { retryable, .. } => *retryable,
            // Without SPACE's envelope the status is all there is: a server
            // error, or an intermediary asking the caller to slow down or try
            // again.
            Self::UnreadableResponse { status, .. } => {
                *status >= 500
                    || *status == StatusCode::TOO_MANY_REQUESTS.as_u16()
                    || *status == StatusCode::REQUEST_TIMEOUT.as_u16()
            }
        }
    }
}

/// A retained delete does not spend a fresh attempt in the caller's retry budget.
#[derive(Debug)]
pub struct AcceptedDelete {
    pub response: SandboxOperationResponse,
    pub replayed: bool,
}

/// Sandbox lifecycle calls on the SPACE native API.
///
/// Every mutation takes the idempotency key SPACE deduplicates on: repeating a
/// call with the same key and the same request returns the first call's
/// operation instead of acting twice.
#[async_trait::async_trait]
pub trait SpaceApi: fmt::Debug + Send + Sync + 'static {
    /// Accepts a sandbox create. The sandbox exists once the returned
    /// operation succeeds.
    async fn create_sandbox(
        &self,
        key: &IdempotencyKey,
        request: &CreateSandboxRequest,
    ) -> Result<SandboxOperationResponse, SpaceApiError>;

    /// Reads the retained create without submitting it. Only a successful
    /// lookup can report that no operation is recorded.
    async fn lookup_create(
        &self,
        key: &IdempotencyKey,
        request: &CreateSandboxRequest,
    ) -> Result<Option<SandboxOperationResponse>, SpaceApiError>;

    /// Reads one sandbox; `None` when SPACE has no such sandbox.
    async fn get_sandbox(
        &self,
        id: PublicSandboxId,
    ) -> Result<Option<PublicSandbox>, SpaceApiError>;

    /// Reads one page of the caller's sandboxes, starting after `cursor`.
    async fn list_sandboxes(
        &self,
        cursor: Option<&PageCursor>,
    ) -> Result<PublicPage<PublicSandbox>, SpaceApiError>;

    /// Accepts a sandbox delete; `None` when SPACE has no such sandbox. The VM
    /// is released once the returned operation succeeds.
    async fn delete_sandbox(
        &self,
        key: &IdempotencyKey,
        id: PublicSandboxId,
    ) -> Result<Option<AcceptedDelete>, SpaceApiError>;

    /// Reads the progress of an accepted operation.
    async fn get_operation(&self, id: OperationId) -> Result<PublicOperationRecord, SpaceApiError>;

    /// Replace desired policy. Operation success is not host confirmation.
    async fn set_network_policy(
        &self,
        key: &IdempotencyKey,
        id: PublicSandboxId,
        policy: &NetworkPolicyV1,
    ) -> Result<SandboxOperationResponse, SpaceApiError>;
}

/// Bearer token for the SPACE native API.
///
/// Has no `Display`, and its `Debug` prints a placeholder, so the token cannot
/// reach a log line or an error message.
#[derive(Clone)]
pub struct SpaceApiToken(HeaderValue);

/// The token is empty or cannot be sent in an HTTP header. The message omits
/// the rejected value.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("SPACE API token must be non-empty printable ASCII without spaces")]
pub struct InvalidSpaceApiToken;

impl SpaceApiToken {
    pub fn parse(raw: &str) -> Result<Self, InvalidSpaceApiToken> {
        let raw = raw.trim();
        if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(InvalidSpaceApiToken);
        }
        let mut value =
            HeaderValue::from_str(&format!("Bearer {raw}")).map_err(|_| InvalidSpaceApiToken)?;
        // Keeps the header out of reqwest's and hyper's debug output.
        value.set_sensitive(true);
        Ok(Self(value))
    }
}

impl std::str::FromStr for SpaceApiToken {
    type Err = InvalidSpaceApiToken;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::parse(raw)
    }
}

impl fmt::Debug for SpaceApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SpaceApiToken(<redacted>)")
    }
}

/// The HTTP client could not be constructed.
#[derive(Debug, thiserror::Error)]
#[error("failed to build the SPACE API HTTP client")]
pub struct BuildClientError(#[source] reqwest::Error);

/// [`SpaceApi`] over HTTP against a SPACE control plane.
#[derive(Debug, Clone)]
pub struct HttpSpaceApi {
    http: reqwest::Client,
    endpoint: SpaceApiEndpoint,
}

impl HttpSpaceApi {
    pub fn new(
        endpoint: SpaceApiEndpoint,
        token: &SpaceApiToken,
    ) -> Result<Self, BuildClientError> {
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, token.0.clone());
        let http = reqwest::Client::builder()
            .default_headers(headers)
            // The bearer token is for this endpoint only.
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(BuildClientError)?;
        Ok(Self { http, endpoint })
    }

    /// Appends `segments` to the endpoint's path, percent-encoding each one.
    fn url(&self, segments: &[&str]) -> Url {
        let mut url = self.endpoint.as_url().clone();
        url.path_segments_mut()
            .expect("SpaceApiEndpoint is an http(s) URL, which always has path segments")
            .pop_if_empty()
            .extend(segments);
        url
    }

    /// Sends `request` and decodes a success body.
    async fn send<T: serde::de::DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<T, SpaceApiError> {
        Self::decode(Self::exchange(request).await?).await
    }

    async fn exchange(
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, SpaceApiError> {
        // reqwest errors print the request URL, which may carry a credential.
        request
            .send()
            .await
            .map_err(|error| SpaceApiError::Transport(error.without_url()))
    }

    async fn decode<T: serde::de::DeserializeOwned>(
        response: reqwest::Response,
    ) -> Result<T, SpaceApiError> {
        let status = response.status();
        // A body that stops arriving is a failed exchange, like one that fails
        // before the status line. Only a body that arrived and is not what
        // SPACE sends is unreadable.
        let body = response
            .bytes()
            .await
            .map_err(|error| SpaceApiError::Transport(error.without_url()))?;
        let unreadable = |error: serde_json::Error| SpaceApiError::UnreadableResponse {
            status: status.as_u16(),
            source: Some(error),
        };
        if status.is_success() {
            return serde_json::from_slice(&body).map_err(unreadable);
        }
        let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).map_err(unreadable)?;
        Err(SpaceApiError::Refused {
            status: status.as_u16(),
            code: envelope.code,
            message: envelope.message,
            retryable: envelope.retryable,
        })
    }
}

/// Turns SPACE's `not_found` refusal of a sandbox route into `None`.
///
/// A 404 without that envelope is a wrong endpoint or an intermediary, not
/// evidence that the sandbox is gone, and stays an error.
fn absent_as_none<T>(result: Result<T, SpaceApiError>) -> Result<Option<T>, SpaceApiError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(SpaceApiError::Refused { status, code, .. })
            if status == StatusCode::NOT_FOUND.as_u16() && code == PublicErrorCode::NotFound =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

#[async_trait::async_trait]
impl SpaceApi for HttpSpaceApi {
    async fn create_sandbox(
        &self,
        key: &IdempotencyKey,
        request: &CreateSandboxRequest,
    ) -> Result<SandboxOperationResponse, SpaceApiError> {
        let http = self
            .http
            .request(Method::POST, self.url(&["v1", "sandboxes"]))
            .header(IDEMPOTENCY_KEY_HEADER, key.as_str())
            .json(request);
        self.send(http).await
    }

    async fn lookup_create(
        &self,
        key: &IdempotencyKey,
        request: &CreateSandboxRequest,
    ) -> Result<Option<SandboxOperationResponse>, SpaceApiError> {
        let http = self
            .http
            .post(self.url(&["v1", "sandbox-create-lookups"]))
            .header(IDEMPOTENCY_KEY_HEADER, key.as_str())
            .json(request);
        // A 404 (e.g. an old control plane) is not proof of absence.
        self.send(http).await
    }

    async fn get_sandbox(
        &self,
        id: PublicSandboxId,
    ) -> Result<Option<PublicSandbox>, SpaceApiError> {
        let url = self.url(&["v1", "sandboxes", &id.to_string()]);
        absent_as_none(self.send(self.http.request(Method::GET, url)).await)
    }

    async fn list_sandboxes(
        &self,
        cursor: Option<&PageCursor>,
    ) -> Result<PublicPage<PublicSandbox>, SpaceApiError> {
        let mut url = self.url(&["v1", "sandboxes"]);
        // The endpoint may carry query parameters of its own; its paging
        // parameters would repeat or override the driver's.
        let inherited: Vec<(String, String)> = url
            .query_pairs()
            .filter(|(name, _)| name != "limit" && name != "cursor")
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect();
        {
            let mut query = url.query_pairs_mut();
            query.clear().extend_pairs(inherited);
            query.append_pair("limit", LIST_PAGE_LIMIT);
            if let Some(cursor) = cursor {
                query.append_pair("cursor", cursor.as_str());
            }
        }
        self.send(self.http.request(Method::GET, url)).await
    }

    async fn set_network_policy(
        &self,
        key: &IdempotencyKey,
        id: PublicSandboxId,
        policy: &NetworkPolicyV1,
    ) -> Result<SandboxOperationResponse, SpaceApiError> {
        let request = UpdateSandboxRequest {
            metadata: None,
            resources: None,
            network_policy: Some(SandboxNetworkPolicyPatch::Set {
                policy: policy.clone(),
            }),
            auto_lifecycle: None,
        };
        let http = self
            .http
            .request(
                Method::PATCH,
                self.url(&["v1", "sandboxes", &id.to_string()]),
            )
            .header(IDEMPOTENCY_KEY_HEADER, key.as_str())
            .json(&request);
        self.send(http).await
    }

    async fn delete_sandbox(
        &self,
        key: &IdempotencyKey,
        id: PublicSandboxId,
    ) -> Result<Option<AcceptedDelete>, SpaceApiError> {
        let url = self.url(&["v1", "sandboxes", &id.to_string()]);
        let http = self
            .http
            .request(Method::DELETE, url)
            .header(IDEMPOTENCY_KEY_HEADER, key.as_str());
        let response = Self::exchange(http).await?;
        // Older control planes omit the header. Keep their conservative budget.
        let replayed = response
            .headers()
            .get("idempotency-replayed")
            .is_some_and(|v| v == "true");
        Ok(absent_as_none(Self::decode(response).await)?
            .map(|response| AcceptedDelete { response, replayed }))
    }

    async fn get_operation(&self, id: OperationId) -> Result<PublicOperationRecord, SpaceApiError> {
        let url = self.url(&["v1", "operations", &id.to_string()]);
        self.send(self.http.request(Method::GET, url)).await
    }
}

#[cfg(test)]
mod tests;
