use std::time::Duration;

use reqwest::{Client, ClientBuilder, Url};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use crate::{MAX_MESSAGE, SandboxId};

/// The guest gets one named operation, never a URL, headers or a raw socket.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct Policy(Option<Url>);

impl std::fmt::Debug for Policy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Policy")
            .field("get", &self.0.is_some())
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PolicyError {
    #[error("expected a fixed HTTPS URL without credentials, query or fragment")]
    InvalidEndpoint,
    #[error("requested permission exceeds the sandbox's original grant")]
    OutsideGrant,
    #[error("sandbox was deleted")]
    Deleted,
}

impl Policy {
    pub fn allow_get(endpoint: &str) -> Result<Self, PolicyError> {
        let url = Url::parse(endpoint).map_err(|_| PolicyError::InvalidEndpoint)?;
        if endpoint.len() > 2048
            || url.scheme() != "https"
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.query().is_some()
        {
            return Err(PolicyError::InvalidEndpoint);
        }
        Ok(Self(Some(url)))
    }

    pub fn endpoint(&self) -> Option<&str> {
        self.0.as_ref().map(Url::as_str)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectivePolicy {
    pub policy: Policy,
    pub revision: u64,
}

pub(super) fn transport(builder: ClientBuilder) -> Result<Client, reqwest::Error> {
    builder
        .no_proxy()
        .https_only(true)
        .http1_only()
        .pool_max_idle_per_host(0)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(2))
        .build()
}

pub(super) struct Access {
    id: SandboxId,
    maximum: Policy,
    applied: RwLock<EffectivePolicy>,
    client: Client,
}

impl Access {
    pub fn new(id: SandboxId, policy: Policy, client: Client) -> Self {
        Self {
            id,
            maximum: policy.clone(),
            applied: RwLock::new(EffectivePolicy {
                policy,
                revision: 1,
            }),
            client,
        }
    }

    pub async fn current(&self, stop: &CancellationToken) -> Result<EffectivePolicy, PolicyError> {
        let applied = self.applied.read().await;
        if stop.is_cancelled() {
            return Err(PolicyError::Deleted);
        }
        Ok(applied.clone())
    }

    pub async fn replace(
        &self,
        policy: Policy,
        stop: &CancellationToken,
    ) -> Result<EffectivePolicy, PolicyError> {
        let mut applied = self.applied.write().await;
        if stop.is_cancelled() {
            return Err(PolicyError::Deleted);
        }
        if policy.0.is_some() && policy != self.maximum {
            return Err(PolicyError::OutsideGrant);
        }
        if applied.policy != policy {
            applied.policy = policy;
            applied.revision += 1;
        }
        Ok(applied.clone())
    }

    pub async fn get(&self) -> Result<Vec<u8>, u16> {
        // Hold the read lease through response headers, not the body. This
        // includes connection setup in the revocation barrier. A queued writer
        // precedes subsequent readers, even on a reused connection.
        let mut response = {
            let applied = self.applied.read().await;
            let (decision, reason) = if applied.policy.0.is_some() {
                ("allow", "fixed_endpoint")
            } else {
                ("deny", "no_grant")
            };
            tracing::info!(sandbox_id = %self.id, revision = applied.revision, operation = "get", decision, reason);
            let url = applied.policy.0.as_ref().ok_or(403_u16)?;
            self.client
                .get(url.clone())
                .send()
                .await
                .map_err(|_| 502_u16)?
        };
        if !response.status().is_success() {
            return Err(response.status().as_u16());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| 502_u16)? {
            if chunk.len() > MAX_MESSAGE - body.len() {
                return Err(413);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}
