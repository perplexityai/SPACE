//! The four API calls the client makes. Responses are read leniently: a laptop
//! runs one release while the API moves on to the next.

use std::time::Duration;

use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::HostId;
use super::files::Login;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How long SSH stays open.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Timeout {
    Seconds(u64),
    None,
}

impl std::str::FromStr for Timeout {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const EXPECTED: &str = "expected a duration such as 45s, 30m or 8h, or none";
        if text == "none" {
            return Ok(Self::None);
        }
        let (number, unit) = text
            .strip_suffix('s')
            .map(|number| (number, 1))
            .or_else(|| text.strip_suffix('m').map(|number| (number, 60)))
            .or_else(|| text.strip_suffix('h').map(|number| (number, 3600)))
            .ok_or(EXPECTED)?;
        match number.parse::<u64>().ok().and_then(|n| n.checked_mul(unit)) {
            Some(0) | None => Err(EXPECTED),
            Some(seconds) => Ok(Self::Seconds(seconds)),
        }
    }
}

impl Serialize for Timeout {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match *self {
            Self::Seconds(seconds) => serializer.serialize_u64(seconds),
            Self::None => serializer.serialize_str("none"),
        }
    }
}

#[derive(Deserialize)]
pub(super) struct GuestConfig {
    pub generation: u64,
    pub applied_generation: u64,
    pub apply_state: Option<String>,
    pub apply_error: Option<String>,
    effective: Effective,
}

#[derive(Deserialize)]
struct Effective {
    access: Access,
}

#[derive(Deserialize)]
struct Access {
    ssh: Setting,
}

#[derive(Deserialize)]
struct Setting {
    value: SshPolicy,
    #[serde(default, with = "time::serde::rfc3339::option")]
    expires_at: Option<time::OffsetDateTime>,
}

#[derive(Deserialize)]
struct SshPolicy {
    state: String,
    #[serde(default)]
    allow_root: bool,
}

impl GuestConfig {
    pub(super) fn ssh_is_open(&self) -> bool {
        self.effective.access.ssh.value.state == "enabled"
    }

    pub(super) fn ssh_allows_root(&self) -> bool {
        self.effective.access.ssh.value.allow_root
    }

    /// `None` when SSH stays open until someone disables it.
    pub(super) fn ssh_closes_at(&self) -> Option<time::OffsetDateTime> {
        self.effective.access.ssh.expires_at
    }
}

#[derive(Deserialize)]
pub(super) struct SignedCertificate {
    pub certificate: String,
    pub host_key_public: String,
}

#[derive(Deserialize)]
struct Refusal {
    message: String,
}

pub(super) struct Api {
    http: reqwest::Client,
    login: Login,
}

impl Api {
    pub(super) fn new(login: Login) -> Result<Self, String> {
        crate::proxy::check_api_url(&login.api_url)?;
        let http = reqwest::Client::builder()
            // The key goes to the host the user named and nowhere else.
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|error| format!("cannot start the HTTP client: {error}"))?;
        Ok(Self { http, login })
    }

    pub(super) async fn check_login(&self) -> Result<(), String> {
        self.call::<serde::de::IgnoredAny>(Method::GET, "?limit=1", None)
            .await
            .map(drop)
    }

    pub(super) async fn enable_ssh(
        &self,
        sandbox: &HostId,
        timeout: Timeout,
    ) -> Result<GuestConfig, String> {
        let body = serde_json::json!({ "enabled": true, "timeout": timeout });
        self.call(
            Method::PUT,
            &format!("/{sandbox}/guest-config/ssh"),
            Some(body),
        )
        .await
    }

    pub(super) async fn disable_ssh(&self, sandbox: &HostId) -> Result<GuestConfig, String> {
        let body = serde_json::json!({ "enabled": false });
        self.call(
            Method::PUT,
            &format!("/{sandbox}/guest-config/ssh"),
            Some(body),
        )
        .await
    }

    pub(super) async fn guest_config(&self, sandbox: &HostId) -> Result<GuestConfig, String> {
        self.call(Method::GET, &format!("/{sandbox}/guest-config"), None)
            .await
    }

    pub(super) async fn sign(
        &self,
        sandbox: &HostId,
        user: &str,
        public_key: &str,
    ) -> Result<SignedCertificate, String> {
        let body = serde_json::json!({ "user": user, "public_key": public_key });
        self.call(
            Method::POST,
            &format!("/{sandbox}/ssh-sessions"),
            Some(body),
        )
        .await
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<T, String> {
        let api_url = &self.login.api_url;
        let mut request = self
            .http
            .request(method, format!("{api_url}/v1/sandboxes{path}"))
            .bearer_auth(&self.login.api_key);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let unreachable = |error: reqwest::Error| format!("cannot reach {api_url}: {error}");
        let response = request.send().await.map_err(unreachable)?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(unreachable)?;
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(format!(
                "{api_url} did not accept the API key; run space-ssh setup with a valid one"
            ));
        }
        if !status.is_success() {
            let refusal = serde_json::from_slice::<Refusal>(&bytes);
            let message = refusal.map_or_else(
                |_| format!("{api_url} answered {status}"),
                |refusal| format!("the API refused: {:?}", refusal.message),
            );
            return Err(
                if path.ends_with("/ssh-sessions") && status == reqwest::StatusCode::CONFLICT {
                    format!("{message}\nTo open SSH: space-ssh enable <sandbox> --for 8h")
                } else {
                    message
                },
            );
        }
        serde_json::from_slice(&bytes)
            .map_err(|error| format!("unexpected answer from {api_url}: {error}"))
    }
}
