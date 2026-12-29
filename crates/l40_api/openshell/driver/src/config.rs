//! Runtime configuration for the SPACE OpenShell compute driver.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_template_model::TemplateReference;
use url::Url;

/// Default SPACE template advertised as the driver's default sandbox image.
pub const DEFAULT_SANDBOX_IMAGE: &str = "seed:latest";

/// Configuration errors returned when validating [`DriverConfig`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("socket_path must not be empty")]
    EmptySocketPath,
    #[error(
        "space_api_endpoint requires HTTPS without userinfo (HTTP is for local development only)"
    )]
    InvalidSpaceApiEndpoint,
    #[error("default_image must not be empty")]
    EmptyDefaultImage,
    #[error("default_image must be a SPACE template reference such as name:tag")]
    InvalidDefaultImage,
    #[error("network_policy must be a SPACE NetworkPolicyV1 JSON document SPACE accepts: {0}")]
    InvalidNetworkPolicy(String),
}

/// Parses the operator's SPACE network policy, with SPACE's own validation.
///
/// The error carries the parser's reason, which names the offending field;
/// a policy holds credential reference IDs, never secrets.
pub fn parse_network_policy(raw: &str) -> Result<NetworkPolicyV1, ConfigError> {
    serde_json::from_str(raw).map_err(|error| ConfigError::InvalidNetworkPolicy(error.to_string()))
}

/// Validated base URL of the SPACE native API.
///
/// Parsed once at the CLI/environment boundary. The URL may carry
/// query parameters, so this type has no `Display` and its `Debug` prints only
/// [`SpaceApiEndpoint::origin_for_log`]; the full URL is reachable only through
/// [`SpaceApiEndpoint::as_url`].
#[derive(Clone, PartialEq, Eq)]
pub struct SpaceApiEndpoint(Url);

impl SpaceApiEndpoint {
    /// Parses an `http://` or `https://` URL that names a host.
    ///
    /// The error deliberately omits the rejected input and the parser's reason
    /// so a malformed URL carrying a credential is never echoed.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        Self::parse_with_transport(raw, false)
    }

    /// Allow plaintext beyond loopback only for explicitly opted-in local development.
    pub fn parse_with_transport(raw: &str, allow_insecure_http: bool) -> Result<Self, ConfigError> {
        let raw = raw.trim();
        // The URL parser drops ASCII tabs and newlines wherever they appear, so
        // `https://\t/path` would name the host `path`.
        if raw.contains(|c: char| c.is_ascii_control()) {
            return Err(ConfigError::InvalidSpaceApiEndpoint);
        }
        // The URL parser follows the WHATWG rules for `http` and `https`, which
        // accept a missing `//` and skip extra slashes (`https:///path` names
        // the host `path`). Require the authority to follow the scheme directly.
        let authority = raw
            .strip_prefix("https://")
            .or_else(|| raw.strip_prefix("http://"))
            .ok_or(ConfigError::InvalidSpaceApiEndpoint)?;
        if authority.starts_with(['/', '\\']) {
            return Err(ConfigError::InvalidSpaceApiEndpoint);
        }
        let url = Url::parse(raw).map_err(|_| ConfigError::InvalidSpaceApiEndpoint)?;
        let loopback = match url.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if url.host_str().is_none_or(str::is_empty)
            || !url.username().is_empty()
            || url.password().is_some()
            || (url.scheme() == "http" && !loopback && !allow_insecure_http)
        {
            return Err(ConfigError::InvalidSpaceApiEndpoint);
        }
        Ok(Self(url))
    }

    /// Returns the full endpoint URL, including path and query.
    #[must_use]
    pub fn as_url(&self) -> &Url {
        &self.0
    }

    /// Returns `scheme://host[:port]` for diagnostics, without userinfo, path,
    /// query or fragment. The port appears only when it is not the scheme's
    /// default.
    #[must_use]
    pub fn origin_for_log(&self) -> String {
        self.0.origin().ascii_serialization()
    }
}

impl FromStr for SpaceApiEndpoint {
    type Err = ConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::parse(raw)
    }
}

impl fmt::Debug for SpaceApiEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SpaceApiEndpoint")
            .field(&self.origin_for_log())
            .finish()
    }
}

/// Configuration supplied by CLI flags or environment variables so each
/// deployment environment (local, experimental, demo) injects its own Unix
/// socket path and SPACE native API endpoint.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    /// Local Unix domain socket path where the gRPC `ComputeDriver` listens.
    pub socket_path: PathBuf,
    /// Base URL for the SPACE native API (for example `https://api.space.example`).
    pub space_api_endpoint: SpaceApiEndpoint,
    /// Default SPACE sandbox template advertised in `GetCapabilities`.
    pub default_image: String,
    /// Opt in to substituting the operator's pin for other revisions of
    /// the same template. This never allows a different template to run.
    pub admit_default_image_revisions: bool,
    /// Whether the OpenShell Gateway manages sandbox stop/start across restarts.
    ///
    /// Advertising `true` makes the Gateway call `StopSandbox` on graceful
    /// shutdown and `StartSandbox` for persisted running sandboxes on startup.
    /// It stays `false` until the driver implements both.
    pub gateway_manages_lifecycle: bool,
    /// Validated gateway transport. Absent means no configuration admission.
    pub gateway_endpoint: Option<tonic::transport::Endpoint>,
    pub session_store: Option<crate::session_store::SessionStore>,
    /// Static policy for deployments without configuration sync.
    pub network_policy: NetworkPolicyV1,
    /// Hosts every synced policy without HTTP rules allows, such as where
    /// the sandbox image's tools download their binaries.
    pub baseline_allow_domains: Vec<crate::policy::BaselineAllow>,
}

impl DriverConfig {
    /// Constructs a [`DriverConfig`] with the default sandbox image and with
    /// Gateway-managed lifecycle off.
    #[must_use]
    pub fn new(socket_path: PathBuf, space_api_endpoint: SpaceApiEndpoint) -> Self {
        Self {
            socket_path,
            space_api_endpoint,
            default_image: DEFAULT_SANDBOX_IMAGE.to_owned(),
            admit_default_image_revisions: false,
            gateway_manages_lifecycle: false,
            gateway_endpoint: None,
            session_store: None,
            network_policy: NetworkPolicyV1::deny_all(),
            baseline_allow_domains: Vec::new(),
        }
    }

    /// Validates the fields that are not already validated by their type.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.socket_path.as_os_str().is_empty() {
            return Err(ConfigError::EmptySocketPath);
        }
        if self.default_image.trim().is_empty() {
            return Err(ConfigError::EmptyDefaultImage);
        }
        // A sandbox that names no image is created from this one, so a value
        // SPACE cannot resolve is refused at startup rather than at create.
        if self.default_image.parse::<TemplateReference>().is_err() {
            return Err(ConfigError::InvalidDefaultImage);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
