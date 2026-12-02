//! The API's sandbox metric vocabulary that substrate operations carry.

mod client_id;

pub use client_id::{ClientIdTag, request_client_id, scope_request_client_id};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum SandboxApiSurface {
    Native,
    Ecw,
}

impl SandboxApiSurface {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Ecw => "ecw",
        }
    }
}

impl std::fmt::Display for SandboxApiSurface {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bounded client classification. Deployments map client identifiers to these
/// classes; raw client identifiers never become metric tags.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ClientClass {
    Interactive,
    Cron,
    Other,
}

impl ClientClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Cron => "cron",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("client class must be interactive, cron, or other")]
pub struct ParseClientClassError;

impl std::str::FromStr for ClientClass {
    type Err = ParseClientClassError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "interactive" => Ok(Self::Interactive),
            "cron" => Ok(Self::Cron),
            "other" => Ok(Self::Other),
            _ => Err(ParseClientClassError),
        }
    }
}

impl std::fmt::Display for ClientClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct SandboxApiMetricIdentity {
    pub op: &'static str,
    pub surface: SandboxApiSurface,
    /// Coarse connecting-client classification. Only the reconnect retry-storm
    /// metric reads this; the shared `api_identity_tags` ignores it.
    /// Defaults to [`ClientClass::Other`]; the connect entrypoints stamp the
    /// real class from `X-Client-ID` via [`Self::with_client_class`].
    pub client_class: ClientClass,
    /// Bounded calling-client ID, emitted as `client_id` on every API metric
    /// built from this identity. Defaults to [`ClientIdTag::UNKNOWN`], which
    /// falls back to the request's [`scope_request_client_id`]; the route
    /// middleware and the connect entrypoint stamp it via
    /// [`Self::with_client_id`].
    pub client_id: ClientIdTag,
}

impl SandboxApiMetricIdentity {
    pub const fn new(op: &'static str, surface: SandboxApiSurface) -> Self {
        Self {
            op,
            surface,
            client_class: ClientClass::Other,
            client_id: ClientIdTag::UNKNOWN,
        }
    }

    pub const fn native(op: &'static str) -> Self {
        Self::new(op, SandboxApiSurface::Native)
    }

    pub const fn ecw(op: &'static str) -> Self {
        Self::new(op, SandboxApiSurface::Ecw)
    }

    /// Stamp the coarse connecting-client class onto the identity, leaving
    /// `op`/`surface` untouched. Used at the reconnect entrypoints so the
    /// retry-storm metric can split interactive vs cron traffic.
    pub const fn with_client_class(mut self, client_class: ClientClass) -> Self {
        self.client_class = client_class;
        self
    }

    /// Stamp the bounded connecting-client ID onto the identity, leaving every
    /// other field untouched. Used at the reconnect entrypoint so the
    /// reconnect metrics can name the caller, not only its class.
    pub const fn with_client_id(mut self, client_id: ClientIdTag) -> Self {
        self.client_id = client_id;
        self
    }
}
