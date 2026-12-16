//! Every request-rate limit setting a process reads from its environment,
//! read once at startup. space-api reads its limiter's settings
//! ([`RequestRateLimitConfig`]); the admin API reads where the editor keeps
//! the limits ([`LimitsStoreConfig`]).
//!
//! | Variable | Unset or blank | Otherwise |
//! |---|---|---|
//! | [`MODE_ENV`] | off | `off`, `observe` or `enforce`; anything else is an error |
//! | [`STORE_URL_ENV`] | no store | the bucket store's URL |
//! | [`LIMITS_ENV`] | the default limits | a limits document; one that doesn't parse is an error |
//! | [`CONFIGMAP_ENV`] | no editor | the ConfigMap holding the limits |
//! | [`DEPLOYMENTS_ENV`] | [`DEFAULT_DEPLOYMENTS`] | the Deployments a save rotates, comma separated |
//!
//! Off reads nothing else, so a bad limits document never stops a process
//! that doesn't limit.

use pplx_space_env_vars::{Environment, ProcessEnvironment};

use crate::{ParseLimitsError, ParseRateLimitModeError, RateLimitMode, RequestRateLimits};

pub const MODE_ENV: &str = "SPACE_API_RATE_LIMIT_MODE";
pub const STORE_URL_ENV: &str = "SPACE_SHARED_VALKEY_URL";
pub const LIMITS_ENV: &str = "SPACE_API_REQUEST_RATE_LIMITS";
/// The ConfigMap holding the limits; unset or blank means none is kept.
pub const CONFIGMAP_ENV: &str = "SPACE_API_RATE_LIMITS_CONFIGMAP";
/// The Deployments rotated after a change, comma separated.
pub const DEPLOYMENTS_ENV: &str = "SPACE_API_RATE_LIMITS_DEPLOYMENTS";
/// The Deployments rotated when [`DEPLOYMENTS_ENV`] is unset or blank.
pub const DEFAULT_DEPLOYMENTS: &str = "space-api";

/// A process's request-rate limit settings. The default is off.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RequestRateLimitConfig {
    pub mode: RateLimitMode,
    /// The bucket store's URL, trimmed; `None` when unset or blank.
    pub store_url: Option<String>,
    pub limits: RequestRateLimits,
}

/// Which ConfigMap holds the limits and which Deployments read it, both in
/// the Kubernetes client's namespace (in a pod, its own). It always names at
/// least one Deployment: the fields are private so only [`Self::new`] and
/// [`Self::from_environment`], which check that, build one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitsStoreConfig {
    configmap: String,
    deployments: Vec<String>,
}

/// A setting that doesn't parse. Each variant names its variable
/// ([`Self::var`]) and displays as `<variable>: <why>`.
#[derive(Debug, thiserror::Error)]
pub enum RequestRateLimitConfigError {
    #[error("{var}: the value is not valid Unicode")]
    NotUnicode { var: &'static str },
    #[error("{}: {source}", MODE_ENV)]
    Mode {
        #[source]
        source: ParseRateLimitModeError,
    },
    #[error("{}: {source}", LIMITS_ENV)]
    Limits {
        #[source]
        source: ParseLimitsError,
    },
    #[error("{}: names no Deployment", DEPLOYMENTS_ENV)]
    NoDeployments,
}

impl RequestRateLimitConfigError {
    /// The variable whose value didn't parse.
    pub const fn var(&self) -> &'static str {
        match self {
            Self::NotUnicode { var } => var,
            Self::Mode { .. } => MODE_ENV,
            Self::Limits { .. } => LIMITS_ENV,
            Self::NoDeployments => DEPLOYMENTS_ENV,
        }
    }
}

impl RequestRateLimitConfig {
    /// [`Self::from_environment`] over the process environment.
    pub fn from_env() -> Result<Self, RequestRateLimitConfigError> {
        Self::from_environment(&ProcessEnvironment)
    }

    pub fn from_environment(env: &dyn Environment) -> Result<Self, RequestRateLimitConfigError> {
        let mode: RateLimitMode = read(env, MODE_ENV)?
            .parse()
            .map_err(|source| RequestRateLimitConfigError::Mode { source })?;
        if mode == RateLimitMode::Off {
            return Ok(Self::default());
        }
        let store_url = read(env, STORE_URL_ENV)?;
        let limits = RequestRateLimits::parse(&read(env, LIMITS_ENV)?)
            .map_err(|source| RequestRateLimitConfigError::Limits { source })?;
        Ok(Self {
            mode,
            store_url: (!store_url.is_empty()).then_some(store_url),
            limits,
        })
    }
}

impl LimitsStoreConfig {
    /// The ConfigMap `configmap`, rotating `deployments` after a change;
    /// refused if `deployments` is empty.
    pub fn new(
        configmap: impl Into<String>,
        deployments: Vec<String>,
    ) -> Result<Self, RequestRateLimitConfigError> {
        if deployments.is_empty() {
            return Err(RequestRateLimitConfigError::NoDeployments);
        }
        Ok(Self {
            configmap: configmap.into(),
            deployments,
        })
    }

    /// The process's settings; `None` when no ConfigMap is named.
    pub fn from_env() -> Result<Option<Self>, RequestRateLimitConfigError> {
        Self::from_environment(&ProcessEnvironment)
    }

    pub fn from_environment(
        env: &dyn Environment,
    ) -> Result<Option<Self>, RequestRateLimitConfigError> {
        let configmap = read(env, CONFIGMAP_ENV)?;
        if configmap.is_empty() {
            return Ok(None);
        }
        let deployments = read(env, DEPLOYMENTS_ENV)?;
        let deployments = if deployments.is_empty() {
            DEFAULT_DEPLOYMENTS
        } else {
            &deployments
        }
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect();
        Self::new(configmap, deployments).map(Some)
    }

    /// The ConfigMap holding the limits.
    pub fn configmap(&self) -> &str {
        &self.configmap
    }

    /// The Deployments rotated after a change; never empty.
    pub fn deployments(&self) -> &[String] {
        &self.deployments
    }

    /// The ConfigMap and the Deployments, for a caller that keeps them.
    pub fn into_parts(self) -> (String, Vec<String>) {
        (self.configmap, self.deployments)
    }
}

/// A variable's trimmed value, empty when unset. A value that isn't Unicode
/// is an error rather than unset, so a mangled setting isn't silently dropped.
fn read(env: &dyn Environment, var: &'static str) -> Result<String, RequestRateLimitConfigError> {
    match env.var(var) {
        Ok(value) => Ok(value.trim().to_owned()),
        Err(std::env::VarError::NotPresent) => Ok(String::new()),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(RequestRateLimitConfigError::NotUnicode { var })
        }
    }
}

#[cfg(test)]
mod tests;
