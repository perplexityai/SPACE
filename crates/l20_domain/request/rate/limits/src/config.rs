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

use crate::{RateLimitMode, RequestRateLimits};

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
/// the Kubernetes client's namespace (in a pod, its own).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitsStoreConfig {
    pub configmap: String,
    /// Never empty.
    pub deployments: Vec<String>,
}

/// A setting that doesn't parse, by variable.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{var}: {message}")]
pub struct RequestRateLimitConfigError {
    pub var: &'static str,
    pub message: String,
}

impl RequestRateLimitConfig {
    /// [`Self::from_environment`] over the process environment.
    pub fn from_env() -> Result<Self, RequestRateLimitConfigError> {
        Self::from_environment(&ProcessEnvironment)
    }

    pub fn from_environment(env: &dyn Environment) -> Result<Self, RequestRateLimitConfigError> {
        let mode = RateLimitMode::parse(&read(env, MODE_ENV)?).map_err(error(MODE_ENV))?;
        if mode == RateLimitMode::Off {
            return Ok(Self::default());
        }
        let store_url = read(env, STORE_URL_ENV)?;
        let limits =
            RequestRateLimits::parse(&read(env, LIMITS_ENV)?).map_err(error(LIMITS_ENV))?;
        Ok(Self {
            mode,
            store_url: (!store_url.is_empty()).then_some(store_url),
            limits,
        })
    }
}

impl LimitsStoreConfig {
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
        let deployments: Vec<String> = if deployments.is_empty() {
            DEFAULT_DEPLOYMENTS
        } else {
            &deployments
        }
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect();
        if deployments.is_empty() {
            return Err(error(DEPLOYMENTS_ENV)("names no Deployment".to_owned()));
        }
        Ok(Some(Self {
            configmap,
            deployments,
        }))
    }
}

/// A variable's trimmed value, empty when unset. A value that isn't Unicode
/// is an error rather than unset, so a mangled setting isn't silently dropped.
fn read(env: &dyn Environment, var: &'static str) -> Result<String, RequestRateLimitConfigError> {
    match env.var(var) {
        Ok(value) => Ok(value.trim().to_owned()),
        Err(std::env::VarError::NotPresent) => Ok(String::new()),
        Err(bad @ std::env::VarError::NotUnicode(_)) => Err(error(var)(bad.to_string())),
    }
}

fn error(var: &'static str) -> impl Fn(String) -> RequestRateLimitConfigError {
    move |message| RequestRateLimitConfigError { var, message }
}

#[cfg(test)]
mod tests;
