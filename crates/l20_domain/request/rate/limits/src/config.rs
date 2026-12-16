//! Where a process reads its request-rate limit settings: three environment
//! variables, read once at startup.
//!
//! | Variable | Unset or blank | Otherwise |
//! |---|---|---|
//! | [`MODE_ENV`] | off | `off`, `observe` or `enforce`; anything else is an error |
//! | [`STORE_URL_ENV`] | no store | the bucket store's URL |
//! | [`LIMITS_ENV`] | the default limits | a limits document; one that doesn't parse is an error |
//!
//! Off reads nothing else, so a bad limits document never stops a process
//! that doesn't limit.

use pplx_space_env_vars::{Environment, ProcessEnvironment};

use crate::{RateLimitMode, RequestRateLimits};

pub const MODE_ENV: &str = "SPACE_API_RATE_LIMIT_MODE";
pub const STORE_URL_ENV: &str = "SPACE_SHARED_VALKEY_URL";
pub const LIMITS_ENV: &str = "SPACE_API_REQUEST_RATE_LIMITS";

/// A process's request-rate limit settings. The default is off.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RequestRateLimitConfig {
    pub mode: RateLimitMode,
    /// The bucket store's URL, trimmed; `None` when unset or blank.
    pub store_url: Option<String>,
    pub limits: RequestRateLimits,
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
        let store_url = read(env, STORE_URL_ENV)?.trim().to_owned();
        let limits = match read(env, LIMITS_ENV)? {
            raw if raw.trim().is_empty() => RequestRateLimits::default(),
            raw => RequestRateLimits::parse(&raw).map_err(error(LIMITS_ENV))?,
        };
        Ok(Self {
            mode,
            store_url: (!store_url.is_empty()).then_some(store_url),
            limits,
        })
    }
}

/// A variable's value, empty when unset. A value that isn't Unicode is an
/// error rather than unset, so a mangled setting isn't silently dropped.
fn read(env: &dyn Environment, var: &'static str) -> Result<String, RequestRateLimitConfigError> {
    match env.var(var) {
        Ok(value) => Ok(value),
        Err(std::env::VarError::NotPresent) => Ok(String::new()),
        Err(bad @ std::env::VarError::NotUnicode(_)) => Err(error(var)(bad.to_string())),
    }
}

fn error(var: &'static str) -> impl Fn(String) -> RequestRateLimitConfigError {
    move |message| RequestRateLimitConfigError { var, message }
}

#[cfg(test)]
mod tests;
