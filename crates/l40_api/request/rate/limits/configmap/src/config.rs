//! Which ConfigMap holds the limits and which Deployments read it.

use pplx_space_env_vars::{Environment, ProcessEnvironment};

/// The ConfigMap holding the limits; unset or blank means none is kept.
pub const CONFIGMAP_ENV: &str = "SPACE_API_RATE_LIMITS_CONFIGMAP";
/// The Deployments rotated after a change, comma separated.
pub const DEPLOYMENTS_ENV: &str = "SPACE_API_RATE_LIMITS_DEPLOYMENTS";
/// The namespace of both; unset or blank means the client's default.
pub const NAMESPACE_ENV: &str = "POD_NAMESPACE";
/// The Deployments rotated when [`DEPLOYMENTS_ENV`] is unset or blank.
pub const DEFAULT_DEPLOYMENTS: &str = "space-api";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitsStoreConfig {
    pub configmap: String,
    /// Never empty.
    pub deployments: Vec<String>,
    /// `None`: the Kubernetes client's default namespace.
    pub namespace: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{var}: {message}")]
pub struct LimitsStoreConfigError {
    pub var: &'static str,
    pub message: String,
}

impl LimitsStoreConfig {
    /// The process's settings; `None` when no ConfigMap is named.
    pub fn from_env() -> Result<Option<Self>, LimitsStoreConfigError> {
        Self::from_environment(&ProcessEnvironment)
    }

    pub fn from_environment(env: &dyn Environment) -> Result<Option<Self>, LimitsStoreConfigError> {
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
            return Err(LimitsStoreConfigError {
                var: DEPLOYMENTS_ENV,
                message: "names no Deployment".to_owned(),
            });
        }
        let namespace = read(env, NAMESPACE_ENV)?;
        Ok(Some(Self {
            configmap,
            deployments,
            namespace: (!namespace.is_empty()).then_some(namespace),
        }))
    }
}

/// A variable's trimmed value, empty when unset. A value that isn't Unicode
/// is an error rather than unset, so a mangled setting isn't silently dropped.
fn read(env: &dyn Environment, var: &'static str) -> Result<String, LimitsStoreConfigError> {
    match env.var(var) {
        Ok(value) => Ok(value.trim().to_owned()),
        Err(std::env::VarError::NotPresent) => Ok(String::new()),
        Err(bad @ std::env::VarError::NotUnicode(_)) => Err(LimitsStoreConfigError {
            var,
            message: bad.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests;
