pub use pplx_space_federated_identity::{
    DEFAULT_FEDERATED_IDENTITY_ISSUER, FederatedIdentityPolicy, FederatedIdentityPolicyError,
};

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct FederatedIdentityConfig {
    pub enabled: bool,
    pub policy: FederatedIdentityPolicy,
}

impl FederatedIdentityConfig {
    /// `enabled` is whether the host enables federated identity, which api
    /// decides with its `federated-identity` feature.
    pub fn from_env(enabled: bool) -> Result<Self, FederatedIdentityPolicyError> {
        Ok(Self {
            enabled,
            policy: FederatedIdentityPolicy::from_env()?,
        })
    }

    pub fn disabled() -> Self {
        Self {
            enabled: false,
            policy: FederatedIdentityPolicy::default(),
        }
    }
}

#[cfg(test)]
mod tests;
