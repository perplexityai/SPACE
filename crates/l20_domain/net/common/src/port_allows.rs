//! Port-scoped domain allows: TCP egress to one exact domain on listed ports.
//!
//! A domain in `egress.allow` admits every port. A port allow admits only the
//! ports it lists, so a caller that asks for `host:443` gets exactly that.
//! For DNS it counts as a domain allow: reserved DNS answers for the domain
//! and its answers attribute addresses to it. Admission checks the port.

#[cfg(feature = "serde")]
use serde::{Deserialize, Deserializer, Serialize, de};

use crate::{DomainName, EgressDefaultAction, NetworkPolicyValidationError, proto};

/// The most port allows one policy carries.
pub const MAX_EGRESS_PORT_ALLOWS: usize = 256;
/// The most ports one port allow lists.
pub const MAX_PORTS_PER_ALLOW: usize = 64;

/// TCP egress to `domain` on `ports` only. Readers keep `ports` sorted and
/// free of duplicates, so equal grants have equal bytes and hash.
#[cfg_attr(feature = "serde", derive(Serialize))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EgressPortAllowV1 {
    pub domain: DomainName,
    pub ports: Vec<u16>,
}

impl EgressPortAllowV1 {
    /// A grant for `ports` on `domain`, sorted and without duplicates.
    pub fn new(
        domain: DomainName,
        mut ports: Vec<u16>,
    ) -> Result<Self, NetworkPolicyValidationError> {
        ports.sort_unstable();
        ports.dedup();
        if ports.len() > MAX_PORTS_PER_ALLOW || ports.first().is_none_or(|first| *first == 0) {
            return Err(NetworkPolicyValidationError::InvalidPortAllowPorts(
                domain.to_string(),
            ));
        }
        Ok(Self { domain, ports })
    }

    pub fn allows(&self, domain: &DomainName, port: u16) -> bool {
        self.domain == *domain && self.ports.binary_search(&port).is_ok()
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for EgressPortAllowV1 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Helper {
            domain: DomainName,
            ports: Vec<u16>,
        }

        let helper = Helper::deserialize(deserializer)?;
        Self::new(helper.domain, helper.ports).map_err(de::Error::custom)
    }
}

impl TryFrom<&proto::EgressPortAllowV1> for EgressPortAllowV1 {
    type Error = NetworkPolicyValidationError;

    fn try_from(value: &proto::EgressPortAllowV1) -> Result<Self, Self::Error> {
        let domain = value.domain.parse::<DomainName>()?;
        let ports = value
            .ports
            .iter()
            .map(|port| u16::try_from(*port))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| {
                NetworkPolicyValidationError::InvalidPortAllowPorts(value.domain.clone())
            })?;
        Self::new(domain, ports)
    }
}

impl From<&EgressPortAllowV1> for proto::EgressPortAllowV1 {
    fn from(value: &EgressPortAllowV1) -> Self {
        Self {
            domain: value.domain.to_string(),
            ports: value.ports.iter().copied().map(u32::from).collect(),
        }
    }
}

/// Checks a policy's port allows and sorts them by domain. Under default
/// allow every port is already admitted, so a port allow there means the
/// writer expected a restriction it would not get.
pub(crate) fn validate(
    default_action: EgressDefaultAction,
    allows: &mut [EgressPortAllowV1],
) -> Result<(), NetworkPolicyValidationError> {
    if allows.is_empty() {
        return Ok(());
    }
    if default_action.allows_egress() {
        return Err(NetworkPolicyValidationError::PortAllowsRequireDefaultDeny);
    }
    if allows.len() > MAX_EGRESS_PORT_ALLOWS {
        return Err(NetworkPolicyValidationError::TooManyPortAllows);
    }
    allows.sort_unstable_by(|left, right| left.domain.as_str().cmp(right.domain.as_str()));
    if let Some([first, _]) = allows
        .windows(2)
        .find(|pair| matches!(pair, [left, right] if left.domain == right.domain))
    {
        return Err(NetworkPolicyValidationError::DuplicatePortAllow(
            first.domain.to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
