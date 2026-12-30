//! Operator egress profiles: their [`ENV_VAR`] configuration, the selection
//! grammar, and composition onto a network policy.
//!
//! Everything here is pure. The caller reads the environment, the request
//! header and the saved selection, and records each result.

use std::collections::{BTreeMap, BTreeSet};

use pplx_space_net_common::{
    EgressAllowV1, EgressDefaultAction, EgressDestinationV1, NetworkPolicyV1,
};
use serde::{Deserialize, Deserializer, Serialize, de};

pub const ENV_VAR: &str = "SPACE_EGRESS_PROFILES";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct EgressProfiles(BTreeMap<ProfileName, EgressProfile>);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EgressProfileSelection {
    names: BTreeSet<ProfileName>,
}

impl EgressProfileSelection {
    /// A saved selection, read back from the names it was stored as.
    pub fn from_persisted(names: Vec<String>) -> Result<Self, InvalidProfileName> {
        let names = names
            .into_iter()
            .map(ProfileName::try_from)
            .collect::<Result<_, _>>()?;
        Ok(Self { names })
    }

    pub fn as_names(&self) -> Vec<&str> {
        self.names.iter().map(|name| name.0.as_str()).collect()
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// This selection plus `additions`, and the names `additions` contributed.
    pub fn extend_with(&self, additions: &Self) -> (Self, Self) {
        let added: BTreeSet<_> = additions.names.difference(&self.names).cloned().collect();
        let mut names = self.names.clone();
        names.extend(added.iter().cloned());
        (Self { names }, Self { names: added })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String")]
struct ProfileName(String);

#[derive(Debug, thiserror::Error)]
#[error("profile names must contain only lowercase letters, digits, and hyphens")]
pub struct InvalidProfileName;

impl TryFrom<String> for ProfileName {
    type Error = InvalidProfileName;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty()
            || !value
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err(InvalidProfileName);
        }
        Ok(Self(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EgressProfile {
    #[serde(default)]
    default: bool,
    allow: Vec<EgressDestinationV1>,
    #[serde(default)]
    tls_interception_exemptions: Vec<EgressDestinationV1>,
}

// Deserialize entries directly: a JSON Value or map would erase duplicate names.
impl<'de> Deserialize<'de> for EgressProfiles {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ProfilesVisitor;
        impl<'de> de::Visitor<'de> for ProfilesVisitor {
            type Value = EgressProfiles;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object of named egress profiles")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut profiles = BTreeMap::new();
                while let Some((name, profile)) = map.next_entry::<ProfileName, EgressProfile>()? {
                    if profile.allow.is_empty() {
                        return Err(de::Error::custom("profile allow must not be empty"));
                    }
                    if profile
                        .allow
                        .iter()
                        .chain(&profile.tls_interception_exemptions)
                        .any(|d| {
                            !matches!(
                                d,
                                EgressDestinationV1::Ip(_)
                                    | EgressDestinationV1::Cidr(_)
                                    | EgressDestinationV1::Domain(_)
                            )
                        })
                    {
                        return Err(de::Error::custom(
                            "profiles accept only IP, CIDR, and exact domain destinations",
                        ));
                    }
                    if profiles.insert(name, profile).is_some() {
                        return Err(de::Error::custom("duplicate profile name"));
                    }
                }
                Ok(EgressProfiles(profiles))
            }
        }
        deserializer.deserialize_map(ProfilesVisitor)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EgressProfilesConfigError {
    #[error("{ENV_VAR} is not valid Unicode")]
    Environment(#[source] std::env::VarError),
    #[error("invalid {ENV_VAR}: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum EgressProfileSelectionError {
    #[error("X-Space-Egress-Profiles must be a space-separated list of +name or -name tokens")]
    InvalidRequest,
    #[error("unknown egress profile: {0}")]
    Unconfigured(String),
    #[error("X-Space-Egress-Profiles on a fork may only add profiles (+name)")]
    ForkRemoval,
}

/// A saved selection names a profile this process has no definition for.
#[derive(Debug, thiserror::Error)]
#[error("saved egress profile is not configured: {0}")]
pub struct UnconfiguredSavedProfile(pub String);

#[derive(Debug, thiserror::Error)]
#[error("cannot inherit network policy: sandbox has no template policy")]
pub struct NoTemplatePolicy;

impl EgressProfiles {
    /// Profiles from the [`ENV_VAR`] lookup result; none when it is unset.
    pub fn from_environment(
        value: Result<String, std::env::VarError>,
    ) -> Result<Self, EgressProfilesConfigError> {
        match value {
            Ok(raw) => Self::from_config(&raw),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(error) => Err(EgressProfilesConfigError::Environment(error)),
        }
    }

    pub fn from_config(raw: &str) -> Result<Self, EgressProfilesConfigError> {
        Ok(serde_json::from_str(raw)?)
    }

    pub fn select(
        &self,
        header: Option<&str>,
        federated: bool,
    ) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
        if !federated {
            return Ok(EgressProfileSelection::default());
        }
        let mut selected: BTreeSet<_> = self
            .0
            .iter()
            .filter(|(_, profile)| profile.default)
            .map(|(name, _)| name.clone())
            .collect();
        if let Some(header) = header {
            for (add, name) in self.parse_tokens(header, true)? {
                if add {
                    selected.insert(name);
                } else {
                    selected.remove(&name);
                }
            }
        }
        Ok(EgressProfileSelection { names: selected })
    }

    /// Profiles a fork adds to its source's saved selection. A fork reuses the
    /// source's effective policy and the uncomposed base is not stored, so a fork
    /// can add profiles but cannot remove one. Only the syntax is checked here:
    /// an exact retry must still replay after an operator removes a profile, so
    /// [`Self::ensure_configured`] runs only when a fork is admitted.
    pub fn parse_fork_additions(
        &self,
        header: Option<&str>,
    ) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
        let Some(header) = header else {
            return Ok(EgressProfileSelection::default());
        };
        let mut names = BTreeSet::new();
        for (add, name) in self.parse_tokens(header, false)? {
            if !add {
                return Err(EgressProfileSelectionError::ForkRemoval);
            }
            names.insert(name);
        }
        Ok(EgressProfileSelection { names })
    }

    /// Rejects names this process has no definition for.
    pub fn ensure_configured(
        &self,
        selection: &EgressProfileSelection,
    ) -> Result<(), EgressProfileSelectionError> {
        for name in &selection.names {
            self.require_configured(name)?;
        }
        Ok(())
    }

    fn require_configured(&self, name: &ProfileName) -> Result<(), EgressProfileSelectionError> {
        if self.0.contains_key(name) {
            return Ok(());
        }
        Err(EgressProfileSelectionError::Unconfigured(name.0.clone()))
    }

    fn parse_tokens(
        &self,
        header: &str,
        check_configured: bool,
    ) -> Result<Vec<(bool, ProfileName)>, EgressProfileSelectionError> {
        let mut seen = BTreeSet::new();
        let mut tokens = Vec::new();
        for token in header.split(' ') {
            let (add, raw_name) = if let Some(name) = token.strip_prefix('+') {
                (true, name)
            } else if let Some(name) = token.strip_prefix('-') {
                (false, name)
            } else {
                return Err(EgressProfileSelectionError::InvalidRequest);
            };
            let name = ProfileName::try_from(raw_name.to_owned())
                .map_err(|_| EgressProfileSelectionError::InvalidRequest)?;
            if !seen.insert(name.clone()) {
                return Err(EgressProfileSelectionError::InvalidRequest);
            }
            if check_configured {
                self.require_configured(&name)?;
            }
            tokens.push((add, name));
        }
        Ok(tokens)
    }

    /// The definitions of a saved selection's names. Fails on the first name
    /// this process has no definition for.
    pub fn resolve(
        &self,
        selection: &EgressProfileSelection,
    ) -> Result<Self, UnconfiguredSavedProfile> {
        selection
            .names
            .iter()
            .map(|name| {
                self.0
                    .get(name)
                    .cloned()
                    .map(|profile| (name.clone(), profile))
                    .ok_or_else(|| UnconfiguredSavedProfile(name.0.clone()))
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }

    /// `base` with these profiles' destinations. When any profile applies to a
    /// deny-by-default policy, `dns_resolver_allows` adds the resolvers the
    /// sandbox needs to look up profile hostnames.
    pub fn compose(
        &self,
        base: &NetworkPolicyV1,
        dns_resolver_allows: fn(Vec<EgressAllowV1>) -> Vec<EgressAllowV1>,
    ) -> NetworkPolicyV1 {
        let mut policy = base.clone();
        for profile in self.0.values() {
            for destination in &profile.allow {
                if !policy.egress.allow.iter().any(|allow| allow == destination) {
                    policy.egress.allow.push(destination.clone().into());
                }
            }
            for destination in &profile.tls_interception_exemptions {
                if !policy.tls_interception_exemptions.contains(destination) {
                    policy.tls_interception_exemptions.push(destination.clone());
                }
            }
        }
        // Template policies bypass ECW translation; profile hostnames still need DNS.
        if !self.0.is_empty() && policy.default_action() == EgressDefaultAction::Deny {
            policy.egress.allow = dns_resolver_allows(policy.egress.allow);
        }
        policy
    }

    pub fn compose_override(
        &self,
        policy: Option<NetworkPolicyV1>,
        template: Option<&NetworkPolicyV1>,
        dns_resolver_allows: fn(Vec<EgressAllowV1>) -> Vec<EgressAllowV1>,
    ) -> Result<Option<NetworkPolicyV1>, NoTemplatePolicy> {
        if self.0.is_empty() {
            return Ok(policy);
        }
        // An explicit tenant replacement takes precedence over the template base.
        let base = policy.as_ref().or(template).ok_or(NoTemplatePolicy)?;
        Ok(Some(self.compose(base, dns_resolver_allows)))
    }
}

#[cfg(test)]
mod tests;
