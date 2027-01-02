//! Operator egress profiles: their [`ENV_VAR`] configuration, the selection
//! grammar, and composition onto a network policy.
//!
//! Everything here is pure. The caller reads the environment, the request
//! header and the saved selection, and records each result.

use std::collections::{BTreeMap, BTreeSet};

use pplx_space_net_common::tls_interception_exemptions::{self, TlsInterceptionExemptions};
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
#[error("profile names must contain 1 to 255 lowercase letters, digits, or hyphens")]
pub struct InvalidProfileName;

impl TryFrom<String> for ProfileName {
    type Error = InvalidProfileName;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty()
            || value.len() > 255
            || !value
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err(InvalidProfileName);
        }
        Ok(Self(value))
    }
}

#[test]
fn profile_index_keys_are_bounded() {
    ProfileName::try_from("a".repeat(255)).unwrap();
    ProfileName::try_from("a".repeat(256)).unwrap_err();
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EgressProfile {
    #[serde(default)]
    default: bool,
    allow: Vec<EgressAllowV1>,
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
                    if profile.allow.is_empty() && !profile.tls_interception_exemptions.is_empty() {
                        return Err(de::Error::custom("withdrawn profile cannot exempt TLS"));
                    }
                    if profile.allow.iter().any(|rule| {
                        matches!(rule.destination(), EgressDestinationV1::WildcardDomain(_))
                            && rule.ports().is_empty()
                    }) || profile
                        .tls_interception_exemptions
                        .iter()
                        .any(|d| matches!(d, EgressDestinationV1::WildcardDomain(_)))
                    {
                        return Err(de::Error::custom(
                            "wildcards require bounded allow ports and cannot exempt TLS",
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

/// Keep the organization limit independent. Concatenating allow lists would
/// turn two necessary permissions into alternatives.
pub struct BoundedEgress<'a> {
    organization: &'a NetworkPolicyV1,
    projected: NetworkPolicyV1,
    direct: bool,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TcpAdmissionError {
    #[error("destination denied")]
    Denied,
    #[error("policy requires a policy-aware gateway")]
    Unsupported,
}

fn supports_direct(policy: &NetworkPolicyV1) -> bool {
    let egress = &policy.egress;
    policy.tls_interception.is_off()
        && policy.network_credential_rules.is_empty()
        && policy.tls_interception_exemptions.is_empty()
        && !policy.has_egress_forward_rules()
        && [egress.allow_counts(), egress.deny_counts()]
            .iter()
            .all(|c| c.domains == 0 && c.wildcard_domains == 0)
}

impl BoundedEgress<'_> {
    /// Admission for a pinned numeric TCP peer without a DNS or TLS gateway.
    pub fn authorize_tcp(
        &self,
        destination: std::net::SocketAddrV4,
    ) -> Result<(), TcpAdmissionError> {
        let ip = destination.ip();
        if pplx_space_net_common::reserved_dns_upstream::RESERVED_DNS_PEERS.contains(ip) {
            return Err(TcpAdmissionError::Unsupported);
        }
        if destination.port() == 0
            || ip.octets()[0] == 0
            || ip.is_multicast()
            || ip.is_broadcast()
            || ip.is_link_local()
        {
            return Err(TcpAdmissionError::Denied);
        }
        if !self.direct {
            return Err(TcpAdmissionError::Unsupported);
        }
        for policy in [self.organization, &self.projected] {
            if !policy
                .egress_decision_for_socket(destination.into(), false)
                .is_allowed()
            {
                return Err(TcpAdmissionError::Denied);
            }
        }
        Ok(())
    }
}

/// A resolved selection, never the entire configuration by accident.
#[derive(Default)]
pub struct SelectedEgressProfiles(EgressProfiles);

impl SelectedEgressProfiles {
    /// Supply the original tenant or inherited policy, never a gateway
    /// projection. Direct connections receive no DNS service allowances.
    pub fn bounded<'a>(
        &self,
        organization: &'a NetworkPolicyV1,
        base: &NetworkPolicyV1,
    ) -> BoundedEgress<'a> {
        let projected = self.0.compose(base, std::convert::identity);
        BoundedEgress {
            organization,
            direct: supports_direct(organization) && supports_direct(&projected),
            projected,
        }
    }
}

impl EgressProfiles {
    pub fn selected(
        &self,
        selection: &EgressProfileSelection,
    ) -> Result<SelectedEgressProfiles, UnconfiguredSavedProfile> {
        self.resolve(selection).map(SelectedEgressProfiles)
    }

    /// Stable per-source fingerprints shared by refresh and activation.
    pub fn revisions(&self) -> Result<BTreeMap<String, String>, serde_json::Error> {
        use sha2::{Digest, Sha256};
        self.0
            .iter()
            .map(|(name, profile)| {
                let bytes = serde_json::to_value(profile)?.to_string();
                Ok((name.0.clone(), hex::encode(Sha256::digest(bytes))))
            })
            .collect()
    }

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

    /// Refresh keeps missing names bound but grants only configured contributions.
    pub fn available(&self, selection: &EgressProfileSelection) -> Self {
        Self(
            selection
                .names
                .iter()
                .filter_map(|name| {
                    self.0
                        .get_key_value(name)
                        .map(|(k, v)| (k.clone(), v.clone()))
                })
                .collect(),
        )
    }

    /// An explicit empty allow list withdraws the contribution without losing
    /// its saved binding. A missing definition is not evidence of withdrawal.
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
                if !policy.egress.allow.contains(destination)
                    && (destination.ports().is_empty()
                        || policy.default_action() == EgressDefaultAction::Deny)
                {
                    policy.egress.allow.push(destination.clone());
                }
            }
            for destination in &profile.tls_interception_exemptions {
                if !policy.tls_interception_exemptions.contains(destination) {
                    policy.tls_interception_exemptions.push(destination.clone());
                }
            }
        }
        // Template policies bypass ECW translation; profile hostnames still need DNS.
        if self.0.values().any(|profile| !profile.allow.is_empty())
            && policy.default_action() == EgressDefaultAction::Deny
        {
            policy.egress.allow = dns_resolver_allows(policy.egress.allow);
        }
        policy
    }

    /// Project the selected profiles and deployment exemptions in enforcement
    /// order. A tenant policy replaces the template. Preserve `None` for pure
    /// inheritance so a future template edit still reaches this sandbox.
    /// Keep the original inputs, not this projection, for the next refresh.
    pub fn project_override(
        &self,
        tenant: Option<NetworkPolicyV1>,
        template: Option<&NetworkPolicyV1>,
        exemptions: Option<&TlsInterceptionExemptions>,
        dns_resolver_allows: fn(Vec<EgressAllowV1>) -> Vec<EgressAllowV1>,
    ) -> Result<Option<NetworkPolicyV1>, NoTemplatePolicy> {
        let composed = self.compose_override(tenant, template, dns_resolver_allows)?;
        Ok(tls_interception_exemptions::compose(
            exemptions, composed, template,
        ))
    }

    pub fn compose_override(
        &self,
        policy: Option<NetworkPolicyV1>,
        template: Option<&NetworkPolicyV1>,
        dns_resolver_allows: fn(Vec<EgressAllowV1>) -> Vec<EgressAllowV1>,
    ) -> Result<Option<NetworkPolicyV1>, NoTemplatePolicy> {
        if self.0.values().all(|profile| profile.allow.is_empty()) {
            return Ok(policy);
        }
        // An explicit tenant replacement takes precedence over the template base.
        let base = policy.as_ref().or(template).ok_or(NoTemplatePolicy)?;
        Ok(Some(self.compose(base, dns_resolver_allows)))
    }
}

#[cfg(test)]
mod tests;
