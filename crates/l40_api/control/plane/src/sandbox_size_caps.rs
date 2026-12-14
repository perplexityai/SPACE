//! Per-tenant sandbox size caps: the largest size, and optionally the only
//! sizes, a SPACE organization's creates may ask for.
//!
//! The rules come from `SPACE_API_SANDBOX_SIZE_CAPS`, a JSON object with an
//! optional `default` rule and per-organization `orgs` rules that replace it:
//!
//! ```json
//! {"default": {"max_size": "tier-b"},
//!  "orgs": {"<org-uuid>": {"max_size": "tier-c", "allowed_sizes": ["tier-a", "tier-b", "tier-c"]}}}
//! ```
//!
//! Unset, every create is unrestricted, as before. Rules name sizes from the
//! [`crate::sandbox_sizes`] catalog and compare on the catalog entry's vCPU
//! and memory, so a raw-resource create is held to the same bound as one that
//! names a size. A create that gives neither runs at its template's shape,
//! which operators control, and is not checked.
//!
//! A cap refuses a create with a 403 naming the tenant's limit; it never
//! lowers the request. Caps hold back tenant creates on the native and ECW
//! APIs; an operator's admin create resolves a named size but is not capped,
//! as it is not held to the organization's sandbox limit either.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use pplx_space_accounts::OrgId;
use pplx_space_public_api::SandboxResources;
use serde::Deserialize;

use crate::sandbox_sizes::{SandboxSize, SandboxSizeCatalog, SandboxSizeError};

#[cfg(test)]
mod tests;

const CAPS_ENV: &str = "SPACE_API_SANDBOX_SIZE_CAPS";

#[derive(Clone, Debug, Default)]
pub struct SandboxSizeCaps {
    default: Option<SizeCapRule>,
    orgs: Arc<BTreeMap<OrgId, SizeCapRule>>,
}

/// One tenant's limit. A rule with neither field is unrestricted, which lets
/// an organization opt out of the `default` rule.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct SizeCapRule {
    #[serde(default)]
    max_size: Option<String>,
    #[serde(default)]
    allowed_sizes: Option<Vec<String>>,
}

#[derive(Debug, thiserror::Error)]
pub enum SandboxSizeCapsConfigError {
    #[error("{CAPS_ENV} is not valid Unicode")]
    NonUnicode,
    #[error("invalid {CAPS_ENV}: {0}")]
    Invalid(#[source] serde_json::Error),
    #[error("invalid {CAPS_ENV}: organization {0} is listed more than once")]
    DuplicateOrg(OrgId),
    #[error("invalid {CAPS_ENV}: allowed_sizes for {0} is empty")]
    EmptyAllowedSizes(String),
}

/// The shape a create asks for, as the cap sees it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RequestedShape<'a> {
    Named(&'a SandboxSize),
    Resources(&'a SandboxResources),
    TemplateDefault,
}

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum SizeCapRefusal {
    #[error("size {size} is above this tenant's maximum size {max}")]
    SizeAboveMax { size: String, max: String },
    #[error(
        "{vcpu} vCPU / {memory_mib} MiB is above this tenant's maximum size {max} \
         ({max_vcpu} vCPU / {max_memory_mib} MiB)"
    )]
    ResourcesAboveMax {
        vcpu: RequestedValue,
        memory_mib: RequestedValue,
        max: String,
        max_vcpu: u32,
        max_memory_mib: u32,
    },
    #[error("size {size} is not in this tenant's allowed sizes: {allowed}")]
    SizeNotAllowed { size: String, allowed: String },
    #[error("resources must match one of this tenant's allowed sizes: {allowed}")]
    ResourcesNotAllowed { allowed: String },
    /// The rule names a size this cluster does not offer, so its bound is
    /// unknown. Refused rather than let through: the cap exists to protect
    /// the cluster.
    #[error("this tenant's maximum size {max} is not offered; the create is refused")]
    MaxNotOffered { max: String },
}

/// A requested dimension in a refusal: its value, or `template` when the
/// create left it to the template.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RequestedValue(Option<u32>);

impl fmt::Display for RequestedValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(value) => write!(f, "{value}"),
            None => f.write_str("template"),
        }
    }
}

/// Why a create's size was refused: a name the catalog does not resolve (a
/// 400), or the tenant's cap (a 403).
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum CreateSizeRefusal {
    #[error(transparent)]
    Size(#[from] SandboxSizeError),
    #[error(transparent)]
    Cap(#[from] SizeCapRefusal),
}

/// What a create's size is checked against: the catalog, read only when the
/// create names a size or its tenant has a cap, and the tenant's cap.
#[derive(Clone, Debug, Default)]
pub(crate) struct CreateSizePolicy {
    pub(crate) catalog: SandboxSizeCatalog,
    pub(crate) tenant_cap: Option<SizeCapRule>,
}

impl CreateSizePolicy {
    pub(crate) fn for_create(
        flags: &pplx_space_feature_flags::FeatureFlagClient,
        caps: &SandboxSizeCaps,
        org_id: OrgId,
        names_size: bool,
    ) -> Self {
        let tenant_cap = caps.rule_for(org_id).cloned();
        let catalog = if names_size || tenant_cap.is_some() {
            SandboxSizeCatalog::from_flags(flags)
        } else {
            SandboxSizeCatalog::default()
        };
        Self {
            catalog,
            tenant_cap,
        }
    }

    /// The catalog entry a create naming `size` gets, after the tenant's cap
    /// admits it; `None` for a create that names no size, once its resources
    /// are admitted.
    pub(crate) fn admit(
        &self,
        size: Option<&str>,
        resources: Option<&SandboxResources>,
    ) -> Result<Option<&SandboxSize>, CreateSizeRefusal> {
        let named = size
            .map(|size| self.catalog.resolve(size, resources))
            .transpose()?;
        if let Some(cap) = &self.tenant_cap {
            let shape = match (named, resources) {
                (Some(size), _) => RequestedShape::Named(size),
                (None, Some(resources))
                    if resources.vcpu.is_some() || resources.memory_mib.is_some() =>
                {
                    RequestedShape::Resources(resources)
                }
                (None, _) => RequestedShape::TemplateDefault,
            };
            cap.check(&self.catalog, shape)?;
        }
        Ok(named)
    }
}

impl SandboxSizeCaps {
    pub fn from_env() -> Result<Self, SandboxSizeCapsConfigError> {
        let raw = match std::env::var(CAPS_ENV) {
            Ok(raw) => Some(raw),
            Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(SandboxSizeCapsConfigError::NonUnicode);
            }
        };
        let caps = Self::parse(raw.as_deref())?;
        tracing::info!(
            default_rule = ?caps.default,
            org_rules = caps.orgs.len(),
            "sandbox size caps configured"
        );
        Ok(caps)
    }

    pub(crate) fn parse(raw: Option<&str>) -> Result<Self, SandboxSizeCapsConfigError> {
        let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
            return Ok(Self::default());
        };
        let config: CapsConfig =
            serde_json::from_str(raw).map_err(SandboxSizeCapsConfigError::Invalid)?;
        if let Some(rule) = &config.default {
            rule.validate("default")?;
        }
        for (org_id, rule) in &config.orgs.0 {
            rule.validate(&org_id.to_string())?;
        }
        Ok(Self {
            default: config.default,
            orgs: Arc::new(config.orgs.0),
        })
    }

    /// Whether any rule is configured, so a caller can skip resolving the org
    /// a create would be held to when none could apply.
    pub(crate) fn is_configured(&self) -> bool {
        self.default.is_some() || !self.orgs.is_empty()
    }

    /// The rule a create in `org_id` is held to, or `None` when it is
    /// unrestricted.
    pub(crate) fn rule_for(&self, org_id: OrgId) -> Option<&SizeCapRule> {
        self.orgs
            .get(&org_id)
            .or(self.default.as_ref())
            .filter(|rule| rule.max_size.is_some() || rule.allowed_sizes.is_some())
    }
}

impl SizeCapRule {
    fn validate(&self, scope: &str) -> Result<(), SandboxSizeCapsConfigError> {
        if self.allowed_sizes.as_ref().is_some_and(Vec::is_empty) {
            return Err(SandboxSizeCapsConfigError::EmptyAllowedSizes(
                scope.to_owned(),
            ));
        }
        Ok(())
    }

    pub(crate) fn check(
        &self,
        catalog: &SandboxSizeCatalog,
        shape: RequestedShape<'_>,
    ) -> Result<(), SizeCapRefusal> {
        let (vcpu, memory_mib) = match shape {
            RequestedShape::TemplateDefault => return Ok(()),
            RequestedShape::Named(size) => (size.resources.vcpu, size.resources.memory_mib),
            RequestedShape::Resources(resources) => (resources.vcpu, resources.memory_mib),
        };
        if let Some(allowed) = &self.allowed_sizes {
            let mut offered = allowed.iter().filter_map(|name| catalog.lookup(name).ok());
            let admitted = match shape {
                RequestedShape::Named(size) => offered.any(|entry| entry.name == size.name),
                // Resources stand for an allowed size only when they spell
                // out exactly its shape.
                _ => offered.any(|entry| {
                    entry.resources.vcpu == vcpu && entry.resources.memory_mib == memory_mib
                }),
            };
            if !admitted {
                let allowed = allowed.join(", ");
                return Err(match shape {
                    RequestedShape::Named(size) => SizeCapRefusal::SizeNotAllowed {
                        size: size.name.clone(),
                        allowed,
                    },
                    _ => SizeCapRefusal::ResourcesNotAllowed { allowed },
                });
            }
        }
        if let Some(max_name) = &self.max_size {
            let max = catalog
                .lookup(max_name)
                .map_err(|_| SizeCapRefusal::MaxNotOffered {
                    max: max_name.clone(),
                })?;
            let above = |requested: Option<u32>, bound: Option<u32>| {
                requested
                    .zip(bound)
                    .is_some_and(|(requested, bound)| requested > bound)
            };
            if above(vcpu, max.resources.vcpu) || above(memory_mib, max.resources.memory_mib) {
                return Err(match shape {
                    RequestedShape::Named(size) => SizeCapRefusal::SizeAboveMax {
                        size: size.name.clone(),
                        max: max.name.clone(),
                    },
                    _ => SizeCapRefusal::ResourcesAboveMax {
                        vcpu: RequestedValue(vcpu),
                        memory_mib: RequestedValue(memory_mib),
                        max: max.name.clone(),
                        max_vcpu: max.resources.vcpu.unwrap_or_default(),
                        max_memory_mib: max.resources.memory_mib.unwrap_or_default(),
                    },
                });
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CapsConfig {
    #[serde(default)]
    default: Option<SizeCapRule>,
    #[serde(default)]
    orgs: OrgRules,
}

/// Deserialized by hand so that a repeated organization id fails instead of
/// keeping the last rule.
#[derive(Default)]
struct OrgRules(BTreeMap<OrgId, SizeCapRule>);

impl<'de> Deserialize<'de> for OrgRules {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = OrgRules;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object mapping organization ids to size cap rules")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<OrgRules, A::Error> {
                let mut rules = BTreeMap::new();
                while let Some((org_id, rule)) = map.next_entry::<OrgId, SizeCapRule>()? {
                    if rules.insert(org_id, rule).is_some() {
                        return Err(serde::de::Error::custom(
                            SandboxSizeCapsConfigError::DuplicateOrg(org_id),
                        ));
                    }
                }
                Ok(OrgRules(rules))
            }
        }

        deserializer.deserialize_map(Visitor)
    }
}
