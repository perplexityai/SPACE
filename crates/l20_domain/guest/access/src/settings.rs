//! Layered guest access settings, patch operations, resolution, and apply state.

use std::{fmt, str::FromStr};

use crate::registry::GuestAccessSupport;

/// Whether the workload account may elevate to guest administrator on demand.
///
/// Linux realizes this via a SPACE-managed sudo grant, macOS via the admin
/// group and sudoers drop-in, and Windows via a `spaced`-gated elevation path.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PrivilegeElevation {
    Disabled,
    Enabled,
}

impl PrivilegeElevation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Enabled => "enabled",
        }
    }

    pub const fn is_enabled(self) -> bool {
        matches!(self, Self::Enabled)
    }

    /// Apply a ceiling that can only narrow (`Disabled` caps `Enabled`).
    pub const fn narrow_by(self, ceiling: Self) -> Self {
        match ceiling {
            Self::Disabled => Self::Disabled,
            Self::Enabled => self,
        }
    }
}

impl fmt::Display for PrivilegeElevation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported privilege elevation value {0:?}")]
pub struct PrivilegeElevationParseError(String);

impl FromStr for PrivilegeElevation {
    type Err = PrivilegeElevationParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "disabled" => Ok(Self::Disabled),
            "enabled" => Ok(Self::Enabled),
            other => Err(PrivilegeElevationParseError(other.to_owned())),
        }
    }
}

/// Which configuration layer determined an effective setting value.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum GuestAccessSource {
    PlatformDefault,
    OrgCeiling,
    Template,
    Sandbox,
}

impl GuestAccessSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PlatformDefault => "platform_default",
            Self::OrgCeiling => "org_ceiling",
            Self::Template => "template",
            Self::Sandbox => "sandbox",
        }
    }
}

impl fmt::Display for GuestAccessSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported guest access source {0:?}")]
pub struct GuestAccessSourceParseError(String);

impl FromStr for GuestAccessSource {
    type Err = GuestAccessSourceParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "platform_default" => Ok(Self::PlatformDefault),
            "org_ceiling" => Ok(Self::OrgCeiling),
            "template" => Ok(Self::Template),
            "sandbox" => Ok(Self::Sandbox),
            other => Err(GuestAccessSourceParseError(other.to_owned())),
        }
    }
}

/// Observed reconciliation state of a guest access setting on a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum ApplyState {
    Pending,
    Applied,
    Failed,
    NotApplicable,
}

impl ApplyState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Applied => "applied",
            Self::Failed => "failed",
            Self::NotApplicable => "not_applicable",
        }
    }
}

impl fmt::Display for ApplyState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported guest access apply state {0:?}")]
pub struct ApplyStateParseError(String);

impl FromStr for ApplyState {
    type Err = ApplyStateParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "applied" => Ok(Self::Applied),
            "failed" => Ok(Self::Failed),
            "not_applicable" => Ok(Self::NotApplicable),
            other => Err(ApplyStateParseError(other.to_owned())),
        }
    }
}

/// Persisted guest access settings document stored as JSON on templates and sandboxes.
///
/// Each field is optional so omitted fields inherit from the enclosing layer.
/// New settings are added as new optional fields without schema migrations.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct GuestAccessSettingsV1 {
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub privilege_elevation: Option<PrivilegeElevation>,
}

impl GuestAccessSettingsV1 {
    pub const fn is_empty(&self) -> bool {
        self.privilege_elevation.is_none()
    }

    /// Apply a partial patch to an override document.
    pub fn apply_patch(&mut self, patch: GuestAccessPatch) {
        if let Some(elevation_patch) = patch.privilege_elevation {
            self.privilege_elevation = match elevation_patch {
                SettingPatch::Set { value } => Some(value),
                SettingPatch::InheritTemplateDefault => None,
            };
        }
    }
}

/// Field-level patch matching `SandboxNetworkPolicyPatch` semantics.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum SettingPatch<T> {
    Set { value: T },
    InheritTemplateDefault,
}

/// Partial update to a sandbox's guest access override document.
///
/// Omitted fields leave the existing sandbox override unchanged.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct GuestAccessPatch {
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub privilege_elevation: Option<SettingPatch<PrivilegeElevation>>,
}

/// Resolved effective value and the layer that produced it.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct EffectiveSetting<T> {
    pub value: T,
    pub source: GuestAccessSource,
}

/// Complete effective guest access policy resolved for a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct EffectiveGuestAccess {
    pub privilege_elevation: EffectiveSetting<PrivilegeElevation>,
}

/// Read-model projection of a single guest access setting on a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ObservedSetting<T> {
    pub desired: T,
    pub source: GuestAccessSource,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub applied: Option<T>,
    pub state: ApplyState,
    pub generation: u64,
    pub support: GuestAccessSupport,
}

/// Read-model projection of all guest access settings on a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ObservedGuestAccess {
    pub privilege_elevation: ObservedSetting<PrivilegeElevation>,
}

/// Resolve effective guest access settings across layers:
/// platform default -> template default -> sandbox override, then narrowed by
/// any organization ceiling (which can only restrict, never widen).
pub fn resolve_guest_access(
    platform_default: PrivilegeElevation,
    org_ceiling: Option<&GuestAccessSettingsV1>,
    template_default: Option<&GuestAccessSettingsV1>,
    sandbox_override: Option<&GuestAccessSettingsV1>,
) -> EffectiveGuestAccess {
    let base = if let Some(value) = sandbox_override.and_then(|s| s.privilege_elevation) {
        EffectiveSetting {
            value,
            source: GuestAccessSource::Sandbox,
        }
    } else if let Some(value) = template_default.and_then(|t| t.privilege_elevation) {
        EffectiveSetting {
            value,
            source: GuestAccessSource::Template,
        }
    } else {
        EffectiveSetting {
            value: platform_default,
            source: GuestAccessSource::PlatformDefault,
        }
    };

    let privilege_elevation = match org_ceiling.and_then(|c| c.privilege_elevation) {
        Some(ceiling) => {
            let narrowed = base.value.narrow_by(ceiling);
            if narrowed != base.value {
                EffectiveSetting {
                    value: narrowed,
                    source: GuestAccessSource::OrgCeiling,
                }
            } else {
                base
            }
        }
        None => base,
    };

    EffectiveGuestAccess {
        privilege_elevation,
    }
}

#[cfg(test)]
mod tests;
