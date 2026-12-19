//! Layered guest configuration document, patch operations, resolution, and apply state.

use std::{fmt, str::FromStr};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

use crate::registry::GuestConfigSupport;

/// Whether the workload account may elevate to guest administrator on demand.
///
/// Linux realizes this via a SPACE-managed sudo grant, macOS via the admin
/// group and sudoers drop-in, and Windows via a `spaced`-gated elevation path.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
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
pub enum GuestConfigSource {
    PlatformDefault,
    OrgCeiling,
    Template,
    Sandbox,
}

impl GuestConfigSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PlatformDefault => "platform_default",
            Self::OrgCeiling => "org_ceiling",
            Self::Template => "template",
            Self::Sandbox => "sandbox",
        }
    }
}

impl fmt::Display for GuestConfigSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported guest config source {0:?}")]
pub struct GuestConfigSourceParseError(String);

impl FromStr for GuestConfigSource {
    type Err = GuestConfigSourceParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "platform_default" => Ok(Self::PlatformDefault),
            "org_ceiling" => Ok(Self::OrgCeiling),
            "template" => Ok(Self::Template),
            "sandbox" => Ok(Self::Sandbox),
            other => Err(GuestConfigSourceParseError(other.to_owned())),
        }
    }
}

/// Observed reconciliation state of a guest configuration setting on a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum ApplyState {
    Pending,
    /// Reserved for settings that take effect on the next guest boot/restart.
    PendingRestart,
    Applied,
    Failed,
    NotApplicable,
}

impl ApplyState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::PendingRestart => "pending_restart",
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
#[error("unsupported guest config apply state {0:?}")]
pub struct ApplyStateParseError(String);

impl FromStr for ApplyState {
    type Err = ApplyStateParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "pending_restart" => Ok(Self::PendingRestart),
            "applied" => Ok(Self::Applied),
            "failed" => Ok(Self::Failed),
            "not_applicable" => Ok(Self::NotApplicable),
            other => Err(ApplyStateParseError(other.to_owned())),
        }
    }
}

/// Access control section of [`GuestConfigV1`].
///
/// Unknown fields are retained across read-modify-write for mixed-version
/// forward compatibility.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GuestAccessConfigV1 {
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub privilege_elevation: Option<PrivilegeElevation>,
    #[cfg(feature = "serde")]
    #[serde(
        flatten,
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub extra: std::collections::BTreeMap<String, serde_json::Value>,
}

impl GuestAccessConfigV1 {
    pub fn is_empty(&self) -> bool {
        #[cfg(feature = "serde")]
        if !self.extra.is_empty() {
            return false;
        }
        self.privilege_elevation.is_none()
    }
}

/// Persisted guest OS configuration document stored as JSON on templates and
/// sandboxes.
///
/// Organized into sections (starting with `access`; future sections such as
/// `accounts`, `time`, and `services` are additive struct fields requiring no
/// schema migrations). Unknown fields are retained across read-modify-write
/// for mixed-version forward compatibility.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GuestConfigV1 {
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub access: Option<GuestAccessConfigV1>,
    #[cfg(feature = "serde")]
    #[serde(
        flatten,
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub extra: std::collections::BTreeMap<String, serde_json::Value>,
}

impl GuestConfigV1 {
    pub fn is_empty(&self) -> bool {
        #[cfg(feature = "serde")]
        if !self.extra.is_empty() {
            return false;
        }
        self.access
            .as_ref()
            .is_none_or(GuestAccessConfigV1::is_empty)
    }

    pub fn privilege_elevation(&self) -> Option<PrivilegeElevation> {
        self.access.as_ref().and_then(|a| a.privilege_elevation)
    }

    /// Apply a partial patch to an override document.
    pub fn apply_patch(&mut self, patch: GuestConfigPatch) {
        if let Some(access_patch) = patch.access {
            let access = self.access.get_or_insert_with(GuestAccessConfigV1::default);
            if let Some(elevation_patch) = access_patch.privilege_elevation {
                access.privilege_elevation = match elevation_patch {
                    SettingPatch::Set { value } => Some(value),
                    SettingPatch::InheritTemplateDefault => None,
                };
            }
            if access.is_empty() {
                self.access = None;
            }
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

/// Partial update to the `access` section of a sandbox's guest config override.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct GuestAccessConfigPatch {
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub privilege_elevation: Option<SettingPatch<PrivilegeElevation>>,
}

/// Partial update to a sandbox's guest config override document.
///
/// Omitted sections or fields leave the existing sandbox override unchanged.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct GuestConfigPatch {
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub access: Option<GuestAccessConfigPatch>,
}

/// Resolved effective value and the layer that produced it.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct EffectiveSetting<T> {
    pub value: T,
    pub source: GuestConfigSource,
}

/// Effective values for the `access` section.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct EffectiveAccessConfig {
    pub privilege_elevation: EffectiveSetting<PrivilegeElevation>,
}

/// Complete effective guest configuration resolved for a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct EffectiveGuestConfig {
    pub access: EffectiveAccessConfig,
}

/// Read-model projection of a single guest configuration setting on a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ObservedSetting<T> {
    pub desired: T,
    pub source: GuestConfigSource,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub applied: Option<T>,
    pub state: ApplyState,
    pub generation: u64,
    pub support: GuestConfigSupport,
}

/// Read-model projection of the `access` section.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ObservedAccessConfig {
    pub privilege_elevation: ObservedSetting<PrivilegeElevation>,
}

/// Read-model projection of all guest configuration sections on a sandbox.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ObservedGuestConfig {
    pub access: ObservedAccessConfig,
}

/// Resolve effective guest configuration across layers:
/// platform default -> template default -> sandbox override, then narrowed by
/// any organization ceiling (which can only restrict, never widen).
pub fn resolve_guest_config(
    platform_default: PrivilegeElevation,
    org_ceiling: Option<&GuestConfigV1>,
    template_default: Option<&GuestConfigV1>,
    sandbox_override: Option<&GuestConfigV1>,
) -> EffectiveGuestConfig {
    let base = if let Some(value) = sandbox_override.and_then(GuestConfigV1::privilege_elevation) {
        EffectiveSetting {
            value,
            source: GuestConfigSource::Sandbox,
        }
    } else if let Some(value) = template_default.and_then(GuestConfigV1::privilege_elevation) {
        EffectiveSetting {
            value,
            source: GuestConfigSource::Template,
        }
    } else {
        EffectiveSetting {
            value: platform_default,
            source: GuestConfigSource::PlatformDefault,
        }
    };

    let privilege_elevation = match org_ceiling.and_then(GuestConfigV1::privilege_elevation) {
        Some(ceiling) => {
            let narrowed = base.value.narrow_by(ceiling);
            if narrowed != base.value {
                EffectiveSetting {
                    value: narrowed,
                    source: GuestConfigSource::OrgCeiling,
                }
            } else {
                base
            }
        }
        None => base,
    };

    EffectiveGuestConfig {
        access: EffectiveAccessConfig {
            privilege_elevation,
        },
    }
}

#[cfg(test)]
mod tests;
