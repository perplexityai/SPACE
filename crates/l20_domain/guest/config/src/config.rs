//! Layered guest configuration document, patch operations, resolution, and apply state.

use std::{fmt, str::FromStr};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};

use crate::registry::GuestConfigSupport;

/// Default duration (5 minutes) for time-bound privilege escalations when no
/// explicit `timeout` is supplied by the caller.
pub const DEFAULT_ESCALATION_TIMEOUT_SECS: u64 = 300;

/// Maximum finite duration (24 hours) for a time-bound escalation. Callers that
/// intentionally want a permanent grant must pass `timeout: "none"`.
pub const MAX_ESCALATION_TIMEOUT_SECS: u64 = 86_400;

/// Timeout policy for a sandbox escalation grant.
///
/// Serializes as a positive integer number of seconds (`1..=86400`, e.g. `300`)
/// or the literal string `"none"` to explicitly opt into a permanent grant.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum EscalationTimeout {
    Seconds(u64),
    None,
}

impl EscalationTimeout {
    pub const fn default_escalation() -> Self {
        Self::Seconds(DEFAULT_ESCALATION_TIMEOUT_SECS)
    }

    pub fn resolve_expiry(self, now: OffsetDateTime) -> Option<OffsetDateTime> {
        match self {
            Self::Seconds(secs) => Some(now + Duration::seconds(secs.cast_signed())),
            Self::None => None,
        }
    }
}

#[cfg(feature = "serde")]
impl Serialize for EscalationTimeout {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Seconds(secs) => serializer.serialize_u64(*secs),
            Self::None => serializer.serialize_str("none"),
        }
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for EscalationTimeout {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;

        impl serde::de::Visitor<'_> for Visitor {
            type Value = EscalationTimeout;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(
                    formatter,
                    "a positive integer timeout in seconds (1..={MAX_ESCALATION_TIMEOUT_SECS}) or \"none\""
                )
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                if (1..=MAX_ESCALATION_TIMEOUT_SECS).contains(&value) {
                    Ok(EscalationTimeout::Seconds(value))
                } else {
                    Err(E::custom(format!(
                        "escalation timeout must be between 1 and {MAX_ESCALATION_TIMEOUT_SECS} seconds, got {value}"
                    )))
                }
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                if value <= 0 {
                    return Err(E::custom(format!(
                        "escalation timeout must be positive or \"none\", got {value}"
                    )));
                }
                self.visit_u64(value.cast_unsigned())
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                if value == "none" {
                    Ok(EscalationTimeout::None)
                } else {
                    Err(E::custom(format!(
                        "unsupported escalation timeout {value:?}; expected positive integer seconds or \"none\""
                    )))
                }
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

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
    /// UTC timestamp when an active `privilege_elevation = enabled` grant
    /// automatically expires and reverts to `disabled`. `None` for permanent
    /// grants (`timeout: "none"`), `disabled` overrides, and template defaults.
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "time::serde::rfc3339::option"
        )
    )]
    pub privilege_elevation_expires_at: Option<OffsetDateTime>,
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
        self.privilege_elevation.is_none() && self.privilege_elevation_expires_at.is_none()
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

    pub fn privilege_elevation_expires_at(&self) -> Option<OffsetDateTime> {
        self.access
            .as_ref()
            .filter(|a| a.privilege_elevation == Some(PrivilegeElevation::Enabled))
            .and_then(|a| a.privilege_elevation_expires_at)
    }

    /// Effective `privilege_elevation` at `now`, treating an expired
    /// `Enabled` grant as `Disabled` even before the sweeper writes back.
    pub fn effective_privilege_elevation_at(
        &self,
        now: OffsetDateTime,
    ) -> Option<PrivilegeElevation> {
        let value = self.privilege_elevation()?;
        if value == PrivilegeElevation::Enabled
            && self
                .privilege_elevation_expires_at()
                .is_some_and(|exp| exp <= now)
        {
            Some(PrivilegeElevation::Disabled)
        } else {
            Some(value)
        }
    }

    /// Effective `privilege_elevation` at `OffsetDateTime::now_utc()`.
    pub fn effective_privilege_elevation_now(&self) -> Option<PrivilegeElevation> {
        self.effective_privilege_elevation_at(OffsetDateTime::now_utc())
    }

    /// Soonest active escalation expiry timestamp across all settings in this
    /// guest configuration document.
    pub fn next_escalation_expires_at(&self) -> Option<OffsetDateTime> {
        self.privilege_elevation_expires_at()
    }

    /// Revoke any escalations in this document whose expiry timestamp is at or
    /// before `OffsetDateTime::now_utc()`. Returns `true` if the document was
    /// mutated.
    pub fn revoke_expired_escalations_now(&mut self) -> bool {
        self.revoke_expired_escalations(OffsetDateTime::now_utc())
    }

    /// Revoke any escalations in this document whose expiry timestamp is at or
    /// before `now`. Returns `true` if the document was mutated.
    pub fn revoke_expired_escalations(&mut self, now: OffsetDateTime) -> bool {
        let Some(access) = self.access.as_mut() else {
            return false;
        };
        if access.privilege_elevation == Some(PrivilegeElevation::Enabled)
            && access
                .privilege_elevation_expires_at
                .is_some_and(|exp| exp <= now)
        {
            access.privilege_elevation = Some(PrivilegeElevation::Disabled);
            access.privilege_elevation_expires_at = None;
            return true;
        }
        false
    }

    /// Apply a partial patch to a baseline document (such as a template
    /// default), where settings are permanent and carry no expiry timestamp.
    pub fn apply_patch(&mut self, patch: GuestConfigPatch) {
        if let Some(access_patch) = patch.access {
            let access = self.access.get_or_insert_with(GuestAccessConfigV1::default);
            if let Some(elevation_patch) = access_patch.privilege_elevation {
                access.privilege_elevation = match elevation_patch {
                    SettingPatch::Set { value, .. } => Some(value),
                    SettingPatch::InheritTemplateDefault => None,
                };
                access.privilege_elevation_expires_at = None;
            }
            if access.is_empty() {
                self.access = None;
            }
        }
    }

    /// Apply a partial patch to a sandbox override document at `now`.
    ///
    /// Escalations (`privilege_elevation = enabled`) default to
    /// [`DEFAULT_ESCALATION_TIMEOUT_SECS`] (5 minutes) unless the caller
    /// specifies a finite `timeout` or explicitly passes
    /// [`EscalationTimeout::None`].
    pub fn apply_patch_at(&mut self, patch: GuestConfigPatch, now: OffsetDateTime) {
        if let Some(access_patch) = patch.access {
            let access = self.access.get_or_insert_with(GuestAccessConfigV1::default);
            if let Some(elevation_patch) = access_patch.privilege_elevation {
                match elevation_patch {
                    SettingPatch::Set { value, timeout } => {
                        access.privilege_elevation = Some(value);
                        access.privilege_elevation_expires_at = match value {
                            PrivilegeElevation::Enabled => timeout
                                .unwrap_or(EscalationTimeout::default_escalation())
                                .resolve_expiry(now),
                            PrivilegeElevation::Disabled => None,
                        };
                    }
                    SettingPatch::InheritTemplateDefault => {
                        access.privilege_elevation = None;
                        access.privilege_elevation_expires_at = None;
                    }
                }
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
    Set {
        value: T,
        #[cfg_attr(
            feature = "serde",
            serde(default, skip_serializing_if = "Option::is_none")
        )]
        timeout: Option<EscalationTimeout>,
    },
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
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "time::serde::rfc3339::option"
        )
    )]
    pub expires_at: Option<OffsetDateTime>,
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

/// Resolve effective guest configuration across layers at `OffsetDateTime::now_utc()`.
pub fn resolve_guest_config(
    platform_default: PrivilegeElevation,
    org_ceiling: Option<&GuestConfigV1>,
    template_default: Option<&GuestConfigV1>,
    sandbox_override: Option<&GuestConfigV1>,
) -> EffectiveGuestConfig {
    resolve_guest_config_at(
        platform_default,
        org_ceiling,
        template_default,
        sandbox_override,
        OffsetDateTime::now_utc(),
    )
}

/// Resolve effective guest configuration across layers at an explicit `now`:
/// platform default -> template default -> sandbox override, then narrowed by
/// any organization ceiling (which can only restrict, never widen).
///
/// An expired sandbox `privilege_elevation = enabled` override resolves to
/// `Disabled` immediately even before the background sweeper writes back.
pub fn resolve_guest_config_at(
    platform_default: PrivilegeElevation,
    org_ceiling: Option<&GuestConfigV1>,
    template_default: Option<&GuestConfigV1>,
    sandbox_override: Option<&GuestConfigV1>,
    now: OffsetDateTime,
) -> EffectiveGuestConfig {
    let base = if let Some(value) =
        sandbox_override.and_then(|c| c.effective_privilege_elevation_at(now))
    {
        let expires_at = if value == PrivilegeElevation::Enabled {
            sandbox_override.and_then(GuestConfigV1::privilege_elevation_expires_at)
        } else {
            None
        };
        EffectiveSetting {
            value,
            source: GuestConfigSource::Sandbox,
            expires_at,
        }
    } else if let Some(value) = template_default.and_then(GuestConfigV1::privilege_elevation) {
        EffectiveSetting {
            value,
            source: GuestConfigSource::Template,
            expires_at: None,
        }
    } else {
        EffectiveSetting {
            value: platform_default,
            source: GuestConfigSource::PlatformDefault,
            expires_at: None,
        }
    };

    let privilege_elevation = match org_ceiling.and_then(GuestConfigV1::privilege_elevation) {
        Some(ceiling) => {
            let narrowed = base.value.narrow_by(ceiling);
            if narrowed != base.value {
                EffectiveSetting {
                    value: narrowed,
                    source: GuestConfigSource::OrgCeiling,
                    expires_at: None,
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
