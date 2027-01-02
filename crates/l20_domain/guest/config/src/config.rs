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

/// Whether owner-controlled SSH protocol access (via `spaced` embedded `russh`)
/// is permitted on the sandbox.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub enum SshAccess {
    #[default]
    Disabled,
    Enabled,
}

impl SshAccess {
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

impl fmt::Display for SshAccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported ssh access value {0:?}")]
pub struct SshAccessParseError(String);

impl FromStr for SshAccess {
    type Err = SshAccessParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "disabled" => Ok(Self::Disabled),
            "enabled" => Ok(Self::Enabled),
            other => Err(SshAccessParseError(other.to_owned())),
        }
    }
}

/// Declarative policy for owner-controlled SSH protocol access.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub struct SshAccessPolicy {
    pub state: SshAccess,
    #[cfg_attr(feature = "serde", serde(default))]
    pub allow_root: bool,
}

impl SshAccessPolicy {
    pub const fn disabled() -> Self {
        Self {
            state: SshAccess::Disabled,
            allow_root: false,
        }
    }

    pub const fn enabled(allow_root: bool) -> Self {
        Self {
            state: SshAccess::Enabled,
            allow_root,
        }
    }

    /// Apply a ceiling that can only narrow `state` and `allow_root`.
    pub const fn narrow_by(self, ceiling: Self) -> Self {
        let state = self.state.narrow_by(ceiling.state);
        let allow_root = match state {
            SshAccess::Disabled => false,
            SshAccess::Enabled => self.allow_root && ceiling.allow_root,
        };
        Self { state, allow_root }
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

/// Persisted SSH policy section of [`GuestAccessConfigV1`].
///
/// Unknown fields are retained across read-modify-write for mixed-version
/// forward compatibility. Request-side patches use [`SshAccessPolicy`], which
/// rejects unknown fields.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SshAccessConfigV1 {
    pub state: SshAccess,
    #[cfg_attr(feature = "serde", serde(default))]
    pub allow_root: bool,
    #[cfg(feature = "serde")]
    #[serde(
        flatten,
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub extra: std::collections::BTreeMap<String, serde_json::Value>,
}

impl SshAccessConfigV1 {
    pub const fn policy(&self) -> SshAccessPolicy {
        SshAccessPolicy {
            state: self.state,
            allow_root: self.allow_root,
        }
    }

    pub fn apply_policy(&mut self, policy: SshAccessPolicy) {
        self.state = policy.state;
        self.allow_root = policy.allow_root;
    }
}

impl From<SshAccessPolicy> for SshAccessConfigV1 {
    fn from(policy: SshAccessPolicy) -> Self {
        Self {
            state: policy.state,
            allow_root: policy.allow_root,
            #[cfg(feature = "serde")]
            extra: std::collections::BTreeMap::new(),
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
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub ssh: Option<SshAccessConfigV1>,
    /// UTC timestamp when an active `ssh.state = enabled` grant automatically
    /// expires and reverts to `disabled`. `None` for permanent grants
    /// (`timeout: "none"`), `disabled` overrides, and template defaults.
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "time::serde::rfc3339::option"
        )
    )]
    pub ssh_expires_at: Option<OffsetDateTime>,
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
            && self.privilege_elevation_expires_at.is_none()
            && self.ssh.is_none()
            && self.ssh_expires_at.is_none()
    }
}

/// Persisted guest OS configuration document stored as JSON on templates and
/// sandboxes.
///
/// Organized into sections (including `access`; future sections such as
/// `accounts`, `time`, and `services` are additive struct fields requiring no
/// schema migrations). Unknown fields are retained across read-modify-write
/// for mixed-version forward compatibility.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GuestConfigV1 {
    /// Advanced under the template row lock, including removal of the last
    /// setting. Only the template layer contributes to the projected revision.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub template_revision: Option<u64>,
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub access: Option<GuestAccessConfigV1>,
    /// Ordinary sandbox authority. Never inherited from a template.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub confinement: Option<SandboxConfinement>,
    /// Optional create-only ceiling. Omission fixes authority at the normal profile.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub maximum_confinement: Option<SandboxConfinement>,
    #[cfg(feature = "serde")]
    #[serde(
        flatten,
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub extra: std::collections::BTreeMap<String, serde_json::Value>,
}

/// Absolute guest paths. The current Linux adapter accepts slash-separated
/// paths only. Read access never implies execution. An empty profile grants
/// nothing through the checked interfaces.
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default, deny_unknown_fields))]
pub struct SandboxConfinement {
    pub minimum_level: crate::registry::ConfinementLevel,
    pub read_only: Vec<String>,
    pub read_write: Vec<String>,
    pub execute: Vec<String>,
    pub execute_roots: Vec<String>,
}

impl SandboxConfinement {
    /// A live edit can drop entries or demote a writable anchor. Only the
    /// guest can prove object identity, so no prefix substitutions here.
    pub fn narrows(&self, old: &Self) -> bool {
        use crate::registry::ConfinementLevel::ProcessTree;
        self.minimum_level == ProcessTree
            && old.minimum_level == ProcessTree
            && self.is_valid()
            && self
                .read_only
                .iter()
                .all(|p| old.read_only.contains(p) || old.read_write.contains(p))
            && self.read_write.iter().all(|p| old.read_write.contains(p))
            && self.execute.iter().all(|p| old.execute.contains(p))
            && self
                .execute_roots
                .iter()
                .all(|p| old.execute_roots.contains(p))
    }

    /// Bound the projected ConfigureGuest payload before persisting intent.
    /// Each path needs a one-byte field tag and at most two length bytes.
    pub fn is_valid(&self) -> bool {
        let mut bytes = 2; // optional fallback flag
        let mut count = 0;
        for paths in [
            &self.read_only,
            &self.read_write,
            &self.execute,
            &self.execute_roots,
        ] {
            for path in paths {
                count += 1;
                bytes += path.len() + 3;
                if count > 256
                    || bytes > 64 * 1024
                    || path.len() >= 4096
                    || !path.starts_with('/')
                    || path.contains('\0')
                    || (path != "/"
                        && path
                            .split('/')
                            .skip(1)
                            .any(|s| matches!(s, "" | "." | "..")))
                {
                    return false;
                }
            }
        }
        !self
            .read_write
            .iter()
            .chain(&self.execute)
            .any(|path| path == "/")
    }
}

impl GuestConfigV1 {
    /// Node projection only: deliver revocations but never acknowledge the
    /// generation as installed. The original profile stays in storage.
    #[cfg(feature = "serde")]
    pub const UNREADABLE_CONFINEMENT: &'static str = "unreadable_confinement";

    /// A node may receive access revocations without an installable profile.
    pub fn unreadable_confinement(&self) -> bool {
        #[cfg(feature = "serde")]
        {
            self.extra.contains_key(Self::UNREADABLE_CONFINEMENT)
                || self.extra.contains_key("confinement")
                || self.extra.contains_key("maximum_confinement")
        }
        #[cfg(not(feature = "serde"))]
        {
            false
        }
    }

    /// An unreadable stored ceiling still excludes access changes and forks.
    pub fn has_confinement(&self) -> bool {
        #[cfg(feature = "serde")]
        if self.extra.contains_key("confinement") || self.extra.contains_key("maximum_confinement")
        {
            return true;
        }
        self.confinement.is_some() || self.maximum_confinement.is_some()
    }

    /// The approval names one exact executable. The ceiling bounds that
    /// choice; it does not select an executable on the caller's behalf.
    pub fn eligible_launch(&self, executable: &str) -> bool {
        use pplx_space_policy_decision::{Decision, Evidence};
        let (Some(normal), Some(maximum)) = (&self.confinement, &self.maximum_confinement) else {
            return false;
        };
        let gap = if !self.valid_confinement()
            || !normal.execute_roots.is_empty()
            || !maximum.execute_roots.is_empty()
            || normal.execute.iter().any(|p| p == executable)
            || !maximum.execute.iter().any(|p| p == executable)
            || maximum
                .execute
                .iter()
                .filter(|p| !normal.execute.contains(p))
                .count()
                > 16
        {
            Evidence::Prohibited(())
        } else {
            Evidence::Missing
        };
        gap.supplement(Evidence::Permitted).decision() == Decision::Allow
    }

    pub fn valid_confinement(&self) -> bool {
        use crate::registry::ConfinementLevel::ProcessTree;
        #[cfg(feature = "serde")]
        if self.extra.contains_key("maximum_confinement") {
            return false;
        }
        self.confinement.as_ref().is_some_and(|normal| {
            normal.is_valid()
                && self.maximum_confinement.as_ref().is_none_or(|maximum| {
                    normal.minimum_level == ProcessTree
                        && maximum.minimum_level == ProcessTree
                        && maximum.is_valid()
                })
        })
    }

    pub fn is_empty(&self) -> bool {
        if self.has_confinement() {
            return false;
        }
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
        pplx_space_policy_decision::replacement(
            self.privilege_elevation(),
            PrivilegeElevation::Disabled,
            self.has_confinement(),
            self.privilege_elevation_expires_at(),
            now,
        )
    }

    /// Effective `privilege_elevation` at `OffsetDateTime::now_utc()`.
    pub fn effective_privilege_elevation_now(&self) -> Option<PrivilegeElevation> {
        self.effective_privilege_elevation_at(OffsetDateTime::now_utc())
    }

    pub fn ssh(&self) -> Option<SshAccessPolicy> {
        self.access
            .as_ref()
            .and_then(|a| a.ssh.as_ref().map(SshAccessConfigV1::policy))
    }

    pub fn ssh_expires_at(&self) -> Option<OffsetDateTime> {
        self.access
            .as_ref()
            .filter(|a| {
                a.ssh
                    .as_ref()
                    .is_some_and(|s| s.state == SshAccess::Enabled)
            })
            .and_then(|a| a.ssh_expires_at)
    }

    /// Effective `ssh` policy at `now`, treating an expired `Enabled` grant as
    /// `Disabled` even before the sweeper writes back.
    pub fn effective_ssh_at(&self, now: OffsetDateTime) -> Option<SshAccessPolicy> {
        pplx_space_policy_decision::replacement(
            self.ssh(),
            SshAccessPolicy::disabled(),
            self.has_confinement(),
            self.ssh_expires_at(),
            now,
        )
    }

    /// Effective `ssh` policy at `OffsetDateTime::now_utc()`.
    pub fn effective_ssh_now(&self) -> Option<SshAccessPolicy> {
        self.effective_ssh_at(OffsetDateTime::now_utc())
    }

    /// Soonest active escalation expiry timestamp across all settings in this
    /// guest configuration document.
    pub fn next_escalation_expires_at(&self) -> Option<OffsetDateTime> {
        [self.privilege_elevation_expires_at(), self.ssh_expires_at()]
            .into_iter()
            .flatten()
            .min()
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
        let mut mutated = false;
        if access.privilege_elevation == Some(PrivilegeElevation::Enabled)
            && access
                .privilege_elevation_expires_at
                .is_some_and(|exp| exp <= now)
        {
            access.privilege_elevation = Some(PrivilegeElevation::Disabled);
            access.privilege_elevation_expires_at = None;
            mutated = true;
        }
        if access
            .ssh
            .as_ref()
            .is_some_and(|ssh| ssh.state == SshAccess::Enabled)
            && access.ssh_expires_at.is_some_and(|exp| exp <= now)
        {
            if let Some(ssh) = access.ssh.as_mut() {
                ssh.apply_policy(SshAccessPolicy::disabled());
            }
            access.ssh_expires_at = None;
            mutated = true;
        }
        mutated
    }

    /// The document a create stores for a caller's request at `now`.
    ///
    /// A create carries a document, not a patch, so it has no `timeout` to say
    /// that SSH is meant to stay open: SSH enabled without an expiry gets
    /// [`DEFAULT_ESCALATION_TIMEOUT_SECS`]. The setting's own endpoint accepts
    /// `timeout: "none"`.
    #[must_use]
    pub fn for_create_at(mut self, now: OffsetDateTime) -> Self {
        self.template_revision = None;
        if self.confinement.is_some() {
            let access = self.access.get_or_insert_default();
            access.privilege_elevation = Some(PrivilegeElevation::Disabled);
            access.privilege_elevation_expires_at = None;
            access.ssh = Some(SshAccessPolicy::disabled().into());
            access.ssh_expires_at = None;
        }
        if let Some(access) = self.access.as_mut()
            && access.ssh_expires_at.is_none()
            && access
                .ssh
                .as_ref()
                .is_some_and(|ssh| ssh.state == SshAccess::Enabled)
        {
            access.ssh_expires_at = EscalationTimeout::default_escalation().resolve_expiry(now);
        }
        self
    }

    /// Apply a partial patch to a template or sandbox document at `now`.
    ///
    /// Escalations (`privilege_elevation = enabled` or `ssh.state = enabled`)
    /// default to [`DEFAULT_ESCALATION_TIMEOUT_SECS`] (5 minutes) unless the
    /// caller specifies a finite `timeout` or explicitly passes
    /// [`EscalationTimeout::None`].
    pub fn apply_patch_at(&mut self, patch: GuestConfigPatch, now: OffsetDateTime) {
        if let Some(profile) = patch.confinement {
            self.confinement = Some(profile);
        }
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
            if let Some(ssh_patch) = access_patch.ssh {
                match ssh_patch {
                    SettingPatch::Set { value, timeout } => {
                        if let Some(existing) = access.ssh.as_mut() {
                            existing.apply_policy(value);
                        } else {
                            access.ssh = Some(SshAccessConfigV1::from(value));
                        }
                        access.ssh_expires_at = match value.state {
                            SshAccess::Enabled => timeout
                                .unwrap_or(EscalationTimeout::default_escalation())
                                .resolve_expiry(now),
                            SshAccess::Disabled => None,
                        };
                    }
                    SettingPatch::InheritTemplateDefault => {
                        access.ssh = None;
                        access.ssh_expires_at = None;
                    }
                }
            }
            if access.is_empty() {
                self.access = None;
            }
        }
    }
}

/// A [`GuestConfigV1`] as read from storage.
///
/// Earlier releases accepted arbitrary values for newly typed keys. Keep
/// unknown profiles opaque across edits, without relaxing request decoding or
/// letting a single row block a batch. Invalid legacy SSH and revision data
/// still use the disabled/absent fallback.
#[cfg(feature = "serde")]
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(try_from = "serde_json::Value")]
pub struct StoredGuestConfigV1(pub GuestConfigV1);

#[cfg(feature = "serde")]
impl TryFrom<serde_json::Value> for StoredGuestConfigV1 {
    type Error = serde_json::Error;

    fn try_from(mut document: serde_json::Value) -> Result<Self, Self::Error> {
        let [normal, maximum] = ["confinement", "maximum_confinement"].map(|key| {
            document
                .as_object_mut()
                .and_then(|fields| fields.remove(key))
        });
        let mut config = if let Ok(mut config) = GuestConfigV1::deserialize(&document) {
            // Longer than the 15 digits that the store's queries accept.
            config
                .template_revision
                .take_if(|revision| *revision >= 10_u64.pow(15));
            config
        } else {
            if let Some(fields) = document.as_object_mut() {
                fields.remove("template_revision");
                if let Some(access) = fields.get_mut("access").and_then(|a| a.as_object_mut()) {
                    access.remove("ssh_expires_at");
                    access.insert("ssh".to_owned(), serde_json::json!({ "state": "disabled" }));
                }
            }
            serde_json::from_value(document)?
        };
        for (key, raw, destination) in [
            ("confinement", normal, &mut config.confinement),
            (
                "maximum_confinement",
                maximum,
                &mut config.maximum_confinement,
            ),
        ] {
            let Some(raw) = raw else { continue };
            match Option::<SandboxConfinement>::deserialize(&raw) {
                Ok(profile) => *destination = profile,
                Err(_) => {
                    config.extra.insert(key.into(), raw);
                }
            }
        }
        Ok(Self(config))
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
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub ssh: Option<SettingPatch<SshAccessPolicy>>,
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
    pub confinement: Option<SandboxConfinement>,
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
    #[cfg_attr(feature = "serde", serde(default = "default_effective_ssh"))]
    pub ssh: EffectiveSetting<SshAccessPolicy>,
}

fn default_effective_ssh() -> EffectiveSetting<SshAccessPolicy> {
    EffectiveSetting {
        value: SshAccessPolicy::disabled(),
        source: GuestConfigSource::PlatformDefault,
        expires_at: None,
    }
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

    let ssh_base = if let Some(value) = sandbox_override.and_then(|c| c.effective_ssh_at(now)) {
        let expires_at = if value.state == SshAccess::Enabled {
            sandbox_override.and_then(GuestConfigV1::ssh_expires_at)
        } else {
            None
        };
        EffectiveSetting {
            value,
            source: GuestConfigSource::Sandbox,
            expires_at,
        }
    } else if let Some(value) = template_default.and_then(GuestConfigV1::ssh) {
        EffectiveSetting {
            value,
            source: GuestConfigSource::Template,
            expires_at: None,
        }
    } else {
        default_effective_ssh()
    };

    let ssh = match org_ceiling.and_then(GuestConfigV1::ssh) {
        Some(ceiling) => {
            let narrowed = ssh_base.value.narrow_by(ceiling);
            if narrowed != ssh_base.value {
                EffectiveSetting {
                    value: narrowed,
                    source: GuestConfigSource::OrgCeiling,
                    expires_at: if narrowed.state == SshAccess::Enabled {
                        ssh_base.expires_at
                    } else {
                        None
                    },
                }
            } else {
                ssh_base
            }
        }
        None => ssh_base,
    };

    EffectiveGuestConfig {
        access: EffectiveAccessConfig {
            privilege_elevation,
            ssh,
        },
    }
}

#[cfg(test)]
mod tests;
