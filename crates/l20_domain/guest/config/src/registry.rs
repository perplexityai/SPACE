//! Compiled per-setting registry, applicability, and admission rules for guest
//! configuration.

use std::{fmt, str::FromStr};

use pplx_space_execution_spec::{GuestOperatingSystem, IsolationClass};

use crate::config::PrivilegeElevation;

/// Stable key identifying a registered guest configuration setting.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum GuestSettingKey {
    #[cfg_attr(feature = "serde", serde(rename = "access.privilege_elevation"))]
    PrivilegeElevation,
}

impl GuestSettingKey {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PrivilegeElevation => "access.privilege_elevation",
        }
    }
}

impl fmt::Display for GuestSettingKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported guest setting key {0:?}")]
pub struct GuestSettingKeyParseError(String);

impl FromStr for GuestSettingKey {
    type Err = GuestSettingKeyParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "access.privilege_elevation" => Ok(Self::PrivilegeElevation),
            other => Err(GuestSettingKeyParseError(other.to_owned())),
        }
    }
}

/// Support classification for a guest configuration setting in a target environment.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum GuestConfigSupport {
    /// Environment and guest agent support applying this setting.
    Supported,
    /// Isolation class has no such concept.
    NotApplicable,
    /// Concept applies, but this guest OS or agent lacks support for this setting.
    Unsupported,
}

impl GuestConfigSupport {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Supported => "supported",
            Self::NotApplicable => "not_applicable",
            Self::Unsupported => "unsupported",
        }
    }
}

impl fmt::Display for GuestConfigSupport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported guest config support status {0:?}")]
pub struct GuestConfigSupportParseError(String);

impl FromStr for GuestConfigSupport {
    type Err = GuestConfigSupportParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "supported" => Ok(Self::Supported),
            "not_applicable" => Ok(Self::NotApplicable),
            "unsupported" => Ok(Self::Unsupported),
            other => Err(GuestConfigSupportParseError(other.to_owned())),
        }
    }
}

/// Environment facts required to evaluate per-setting support and admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct GuestConfigEnvironment<'a> {
    pub isolation: IsolationClass,
    pub guest_os: Option<GuestOperatingSystem>,
    /// Settings advertised by the guest agent (intersected with image policy).
    pub supported_settings: &'a [GuestSettingKey],
}

/// Compiled descriptor for one registered guest configuration setting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GuestSettingDescriptor {
    pub key: GuestSettingKey,
    pub supported_isolation_classes: &'static [IsolationClass],
    pub supported_guest_oses: &'static [GuestOperatingSystem],
    pub revocation_note: &'static str,
}

impl GuestSettingDescriptor {
    pub fn supports_isolation(&self, isolation: IsolationClass) -> bool {
        self.supported_isolation_classes.contains(&isolation)
    }

    pub fn supports_guest_os(&self, os: GuestOperatingSystem) -> bool {
        self.supported_guest_oses.contains(&os)
    }
}

const PRIVILEGE_ELEVATION_DESCRIPTOR: GuestSettingDescriptor = GuestSettingDescriptor {
    key: GuestSettingKey::PrivilegeElevation,
    supported_isolation_classes: &[IsolationClass::HardwareVm],
    supported_guest_oses: &[
        GuestOperatingSystem::Linux,
        GuestOperatingSystem::Windows,
        GuestOperatingSystem::Macos,
    ],
    revocation_note: "Disabling stops new SPACE-managed elevation; it does not clean a guest that was already elevated.",
};

/// All registered guest configuration settings.
pub const REGISTERED_SETTINGS: &[GuestSettingDescriptor] = &[PRIVILEGE_ELEVATION_DESCRIPTOR];

/// Look up the compiled descriptor for a registered setting key.
pub const fn setting_descriptor(key: GuestSettingKey) -> &'static GuestSettingDescriptor {
    match key {
        GuestSettingKey::PrivilegeElevation => &PRIVILEGE_ELEVATION_DESCRIPTOR,
    }
}

/// Determine support for a single guest setting in the given environment.
pub fn evaluate_setting_support(
    setting: GuestSettingKey,
    environment: GuestConfigEnvironment<'_>,
) -> GuestConfigSupport {
    let descriptor = setting_descriptor(setting);
    if !descriptor.supports_isolation(environment.isolation) {
        return GuestConfigSupport::NotApplicable;
    }
    let Some(os) = environment.guest_os else {
        return GuestConfigSupport::Unsupported;
    };
    if !descriptor.supports_guest_os(os) {
        return GuestConfigSupport::Unsupported;
    }
    if !environment.supported_settings.contains(&setting) {
        return GuestConfigSupport::Unsupported;
    }
    GuestConfigSupport::Supported
}

/// Outcome of admitting a requested setting value against an environment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum AdmissionOutcome {
    /// Guest agent should apply the setting.
    Apply { support: GuestConfigSupport },
    /// Environment already satisfies the requested value by construction.
    SatisfiedByConstruction { support: GuestConfigSupport },
}

/// Typed admission failure when an environment cannot honor a setting value.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GuestConfigAdmissionError {
    #[error("setting {setting} cannot be enabled in this environment (support={support})")]
    CannotEnable {
        setting: GuestSettingKey,
        support: GuestConfigSupport,
    },
}

/// Admit a requested `access.privilege_elevation` value against an environment.
pub fn admit_privilege_elevation(
    desired: PrivilegeElevation,
    environment: GuestConfigEnvironment<'_>,
) -> Result<AdmissionOutcome, GuestConfigAdmissionError> {
    let support = evaluate_setting_support(GuestSettingKey::PrivilegeElevation, environment);
    match (desired, support) {
        (_, GuestConfigSupport::Supported) => Ok(AdmissionOutcome::Apply { support }),
        (
            PrivilegeElevation::Disabled,
            GuestConfigSupport::NotApplicable | GuestConfigSupport::Unsupported,
        ) => Ok(AdmissionOutcome::SatisfiedByConstruction { support }),
        (
            PrivilegeElevation::Enabled,
            GuestConfigSupport::NotApplicable | GuestConfigSupport::Unsupported,
        ) => Err(GuestConfigAdmissionError::CannotEnable {
            setting: GuestSettingKey::PrivilegeElevation,
            support,
        }),
    }
}

/// Persisted observed guest capabilities reported by a hosting node for a
/// sandbox. Used by control-plane admission to replace hardcoded platform
/// assumptions once a node has observed the running guest.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservedGuestCapabilities {
    pub isolation_class: IsolationClass,
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub guest_os: Option<GuestOperatingSystem>,
    #[cfg_attr(feature = "serde", serde(default))]
    pub supported_settings: Vec<GuestSettingKey>,
}

impl ObservedGuestCapabilities {
    /// View these observed capabilities as a [`GuestConfigEnvironment`] for
    /// setting support and admission evaluation.
    pub fn as_environment(&self) -> GuestConfigEnvironment<'_> {
        GuestConfigEnvironment {
            isolation: self.isolation_class,
            guest_os: self.guest_os,
            supported_settings: &self.supported_settings,
        }
    }

    /// Fallback capabilities used before a hosting node has reported observed
    /// capabilities (for example, pre-boot creates or older nodes).
    pub fn default_hardware_vm_linux() -> Self {
        Self {
            isolation_class: IsolationClass::HardwareVm,
            guest_os: Some(GuestOperatingSystem::Linux),
            supported_settings: vec![GuestSettingKey::PrivilegeElevation],
        }
    }
}

#[cfg(test)]
mod tests;
