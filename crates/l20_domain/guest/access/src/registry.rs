//! Compiled registry of guest access features, applicability, and admission rules.

use std::{fmt, str::FromStr};

use pplx_space_execution_spec::{GuestOperatingSystem, IsolationClass};

use crate::settings::PrivilegeElevation;

/// Stable key identifying a registered guest access feature.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum GuestAccessFeatureKey {
    PrivilegeElevation,
}

impl GuestAccessFeatureKey {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PrivilegeElevation => "privilege_elevation",
        }
    }
}

impl fmt::Display for GuestAccessFeatureKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported guest access feature key {0:?}")]
pub struct GuestAccessFeatureKeyParseError(String);

impl FromStr for GuestAccessFeatureKey {
    type Err = GuestAccessFeatureKeyParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "privilege_elevation" => Ok(Self::PrivilegeElevation),
            other => Err(GuestAccessFeatureKeyParseError(other.to_owned())),
        }
    }
}

/// Support classification for a guest access setting in a target environment.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum GuestAccessSupport {
    /// Environment and guest agent support applying this setting.
    Supported,
    /// Isolation class has no such concept.
    NotApplicable,
    /// Concept applies, but this guest OS or agent lacks the capability.
    Unsupported,
}

impl GuestAccessSupport {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Supported => "supported",
            Self::NotApplicable => "not_applicable",
            Self::Unsupported => "unsupported",
        }
    }
}

impl fmt::Display for GuestAccessSupport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unsupported guest access support status {0:?}")]
pub struct GuestAccessSupportParseError(String);

impl FromStr for GuestAccessSupport {
    type Err = GuestAccessSupportParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "supported" => Ok(Self::Supported),
            "not_applicable" => Ok(Self::NotApplicable),
            "unsupported" => Ok(Self::Unsupported),
            other => Err(GuestAccessSupportParseError(other.to_owned())),
        }
    }
}

/// Environment facts required to evaluate support and admission for a setting.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct GuestAccessEnvironment {
    pub isolation: IsolationClass,
    pub guest_os: Option<GuestOperatingSystem>,
    pub guest_supports_access_control: bool,
}

/// Compiled descriptor for one registered guest access feature.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GuestAccessFeature {
    pub key: GuestAccessFeatureKey,
    pub supported_isolation_classes: &'static [IsolationClass],
    pub supported_guest_oses: &'static [GuestOperatingSystem],
    pub revocation_note: &'static str,
}

impl GuestAccessFeature {
    pub fn supports_isolation(&self, isolation: IsolationClass) -> bool {
        self.supported_isolation_classes.contains(&isolation)
    }

    pub fn supports_guest_os(&self, os: GuestOperatingSystem) -> bool {
        self.supported_guest_oses.contains(&os)
    }
}

const PRIVILEGE_ELEVATION_FEATURE: GuestAccessFeature = GuestAccessFeature {
    key: GuestAccessFeatureKey::PrivilegeElevation,
    supported_isolation_classes: &[IsolationClass::HardwareVm],
    supported_guest_oses: &[
        GuestOperatingSystem::Linux,
        GuestOperatingSystem::Windows,
        GuestOperatingSystem::Macos,
    ],
    revocation_note: "Disabling stops new SPACE-managed elevation; it does not clean a guest that was already elevated.",
};

/// All registered guest access features.
pub const REGISTERED_FEATURES: &[GuestAccessFeature] = &[PRIVILEGE_ELEVATION_FEATURE];

/// Look up the compiled descriptor for a registered feature key.
pub const fn feature_descriptor(key: GuestAccessFeatureKey) -> &'static GuestAccessFeature {
    match key {
        GuestAccessFeatureKey::PrivilegeElevation => &PRIVILEGE_ELEVATION_FEATURE,
    }
}

/// Determine support for `privilege_elevation` in the given environment.
pub fn evaluate_privilege_elevation_support(
    environment: GuestAccessEnvironment,
) -> GuestAccessSupport {
    let feature = feature_descriptor(GuestAccessFeatureKey::PrivilegeElevation);
    if !feature.supports_isolation(environment.isolation) {
        return GuestAccessSupport::NotApplicable;
    }
    let Some(os) = environment.guest_os else {
        return GuestAccessSupport::Unsupported;
    };
    if !feature.supports_guest_os(os) {
        return GuestAccessSupport::Unsupported;
    }
    if !environment.guest_supports_access_control {
        return GuestAccessSupport::Unsupported;
    }
    GuestAccessSupport::Supported
}

/// Outcome of admitting a requested setting value against an environment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum AdmissionOutcome {
    /// Guest agent should apply the setting.
    Apply { support: GuestAccessSupport },
    /// Environment already satisfies the requested value by construction.
    SatisfiedByConstruction { support: GuestAccessSupport },
}

/// Typed admission failure when an environment cannot honor a setting value.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GuestAccessAdmissionError {
    #[error("setting {feature} cannot be enabled in this environment (support={support})")]
    CannotEnable {
        feature: GuestAccessFeatureKey,
        support: GuestAccessSupport,
    },
}

/// Admit a requested `privilege_elevation` value against an environment.
pub fn admit_privilege_elevation(
    desired: PrivilegeElevation,
    environment: GuestAccessEnvironment,
) -> Result<AdmissionOutcome, GuestAccessAdmissionError> {
    let support = evaluate_privilege_elevation_support(environment);
    match (desired, support) {
        (_, GuestAccessSupport::Supported) => Ok(AdmissionOutcome::Apply { support }),
        (
            PrivilegeElevation::Disabled,
            GuestAccessSupport::NotApplicable | GuestAccessSupport::Unsupported,
        ) => Ok(AdmissionOutcome::SatisfiedByConstruction { support }),
        (
            PrivilegeElevation::Enabled,
            GuestAccessSupport::NotApplicable | GuestAccessSupport::Unsupported,
        ) => Err(GuestAccessAdmissionError::CannotEnable {
            feature: GuestAccessFeatureKey::PrivilegeElevation,
            support,
        }),
    }
}

#[cfg(test)]
mod tests;
