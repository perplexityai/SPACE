//! Compiled per-setting registry, applicability, and admission rules for guest
//! configuration.

use std::{fmt, str::FromStr};

use pplx_space_execution_spec::{GuestOperatingSystem, IsolationClass, RuntimeKind};

use crate::config::{
    GuestConfigPatch, GuestConfigV1, PrivilegeElevation, SshAccess, SshAccessPolicy,
};

/// Stable key identifying a registered guest configuration setting.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum GuestSettingKey {
    #[cfg_attr(feature = "serde", serde(rename = "access.privilege_elevation"))]
    PrivilegeElevation,
    #[cfg_attr(feature = "serde", serde(rename = "access.ssh"))]
    Ssh,
}

impl GuestSettingKey {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PrivilegeElevation => "access.privilege_elevation",
            Self::Ssh => "access.ssh",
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
            "access.ssh" => Ok(Self::Ssh),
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

const SSH_DESCRIPTOR: GuestSettingDescriptor = GuestSettingDescriptor {
    key: GuestSettingKey::Ssh,
    supported_isolation_classes: &[IsolationClass::HardwareVm],
    supported_guest_oses: &[
        GuestOperatingSystem::Linux,
        GuestOperatingSystem::Windows,
        GuestOperatingSystem::Macos,
    ],
    revocation_note: "Disabling rejects new SSH relay streams and terminates active embedded russh sessions immediately.",
};

/// All registered guest configuration settings.
pub const REGISTERED_SETTINGS: &[GuestSettingDescriptor] =
    &[PRIVILEGE_ELEVATION_DESCRIPTOR, SSH_DESCRIPTOR];

/// Look up the compiled descriptor for a registered setting key.
pub const fn setting_descriptor(key: GuestSettingKey) -> &'static GuestSettingDescriptor {
    match key {
        GuestSettingKey::PrivilegeElevation => &PRIVILEGE_ELEVATION_DESCRIPTOR,
        GuestSettingKey::Ssh => &SSH_DESCRIPTOR,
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
    #[error("invalid sandbox confinement grants")]
    InvalidConfinement,
    #[error("sandbox confinement requires a Linux hardware VM with SSH and elevation disabled")]
    IncompatibleConfinement,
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

/// Admit a requested `access.ssh` policy against an environment.
pub fn admit_ssh(
    desired: SshAccessPolicy,
    environment: GuestConfigEnvironment<'_>,
) -> Result<AdmissionOutcome, GuestConfigAdmissionError> {
    let support = evaluate_setting_support(GuestSettingKey::Ssh, environment);
    match (desired.state, support) {
        (_, GuestConfigSupport::Supported) => Ok(AdmissionOutcome::Apply { support }),
        (
            SshAccess::Disabled,
            GuestConfigSupport::NotApplicable | GuestConfigSupport::Unsupported,
        ) => Ok(AdmissionOutcome::SatisfiedByConstruction { support }),
        (
            SshAccess::Enabled,
            GuestConfigSupport::NotApplicable | GuestConfigSupport::Unsupported,
        ) => Err(GuestConfigAdmissionError::CannotEnable {
            setting: GuestSettingKey::Ssh,
            support,
        }),
    }
}

/// Admit every setting a document requests against an environment.
///
/// Each write path calls this rather than the per-setting functions, so a new
/// setting cannot be admitted on one path and skipped on another.
pub fn admit_guest_config(
    config: &GuestConfigV1,
    environment: GuestConfigEnvironment<'_>,
) -> Result<(), GuestConfigAdmissionError> {
    if let Some(profile) = &config.confinement {
        if !profile.is_valid() {
            return Err(GuestConfigAdmissionError::InvalidConfinement);
        }
        if environment.isolation != IsolationClass::HardwareVm
            || environment.guest_os != Some(GuestOperatingSystem::Linux)
            || !environment
                .supported_settings
                .contains(&GuestSettingKey::PrivilegeElevation)
            || config
                .privilege_elevation()
                .is_some_and(PrivilegeElevation::is_enabled)
            || config.ssh().is_some_and(|ssh| ssh.state.is_enabled())
        {
            return Err(GuestConfigAdmissionError::IncompatibleConfinement);
        }
    }
    if let Some(requested) = config.privilege_elevation() {
        admit_privilege_elevation(requested, environment)?;
    }
    if let Some(requested) = config.ssh() {
        admit_ssh(requested, environment)?;
    }
    Ok(())
}

/// Admit only what `patch` asks for.
///
/// A setting the patch leaves alone may already be stored for a guest that
/// turned out not to support it. Checking it again would refuse the caller's
/// change to another setting, including turning that one off.
pub fn admit_guest_config_patch(
    patch: &GuestConfigPatch,
    environment: GuestConfigEnvironment<'_>,
) -> Result<(), GuestConfigAdmissionError> {
    let mut requested = GuestConfigV1::default();
    // Admission ignores expiry, so any `now` gives the same answer.
    requested.apply_patch_at(patch.clone(), time::OffsetDateTime::UNIX_EPOCH);
    admit_guest_config(&requested, environment)
}

/// The settings a Linux hardware VM can carry before its guest has reported.
const HARDWARE_VM_LINUX_SETTINGS: &[GuestSettingKey] =
    &[GuestSettingKey::PrivilegeElevation, GuestSettingKey::Ssh];

/// The environment a create on `runtime` is admitted against, before any guest
/// exists to report its own capabilities.
pub const fn create_environment(runtime: RuntimeKind) -> GuestConfigEnvironment<'static> {
    GuestConfigEnvironment {
        isolation: IsolationClass::HardwareVm,
        guest_os: Some(GuestOperatingSystem::Linux),
        supported_settings: match runtime {
            RuntimeKind::Firecracker | RuntimeKind::CloudHypervisor => HARDWARE_VM_LINUX_SETTINGS,
            RuntimeKind::Gvisor => &[],
        },
    }
}

/// Minimum requested or actual acknowledged coverage, independent of the
/// guest mechanism. An RPC-only guest cannot constrain a program's own I/O.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum ConfinementLevel {
    #[default]
    RpcOnly,
    ProcessTree,
}

impl ConfinementLevel {
    pub const fn satisfies(self, minimum: Self) -> bool {
        match self {
            Self::RpcOnly => matches!(minimum, Self::RpcOnly),
            Self::ProcessTree => true,
        }
    }
}

/// Apply reports can retain capabilities across generations and daemon restarts.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ObservedConfinement {
    pub generation: u64,
    pub service_generation: String,
    pub level: ConfinementLevel,
}

/// Persisted observed guest capabilities reported by a hosting node for a
/// sandbox. Used by control-plane admission to replace hardcoded platform
/// assumptions once a node has observed the running guest.
///
/// The JSON form stays readable by releases whose [`GuestSettingKey`] predates
/// `access.ssh`: those reject an unknown key, and with it every report in the
/// same batch. SSH is therefore never listed in the JSON `supported_settings`;
/// reading derives it.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(
        from = "ObservedGuestCapabilitiesWire",
        into = "ObservedGuestCapabilitiesWire"
    )
)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservedGuestCapabilities {
    pub confinement: Option<ObservedConfinement>,
    pub isolation_class: IsolationClass,
    pub guest_os: Option<GuestOperatingSystem>,
    pub supported_settings: Vec<GuestSettingKey>,
    /// Trusted host process that attested this key, independent of guest disk.
    pub ssh_host_instance: Option<String>,
    pub ssh_identity_conflict: bool,
    /// OpenSSH Ed25519 public key for this sandbox runtime.
    pub ssh_host_key_public: Option<String>,
    /// SHA-256 fingerprint of `ssh_host_key_public` (`SHA256:...`).
    pub ssh_host_key_fingerprint: Option<String>,
}

#[cfg(feature = "serde")]
#[derive(serde::Serialize, serde::Deserialize)]
struct ObservedGuestCapabilitiesWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    confinement: Option<ObservedConfinement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ssh_host_instance: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    ssh_identity_conflict: bool,
    isolation_class: IsolationClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guest_os: Option<GuestOperatingSystem>,
    /// Strings, so a key from a newer release is skipped instead of failing
    /// the whole document.
    #[serde(default)]
    supported_settings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ssh_host_key_public: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ssh_host_key_fingerprint: Option<String>,
}

#[cfg(feature = "serde")]
impl From<ObservedGuestCapabilities> for ObservedGuestCapabilitiesWire {
    fn from(caps: ObservedGuestCapabilities) -> Self {
        Self {
            isolation_class: caps.isolation_class,
            confinement: caps.confinement,
            guest_os: caps.guest_os,
            supported_settings: caps
                .supported_settings
                .into_iter()
                .filter(|setting| *setting != GuestSettingKey::Ssh)
                .map(|setting| setting.as_str().to_owned())
                .collect(),
            ssh_host_key_public: caps.ssh_host_key_public,
            ssh_host_instance: caps.ssh_host_instance,
            ssh_identity_conflict: caps.ssh_identity_conflict,
            ssh_host_key_fingerprint: caps.ssh_host_key_fingerprint,
        }
    }
}

#[cfg(feature = "serde")]
impl From<ObservedGuestCapabilitiesWire> for ObservedGuestCapabilities {
    fn from(wire: ObservedGuestCapabilitiesWire) -> Self {
        let mut supported_settings: Vec<GuestSettingKey> = wire
            .supported_settings
            .iter()
            .filter_map(|setting| setting.parse().ok())
            .filter(|setting| *setting != GuestSettingKey::Ssh)
            .collect();
        // An agent too old for SSH can be updated under a running sandbox, and
        // nothing reports again until a config is applied. So any agent that
        // applies settings is offered SSH; one that can't fails the apply.
        if wire.ssh_host_key_fingerprint.is_some()
            || supported_settings.contains(&GuestSettingKey::PrivilegeElevation)
        {
            supported_settings.push(GuestSettingKey::Ssh);
        }
        Self {
            isolation_class: wire.isolation_class,
            confinement: wire.confinement,
            guest_os: wire.guest_os,
            supported_settings,
            ssh_host_key_public: wire.ssh_host_key_public,
            ssh_host_instance: wire.ssh_host_instance,
            ssh_identity_conflict: wire.ssh_identity_conflict,
            ssh_host_key_fingerprint: wire.ssh_host_key_fingerprint,
        }
    }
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
            confinement: None,
            isolation_class: IsolationClass::HardwareVm,
            guest_os: Some(GuestOperatingSystem::Linux),
            supported_settings: HARDWARE_VM_LINUX_SETTINGS.to_vec(),
            ssh_host_key_public: None,
            ssh_host_instance: None,
            ssh_identity_conflict: false,
            ssh_host_key_fingerprint: None,
        }
    }
}

#[cfg(test)]
mod tests;
