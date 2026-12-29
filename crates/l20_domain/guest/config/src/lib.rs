//! Domain model and setting registry for declarative, layered sandbox guest
//! OS configuration applied by `spaced`.
//!
//! `GuestConfigV1` is a sectioned document (starting with `access`) covering
//! guest OS settings managed inside the guest. Host-side concerns—compute
//! resources, network policy, and lifecycle—remain owned by their own domains.
//!
//! Settings resolve through layers:
//! platform default -> template default -> sandbox override, narrowed by any
//! organization ceiling.

pub mod config;
pub mod registry;

#[cfg(feature = "serde")]
pub use config::StoredGuestConfigV1;
pub use config::{
    ApplyState, ApplyStateParseError, DEFAULT_ESCALATION_TIMEOUT_SECS, EffectiveAccessConfig,
    EffectiveGuestConfig, EffectiveSetting, EscalationTimeout, GuestAccessConfigPatch,
    GuestAccessConfigV1, GuestConfigPatch, GuestConfigSource, GuestConfigSourceParseError,
    GuestConfigV1, MAX_ESCALATION_TIMEOUT_SECS, ObservedAccessConfig, ObservedGuestConfig,
    ObservedSetting, PrivilegeElevation, PrivilegeElevationParseError, SandboxConfinement,
    SettingPatch, SshAccess, SshAccessConfigV1, SshAccessParseError, SshAccessPolicy,
    resolve_guest_config, resolve_guest_config_at,
};
pub use registry::{
    AdmissionOutcome, GuestConfigAdmissionError, GuestConfigEnvironment, GuestConfigSupport,
    GuestConfigSupportParseError, GuestSettingDescriptor, GuestSettingKey,
    GuestSettingKeyParseError, ObservedGuestCapabilities, REGISTERED_SETTINGS, admit_guest_config,
    admit_guest_config_patch, admit_privilege_elevation, admit_ssh, create_environment,
    evaluate_setting_support, setting_descriptor,
};
