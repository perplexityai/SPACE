//! Domain model and feature registry for layered sandbox guest access settings.
//!
//! Guest access settings express workload-facing intent (such as whether a
//! workload account may elevate to guest administrator) independently of the
//! guest OS mechanism. Settings resolve through layers:
//! platform default -> organization ceiling -> template default -> sandbox override.

pub mod registry;
pub mod settings;

pub use registry::{
    AdmissionOutcome, GuestAccessAdmissionError, GuestAccessEnvironment, GuestAccessFeature,
    GuestAccessFeatureKey, GuestAccessFeatureKeyParseError, GuestAccessSupport,
    GuestAccessSupportParseError, REGISTERED_FEATURES, admit_privilege_elevation,
    evaluate_privilege_elevation_support, feature_descriptor,
};
pub use settings::{
    ApplyState, ApplyStateParseError, EffectiveGuestAccess, EffectiveSetting, GuestAccessPatch,
    GuestAccessSettingsV1, GuestAccessSource, GuestAccessSourceParseError, ObservedGuestAccess,
    ObservedSetting, PrivilegeElevation, PrivilegeElevationParseError, SettingPatch,
    resolve_guest_access,
};
