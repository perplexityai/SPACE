//! Where an operator's request-rate limits are kept: a ConfigMap whose
//! [`LIMITS_KEY`] the API pods read as their limits document at startup.
//!
//! [`LimitsStore::replace`] validates a document exactly as the pods parse it,
//! writes it only if the ConfigMap is still at the `resourceVersion` the
//! editor loaded (so two edits can't silently overwrite each other), stamps
//! who and when, and then rotates the Deployments that read it, as
//! `kubectl rollout restart` does, so new pods start with the new limits.
//! Each change is logged; there is no other history.
//!
//! [`LimitsStoreConfig`] is where a process learns which ConfigMap and
//! Deployments those are.

mod config;
mod store;

pub use config::{
    CONFIGMAP_ENV, DEFAULT_DEPLOYMENTS, DEPLOYMENTS_ENV, LimitsStoreConfig, LimitsStoreConfigError,
    NAMESPACE_ENV,
};
pub use store::{LimitsStore, LimitsStoreError, StoredLimits};

/// The ConfigMap key holding the limits document.
pub const LIMITS_KEY: &str = "limits.json";
/// Who last changed the limits, by email.
pub const UPDATED_BY_ANNOTATION: &str = "space.pplx.net/rate-limits-updated-by";
/// When the limits were last changed, RFC 3339.
pub const UPDATED_AT_ANNOTATION: &str = "space.pplx.net/rate-limits-updated-at";
/// The pod-template annotation `kubectl rollout restart` sets.
pub const RESTARTED_AT_ANNOTATION: &str = "kubectl.kubernetes.io/restartedAt";
