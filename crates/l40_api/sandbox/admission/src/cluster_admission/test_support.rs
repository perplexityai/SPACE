//! Admission constructors and configs for tests, here and in other crates.

use std::sync::Arc;

use pplx_space_feature_flags::FeatureFlagClient;
use pplx_space_sandbox_admission_store::ActivationBucket;

use super::{ClusterSandboxAdmission, ClusterSandboxAdmissionConfig, sanitize_config};
use crate::AdmissionSignals;

/// An enabled cluster-admission config with no Redis URL, so the admission
/// it configures has no token bucket.
pub fn enabled_config() -> ClusterSandboxAdmissionConfig {
    ClusterSandboxAdmissionConfig {
        enabled: true,
        refill_rps: 6.0,
        burst: 60.0,
        redis_url: None,
        slot_check_enabled: false,
        max_unscheduled_pods: None,
        unscheduled_pod_max_stale: ClusterSandboxAdmissionConfig::default()
            .unscheduled_pod_max_stale,
    }
}

/// An admission over `substrate` that consumes from `bucket`, with no flag
/// provider and no cluster id.
pub fn admission(
    substrate: impl AdmissionSignals + Clone,
    config: ClusterSandboxAdmissionConfig,
    bucket: Option<ActivationBucket>,
) -> ClusterSandboxAdmission {
    // No provider installed, which under the env-master-first policy leaves the
    // environment authoritative — so admission behavior stays driven by
    // config, as every caller but a flag-policy test wants.
    admission_with_flags(substrate, config, bucket, FeatureFlagClient::disabled())
}

/// [`admission`] with `feature_flags`.
pub(crate) fn admission_with_flags(
    substrate: impl AdmissionSignals + Clone,
    config: ClusterSandboxAdmissionConfig,
    bucket: Option<ActivationBucket>,
    feature_flags: FeatureFlagClient,
) -> ClusterSandboxAdmission {
    let config = sanitize_config(config);
    substrate.set_unscheduled_pod_reconfirm_threshold(config.max_unscheduled_pods);
    let live_cap = crate::client_live_cap::ClientLiveCap::with_config(
        substrate.clone(),
        crate::client_live_cap::ClientLiveCapConfig::default(),
        feature_flags.clone(),
    );
    ClusterSandboxAdmission {
        substrate: Arc::new(substrate),
        bucket,
        config,
        feature_flags,
        flag_attributes: crate::limiter_flags::attributes(None),
        live_cap,
    }
}
