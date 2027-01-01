pub use pplx_space_sbx_mgr_client::auto_lifecycle::policy as auto_lifecycle;
pub mod sandbox;
pub mod substrate;
/// Template builds moved to `pplx-space-template-builds`; this path keeps its
/// old callers unchanged.
pub mod template {
    pub use pplx_space_template_builds::*;

    /// The controller over the substrate this process runs.
    pub type TemplateController =
        pplx_space_template_builds::TemplateController<super::substrate::Substrate>;
}

#[cfg(test)]
mod test_fixtures;

use std::fmt;

pub use pplx_space_substrate::controller_error::DbErrorLike;
#[cfg(test)]
pub(crate) use pplx_space_substrate::controller_error::NODE_DRAIN_RETRY_AFTER;
#[cfg(test)]
pub(crate) use pplx_space_substrate::controller_error::SandboxNotRunning;
pub use pplx_space_substrate::controller_error::{ControllerError, ControllerRetryAfterCause};
pub(crate) use pplx_space_substrate::controller_error::{
    SnapshotUploadCheck, SnapshotUploadInFlight, TemplateReleaseMiss, db_contention_error,
    db_lock_wait_error, is_activation_sealed, resolved_create_release,
};
pub(crate) use pplx_space_substrate::pool_store_error;

/// The forwarding path does not exist yet, so every writer refuses a policy
/// that names a forward rule. The forward-rule write gate replaces this check.
pub use pplx_space_net_common::EGRESS_FORWARD_RULES_NOT_SUPPORTED;
/// Two-label wildcard domains (`*.*.example.com`) are gated at policy intake
/// until every reader has upgraded and `SPACE_TWO_LABEL_WILDCARD_DOMAIN_ENABLED`
/// is turned on.
pub use pplx_space_net_common::TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED;

/// Process switch gating policy intake of two-label wildcard domains
/// (`*.*.example.com`). Off by default so mixed-version rollouts do not write
/// patterns older readers (Sandbox Manager, Template Manager, gateway, API
/// listings, or queued executors) cannot parse.
pub const TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV: &str = "SPACE_TWO_LABEL_WILDCARD_DOMAIN_ENABLED";

/// Whether policy intake admits two-label wildcard domains (`*.*.example.com`);
/// see [`TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV`].
pub fn two_label_wildcard_domain_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV, false)
}

/// Refuses a policy carrying forward rules. Each caller passes the
/// constructor for its own bad-request error.
pub fn ensure_no_egress_forward_rules<E>(
    policy: &pplx_space_net_common::NetworkPolicyV1,
    bad_request: impl FnOnce(&'static str) -> E,
) -> Result<(), E> {
    if policy.has_egress_forward_rules() {
        return Err(bad_request(EGRESS_FORWARD_RULES_NOT_SUPPORTED));
    }
    Ok(())
}

/// Refuses a policy carrying two-label wildcard domains while
/// [`TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV`] is off.
pub fn ensure_two_label_wildcard_domains_allowed<E>(
    policy: &pplx_space_net_common::NetworkPolicyV1,
    bad_request: impl FnOnce(&'static str) -> E,
) -> Result<(), E> {
    if policy.has_two_label_wildcard_domains() && !two_label_wildcard_domain_enabled() {
        return Err(bad_request(TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED));
    }
    Ok(())
}

pub(crate) fn internal_error(message: &'static str, error: impl fmt::Display) -> ControllerError {
    ControllerError::internal(format!("{message}: {error}"))
}

/// The process switch that lets the admin API's `:drain` start a v2 node
/// drain, which the cluster controller also reads at startup: with it on,
/// the controller starts none of v1's drain writers (its node-drain loop and
/// the drained-node terminator). The drain gates don't read it: they follow
/// the drain a node records.
pub struct DrainV2Switch;

impl DrainV2Switch {
    /// The environment variable that turns the switch on.
    pub const ENV: &'static str = "SPACE_DRAIN_V2_ENABLED";
}

pub use pplx_space_public_api_http::retry_after_header_value;

pub(crate) fn materialize_owner_error(
    error: crate::federated_identity::MaterializeOwnerError,
) -> ControllerError {
    db_contention_error(error.context(), error.database_error())
}

#[cfg(test)]
mod tests;
