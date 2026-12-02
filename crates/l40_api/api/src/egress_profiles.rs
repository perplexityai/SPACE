//! Operator-owned additions selected only by authenticated federated creates.
//! Selected names are durable; fresh policy composition uses current definitions.
//!
//! [`selection`] holds the profiles and their rules. This module reads the
//! environment, the request header and the saved selection, records each
//! result's admission metric and warning, and maps errors to responses.

mod selection;

use crate::controllers::ControllerError;
use crate::metrics::egress_profile::{EgressProfileOutcome, egress_profile};
use pplx_space_net_common::NetworkPolicyV1;
pub use selection::{
    ENV_VAR, EgressProfileSelection, EgressProfileSelectionError, EgressProfiles,
    EgressProfilesConfigError,
};

/// Whether federated ECW forks may add profiles. Off by default: an older
/// executor ignores the additions a fork payload carries, so enable it only
/// once every executor runs a version that applies them.
const FORK_ADDITIONS_ENV: &str = "SPACE_FORK_EGRESS_PROFILE_ADDITIONS_ENABLED";

pub(crate) fn fork_additions_enabled_from_env() -> bool {
    pplx_space_env_vars::env_flag_var(FORK_ADDITIONS_ENV, false)
}
pub(crate) const HEADER: &str = "x-space-egress-profiles";

pub fn from_env() -> Result<EgressProfiles, EgressProfilesConfigError> {
    EgressProfiles::from_environment(std::env::var(ENV_VAR))
}

/// [`EgressProfiles::select`], recording an admission for each selected name.
pub(crate) fn select(
    profiles: &EgressProfiles,
    header: Option<&str>,
    federated: bool,
) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
    if !federated && header.is_some() {
        invalid_request();
    }
    let selection = profiles.select(header, federated).map_err(rejected)?;
    record_ready(&selection);
    Ok(selection)
}

/// [`EgressProfiles::parse_fork_additions`]. Parsed additions are not
/// admitted yet, so only a rejection is recorded.
pub(crate) fn parse_fork_additions(
    profiles: &EgressProfiles,
    header: Option<&str>,
) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
    profiles.parse_fork_additions(header).map_err(rejected)
}

/// [`EgressProfiles::ensure_configured`], recording an admission for each name.
pub(crate) fn ensure_configured(
    profiles: &EgressProfiles,
    selection: &EgressProfileSelection,
) -> Result<(), EgressProfileSelectionError> {
    profiles.ensure_configured(selection).map_err(rejected)?;
    record_ready(selection);
    Ok(())
}

pub(crate) fn resolve(
    profiles: &EgressProfiles,
    selection: &EgressProfileSelection,
) -> Result<EgressProfiles, ControllerError> {
    profiles.resolve(selection).map_err(|error| {
        egress_profile(&error.0, EgressProfileOutcome::Unconfigured);
        ControllerError::service_unavailable(error.to_string())
    })
}

/// [`EgressProfiles::compose_override`] with the ECW resolvers.
pub(crate) fn compose_override(
    profiles: &EgressProfiles,
    policy: Option<NetworkPolicyV1>,
    template: Option<&NetworkPolicyV1>,
) -> Result<Option<NetworkPolicyV1>, ControllerError> {
    profiles
        .compose_override(policy, template, crate::e2b::with_ecw_dns_resolver_allows)
        .map_err(|error| ControllerError::bad_request(error.to_string()))
}

fn record_ready(selection: &EgressProfileSelection) {
    for name in selection.as_names() {
        egress_profile(name, EgressProfileOutcome::Ready);
    }
}

fn rejected(error: EgressProfileSelectionError) -> EgressProfileSelectionError {
    match error {
        EgressProfileSelectionError::InvalidRequest => invalid_request(),
        EgressProfileSelectionError::Unconfigured(name) => {
            // Unknown names are untrusted and unbounded; do not use them as metric tags.
            tracing::warn!("unconfigured egress profile requested");
            egress_profile("unknown", EgressProfileOutcome::Unconfigured);
            EgressProfileSelectionError::Unconfigured(name)
        }
        EgressProfileSelectionError::ForkRemoval => {
            tracing::warn!("fork requested an egress profile removal");
            egress_profile("unknown", EgressProfileOutcome::InvalidRequest);
            EgressProfileSelectionError::ForkRemoval
        }
    }
}

pub(crate) fn invalid_request() -> EgressProfileSelectionError {
    tracing::warn!("invalid egress profile request");
    egress_profile("unknown", EgressProfileOutcome::InvalidRequest);
    EgressProfileSelectionError::InvalidRequest
}

#[cfg(test)]
mod tests;

pub(crate) async fn load(
    db: &pplx_space_postgres_pool::Db,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
) -> Result<EgressProfileSelection, crate::controllers::ControllerError> {
    use crate::controllers::ControllerError;
    let value = pplx_space_sandbox_store::egress_profiles(db, sandbox_id)
        .await
        .map_err(|error| {
            let pplx_space_sandbox_store::SandboxStoreError::Database(error) = error;
            crate::controllers::db_contention_error(
                "failed to read sandbox egress profiles",
                &error,
            )
        })?
        .ok_or_else(|| ControllerError::not_found("sandbox egress profiles not found"))?;
    EgressProfileSelection::from_persisted(value).map_err(|error| {
        ControllerError::internal(format!("invalid persisted egress profiles: {error}"))
    })
}

/// The request's selection header. Outer `None`: a non-federated request,
/// which applies no profiles and ignores the header after recording an
/// invalid-request admission.
fn federated_selection_header(
    headers: &axum::http::HeaderMap,
    federated: bool,
) -> Result<Option<Option<&str>>, EgressProfileSelectionError> {
    let mut values = headers.get_all(HEADER).iter();
    let header = values.next();
    if !federated {
        if header.is_some() {
            invalid_request();
        }
        return Ok(None);
    }
    if values.next().is_some() {
        return Err(invalid_request());
    }
    header
        .map(|value| value.to_str().map_err(|_| invalid_request()))
        .transpose()
        .map(Some)
}

/// The fork's addition header. Outer `None` while additions are off or for a
/// non-federated request: the fork then ignores the header, as it did before
/// additions existed.
fn fork_additions_header(
    headers: &axum::http::HeaderMap,
    federated: bool,
    enabled: bool,
) -> Result<Option<Option<&str>>, EgressProfileSelectionError> {
    if !enabled {
        return Ok(None);
    }
    federated_selection_header(headers, federated)
}

impl crate::controllers::sandbox::SandboxController {
    pub(crate) fn select_egress_profiles(
        &self,
        headers: &axum::http::HeaderMap,
        federated: bool,
    ) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
        match federated_selection_header(headers, federated)? {
            Some(header) => select(&self.egress_profiles, header, true),
            None => Ok(EgressProfileSelection::default()),
        }
    }

    /// Like [`Self::select_egress_profiles`] for a fork: only federated forks may
    /// add profiles, and only additions are accepted. Configuration is checked
    /// separately, by [`Self::ensure_egress_profiles_configured`].
    pub(crate) fn parse_fork_egress_profile_additions(
        &self,
        headers: &axum::http::HeaderMap,
        federated: bool,
    ) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
        match fork_additions_header(headers, federated, self.fork_egress_profile_additions)? {
            Some(header) => parse_fork_additions(&self.egress_profiles, header),
            None => Ok(EgressProfileSelection::default()),
        }
    }

    pub(crate) fn ensure_egress_profiles_configured(
        &self,
        selection: &EgressProfileSelection,
    ) -> Result<(), EgressProfileSelectionError> {
        ensure_configured(&self.egress_profiles, selection)
    }
}
