//! Operator-owned additions selected only by authenticated federated creates.
//! Selected names are durable; fresh policy composition uses current definitions.
//!
//! The profiles and their rules are in `pplx-space-net-egress-profiles`, which
//! this module re-exports. This module reads the environment, the request
//! header and the saved selection, and records each result's admission metric
//! and warning. The controller holds the profiles as `EgressProfilesHandle`,
//! whose methods are the recording wrappers. `resolve` and `compose_override`
//! return their errors as `ControllerError`s; callers map the other selection
//! errors to responses.

use crate::controllers::ControllerError;
use crate::metrics::egress_profile::{EgressProfileOutcome, egress_profile};
use pplx_space_net_common::NetworkPolicyV1;
pub use pplx_space_net_egress_profiles::{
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

/// The configured profiles as the controller holds them. Its methods record
/// each result's admission, so a selection cannot skip the metric.
#[derive(Clone, Debug, Default)]
pub(crate) struct EgressProfilesHandle(EgressProfiles);

impl From<EgressProfiles> for EgressProfilesHandle {
    fn from(profiles: EgressProfiles) -> Self {
        Self(profiles)
    }
}

impl EgressProfilesHandle {
    pub(crate) fn revisions(
        &self,
    ) -> Result<std::collections::BTreeMap<String, String>, ControllerError> {
        revisions(&self.0)
    }

    /// [`EgressProfiles::select`], recording an admission for each selected name.
    pub(crate) fn select(
        &self,
        header: Option<&str>,
        federated: bool,
    ) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
        if !federated && header.is_some() {
            invalid_request();
        }
        let selection = self.0.select(header, federated).map_err(rejected)?;
        record_ready(&selection);
        Ok(selection)
    }

    /// [`EgressProfiles::parse_fork_additions`]. Parsed additions are not
    /// admitted yet, so only a rejection is recorded.
    pub(crate) fn parse_fork_additions(
        &self,
        header: Option<&str>,
    ) -> Result<EgressProfileSelection, EgressProfileSelectionError> {
        self.0.parse_fork_additions(header).map_err(rejected)
    }

    /// [`EgressProfiles::ensure_configured`], recording an admission for each name.
    pub(crate) fn ensure_configured(
        &self,
        selection: &EgressProfileSelection,
    ) -> Result<(), EgressProfileSelectionError> {
        self.0.ensure_configured(selection).map_err(rejected)?;
        record_ready(selection);
        Ok(())
    }

    pub(crate) fn available(&self, selection: &EgressProfileSelection) -> EgressProfiles {
        self.0.available(selection)
    }

    pub(crate) fn resolve(
        &self,
        selection: &EgressProfileSelection,
    ) -> Result<EgressProfiles, ControllerError> {
        self.0.resolve(selection).map_err(|error| {
            egress_profile(&error.0, EgressProfileOutcome::Unconfigured);
            ControllerError::service_unavailable(error.to_string())
        })
    }
}

fn revisions(
    profiles: &EgressProfiles,
) -> Result<std::collections::BTreeMap<String, String>, ControllerError> {
    use sha2::{Digest, Sha256};
    let entries = serde_json::to_value(profiles)
        .map_err(|e| ControllerError::internal(format!("serialize selected profiles: {e}")))?;
    Ok(entries
        .as_object()
        .ok_or_else(|| ControllerError::internal("invalid profile map"))?
        .iter()
        .map(|(name, profile)| {
            (
                name.clone(),
                hex::encode(Sha256::digest(profile.to_string())),
            )
        })
        .collect())
}

pub(crate) fn sources(
    tenant: Option<&NetworkPolicyV1>,
    template_revision: Option<i64>,
    profiles: &EgressProfiles,
) -> Result<pplx_space_sandbox_store::intent::NetworkSources, ControllerError> {
    Ok(pplx_space_sandbox_store::intent::NetworkSources {
        tenant: tenant.cloned(),
        template_revision: template_revision.filter(|_| tenant.is_none()),
        profile_revisions: revisions(profiles)?,
        generation: 1,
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
            Some(header) => self.egress_profiles.select(header, true),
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
            Some(header) => self.egress_profiles.parse_fork_additions(header),
            None => Ok(EgressProfileSelection::default()),
        }
    }

    pub(crate) fn ensure_egress_profiles_configured(
        &self,
        selection: &EgressProfileSelection,
    ) -> Result<(), EgressProfileSelectionError> {
        self.egress_profiles.ensure_configured(selection)
    }
}
