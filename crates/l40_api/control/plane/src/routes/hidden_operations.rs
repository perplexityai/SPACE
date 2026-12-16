//! Which orgs may use the native operations the manifest marks
//! [`IncubatingHidden`](pplx_space_public_api::routes::NativeOperationStatus::IncubatingHidden).
//!
//! An org is enabled when `SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS` lists it (or
//! is `*`), or when the `space-native-hidden-operations` flag opens it while
//! its env master, `SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG_ENABLED`, is on (the
//! default). The env list is the provider-free override for self-hosted
//! deployments; the flag is for opening one org, or one operation, without a
//! redeploy, and turning its master off closes every org the flag opened. The
//! org is the request's effective org, the one that owns the data: for an
//! integration key asserting a federated owner, the org SPACE materialized for
//! that owner, not the key's org and not the upstream org id.
//!
//! This module only answers the question, through [`visible`]. The native
//! router's own checks that apply the answer are in
//! [`public::hidden_operations`](super::public::hidden_operations).

use std::collections::BTreeSet;
use std::env::VarError;

use pplx_space_accounts::OrgId;
use pplx_space_env_vars::env_flag;
use pplx_space_feature_flags::{
    Attributes, FeatureFlagClient, SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG,
};
use pplx_space_public_api::routes::NativeOperation;

use super::AppState;

const HIDDEN_OPERATIONS_ORGS_ENV: &str = "SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS";
const HIDDEN_OPERATIONS_FLAG_ENV: &str = "SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG_ENABLED";

/// What the deployment's environment says about hidden operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HiddenOperationsGate {
    orgs: EnabledOrgs,
    /// The flag's env master. Off, the flag cannot open any org; the env list
    /// still does.
    flag_enabled: bool,
}

/// The orgs `SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS` enables.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum EnabledOrgs {
    #[default]
    None,
    All,
    Listed(BTreeSet<OrgId>),
}

impl Default for HiddenOperationsGate {
    fn default() -> Self {
        Self {
            orgs: EnabledOrgs::None,
            flag_enabled: true,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HiddenOperationsConfigError {
    #[error("{0} is not valid Unicode")]
    NotUnicode(&'static str),
    #[error(
        "{HIDDEN_OPERATIONS_ORGS_ENV} must be `*` or comma-separated org ids; {0:?} is not an org id"
    )]
    InvalidOrg(String),
    #[error("{HIDDEN_OPERATIONS_ORGS_ENV}: `*` must stand alone, not in a list of org ids")]
    WildcardInList,
    #[error(
        "{HIDDEN_OPERATIONS_FLAG_ENV} must be empty or an on/off value (such as `off`, `false` or `0`); {0:?} is not"
    )]
    InvalidFlagMaster(String),
}

impl HiddenOperationsGate {
    pub fn from_env() -> Result<Self, HiddenOperationsConfigError> {
        Self::from_vars(
            std::env::var(HIDDEN_OPERATIONS_ORGS_ENV),
            std::env::var(HIDDEN_OPERATIONS_FLAG_ENV),
        )
    }

    /// Every org enabled, for tests that sweep every mounted operation.
    #[cfg(any(test, feature = "test-support"))]
    pub fn all_orgs() -> Self {
        Self {
            orgs: EnabledOrgs::All,
            ..Self::default()
        }
    }

    /// The env list set to `orgs`, for tests that enable some orgs.
    #[cfg(test)]
    pub(crate) fn listing(orgs: EnabledOrgs) -> Self {
        Self {
            orgs,
            ..Self::default()
        }
    }

    fn from_vars(
        orgs: Result<String, VarError>,
        flag_enabled: Result<String, VarError>,
    ) -> Result<Self, HiddenOperationsConfigError> {
        let value = |name, value: Result<String, VarError>| match value {
            Ok(value) => Ok(value),
            Err(VarError::NotPresent) => Ok(String::new()),
            Err(VarError::NotUnicode(_)) => Err(HiddenOperationsConfigError::NotUnicode(name)),
        };
        Ok(Self {
            orgs: parse_orgs(&value(HIDDEN_OPERATIONS_ORGS_ENV, orgs)?)?,
            flag_enabled: parse_flag_master(&value(HIDDEN_OPERATIONS_FLAG_ENV, flag_enabled)?)?,
        })
    }

    /// Whether `org_id` may use `operation`. Every operation not marked hidden
    /// is always visible. The env list opens an org whatever the flag says;
    /// the flag opens others only while its env master is on, and falls back
    /// closed.
    fn allows(&self, flags: &FeatureFlagClient, org_id: OrgId, operation: NativeOperation) -> bool {
        if !operation.status().is_hidden_by_default() {
            return true;
        }
        let listed = match &self.orgs {
            EnabledOrgs::None => false,
            EnabledOrgs::All => true,
            EnabledOrgs::Listed(orgs) => orgs.contains(&org_id),
        };
        listed
            || flags.gate_enabled_with_attributes(
                self.flag_enabled,
                SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG,
                &org_id.to_string(),
                Attributes::from([(
                    "operation_id".to_owned(),
                    operation.operation_id().to_owned().into(),
                )]),
            )
    }
}

fn parse_orgs(raw: &str) -> Result<EnabledOrgs, HiddenOperationsConfigError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(EnabledOrgs::None);
    }
    if raw == "*" {
        return Ok(EnabledOrgs::All);
    }
    raw.split(',')
        .map(str::trim)
        .map(|entry| match entry {
            "*" => Err(HiddenOperationsConfigError::WildcardInList),
            entry => entry
                .parse::<OrgId>()
                .map_err(|_| HiddenOperationsConfigError::InvalidOrg(entry.to_owned())),
        })
        .collect::<Result<_, _>>()
        .map(EnabledOrgs::Listed)
}

/// Unset or empty keeps the master on. Otherwise the value must be in the
/// shared on/off vocabulary of [`env_flag`] (`off`, `false`, `0`, `no`,
/// `disabled` and their opposites): this is a kill switch, so a typo fails
/// startup rather than leaving it on.
fn parse_flag_master(raw: &str) -> Result<bool, HiddenOperationsConfigError> {
    if raw.trim().is_empty() {
        return Ok(true);
    }
    // `env_flag` answers its default for a value outside its vocabulary, so a
    // value is in it exactly when the default does not change the answer.
    match (env_flag(Some(raw), true), env_flag(Some(raw), false)) {
        (on, off) if on == off => Ok(on),
        _ => Err(HiddenOperationsConfigError::InvalidFlagMaster(
            raw.to_owned(),
        )),
    }
}

/// Whether `org_id` may use `operation`; see [`HiddenOperationsGate::allows`].
pub fn visible(state: &AppState, org_id: OrgId, operation: NativeOperation) -> bool {
    state
        .native_hidden_operations
        .allows(&state.feature_flags, org_id, operation)
}

#[cfg(test)]
mod tests;
