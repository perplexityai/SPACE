//! The deployment's bounds on the resources a create or update may request,
//! checked before the API admits it (see
//! [`pplx_space_public_api::limits::ResourceLimits`]).
//!
//! `SPACE_API_MAX_SANDBOX_MEMORY_MIB` is the largest guest memory admitted, in
//! MiB. Set it to the worker nodes' guest maximum (their
//! `sandbox_cgroup_memory_mib` less headroom) so a larger request is refused
//! with a 400 instead of booting with less memory than it asked for. Unset or empty admits up to the fixed bound,
//! [`pplx_space_public_api::limits::MAX_SANDBOX_MEMORY_MIB`], the behavior
//! before the setting existed; a larger value is lowered to that bound. A
//! value that is not an integer, or is below
//! [`pplx_space_public_api::limits::MIN_SANDBOX_MEMORY_MIB`], fails startup
//! rather than leaving the API to admit or reject every size.
//!
//! The ceiling applies to new admissions only. A request whose
//! `Idempotency-Key` already names an operation answers as it did when that
//! operation was admitted (its replay, or the key conflict), so lowering the
//! ceiling never turns the retry of an admitted request into a 400.

use pplx_space_public_api::limits::{
    MIN_SANDBOX_MEMORY_MIB, RequestLimitError, ResourceLimits, validate_resources,
};
use pplx_space_public_api::{OperationId, SandboxResources};

use crate::public_operations::{
    ApiProduct, CreatePublicOperationIdempotency, ObservePublicOperationIdempotency,
    PublicOperationStore, PublicOperationStoreError,
};

const MAX_MEMORY_ENV: &str = "SPACE_API_MAX_SANDBOX_MEMORY_MIB";

#[derive(Debug, thiserror::Error)]
pub enum SandboxResourceLimitsConfigError {
    #[error("{MAX_MEMORY_ENV} is not valid Unicode")]
    NonUnicode,
    #[error("invalid {MAX_MEMORY_ENV}: {0}")]
    MaxMemory(#[source] std::num::ParseIntError),
    #[error("{MAX_MEMORY_ENV} must be at least {MIN_SANDBOX_MEMORY_MIB}")]
    MaxMemoryBelowMinimum,
}

/// Reads `SPACE_API_MAX_SANDBOX_MEMORY_MIB` and logs the limits that took
/// effect.
pub fn from_env() -> Result<ResourceLimits, SandboxResourceLimitsConfigError> {
    let raw = match std::env::var(MAX_MEMORY_ENV) {
        Ok(raw) => Some(raw),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(SandboxResourceLimitsConfigError::NonUnicode);
        }
    };
    let limits = parse(raw.as_deref())?;
    tracing::info!(
        configured = raw.as_deref().unwrap_or_default(),
        max_memory_mib = limits.max_memory_mib(),
        "sandbox resource limits configured"
    );
    Ok(limits)
}

fn parse(max_memory_mib: Option<&str>) -> Result<ResourceLimits, SandboxResourceLimitsConfigError> {
    let Some(raw) = max_memory_mib.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(ResourceLimits::default());
    };
    let max_memory_mib = raw
        .parse::<u32>()
        .map_err(SandboxResourceLimitsConfigError::MaxMemory)?;
    ResourceLimits::with_max_memory_mib(max_memory_mib)
        .ok_or(SandboxResourceLimitsConfigError::MaxMemoryBelowMinimum)
}

/// Decision from [`check_ceiling_or_resolve_existing`] when enforcing the
/// deployment resource ceiling against an idempotency-keyed operation.
#[derive(Debug)]
pub enum OverCeilingOutcome {
    WithinLimits,
    Existing(OperationId),
    Conflict { operation_id: Option<OperationId> },
    Refused(RequestLimitError),
}

/// Checks `resources` against `limits` while holding the idempotency lock in a
/// single transaction whenever `resources` exceed `limits`.
///
/// Returns [`OverCeilingOutcome::WithinLimits`] without touching the database
/// when `resources` are within `limits`. Otherwise acquires the idempotency
/// lock via [`PublicOperationStore::begin_operation_admission`], returning an
/// existing operation or key conflict directly and refusing missing or expired
/// keys without opening a second transaction. Check the fixed bounds first:
/// this assumes they passed.
pub async fn check_ceiling_or_resolve_existing(
    store: &PublicOperationStore,
    org_id: pplx_space_accounts::OrgId,
    api_product: ApiProduct,
    idempotency: &CreatePublicOperationIdempotency<'_>,
    resources: Option<&SandboxResources>,
    limits: ResourceLimits,
) -> Result<OverCeilingOutcome, PublicOperationStoreError> {
    let Some(refusal) = resources.and_then(|resources| validate_resources(resources, limits).err())
    else {
        return Ok(OverCeilingOutcome::WithinLimits);
    };
    let admission = store
        .begin_operation_admission(org_id, api_product, idempotency)
        .await?;
    match admission.observation().clone() {
        ObservePublicOperationIdempotency::Existing(operation_id) => {
            admission.finish().await?;
            Ok(OverCeilingOutcome::Existing(operation_id))
        }
        ObservePublicOperationIdempotency::Conflict { operation_id, .. } => {
            drop(admission);
            Ok(OverCeilingOutcome::Conflict { operation_id })
        }
        ObservePublicOperationIdempotency::Missing => {
            drop(admission);
            Ok(OverCeilingOutcome::Refused(refusal))
        }
    }
}

#[cfg(test)]
mod tests;
