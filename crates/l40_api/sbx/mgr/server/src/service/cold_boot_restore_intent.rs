//! Wire decode for a disk-only ("cold-boot") suspended restore.
//!
//! A cold-boot restore is an ordinary suspended restore whose pod asks the
//! worker to boot the checkpoint's disk under an explicit target execution
//! environment and to skip VM memory and state. It arrives as
//! `StartRequest.checkpoint = "suspend-cold-boot"` plus
//! `StartRequest.cold_boot_target_environment`.
//!
//! The checkpoint value is distinct from `"suspend"` on purpose: a
//! sandbox-manager that predates this module only materializes or resumes a
//! suspended sandbox for `"suspend"`, so it refuses this checkpoint (no local
//! row is `NOT_FOUND`, a suspended row is `FAILED_PRECONDITION`) and never
//! resumes the checkpoint's memory under its original environment. This module keeps that refusal explicit while the restore
//! path that consumes the intent isn't present: [`refuse_unsupported`] turns a
//! well-formed intent away with `FAILED_PRECONDITION`.

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use tonic::Status;

use crate::proto::StartRequest;

/// The `StartRequest.checkpoint` value that names a cold-boot restore.
pub(super) const SUSPEND_COLD_BOOT_CHECKPOINT: &str = "suspend-cold-boot";

/// A validated cold-boot restore intent from the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ColdBootRestoreIntent {
    /// The execution environment to boot the checkpoint's disk under.
    pub(super) target_environment: EnvironmentReference,
    /// The activation attempt this cold boot belongs to.
    pub(super) activation_attempt_id: SandboxActivationAttemptId,
}

/// Decode the cold-boot restore intent a `StartRequest` carries, if any.
///
/// `Ok(None)` means the request isn't a cold-boot restore and every other
/// restore is unaffected. A cold-boot checkpoint without a target, a target on
/// any other checkpoint, an unparseable target, or a missing activation
/// attempt is `INVALID_ARGUMENT`.
pub(super) fn decode_cold_boot_restore_intent(
    req: &StartRequest,
) -> Result<Option<ColdBootRestoreIntent>, Status> {
    let cold_boot = req.checkpoint.as_deref() == Some(SUSPEND_COLD_BOOT_CHECKPOINT);
    let target = match (cold_boot, req.cold_boot_target_environment.as_deref()) {
        (false, None) => return Ok(None),
        (false, Some(_)) => {
            return Err(Status::invalid_argument(format!(
                "Start.cold_boot_target_environment requires checkpoint \
                 {SUSPEND_COLD_BOOT_CHECKPOINT:?}"
            )));
        }
        (true, None) => {
            return Err(Status::invalid_argument(format!(
                "checkpoint {SUSPEND_COLD_BOOT_CHECKPOINT:?} requires \
                 Start.cold_boot_target_environment"
            )));
        }
        (true, Some(target)) => target,
    };
    let target_environment = target.parse::<EnvironmentReference>().map_err(|error| {
        Status::invalid_argument(format!(
            "invalid Start.cold_boot_target_environment: {error}"
        ))
    })?;
    // The attempt identity is the route's `activation_attempt_id`, which the
    // pod's activation-attempt annotation already supplies. It isn't
    // `operation_activation_attempt_id`: that field makes receipts complete a
    // lifecycle operation without rotating the serving route
    // (`operation_activation_attempt_id_from_wire`), which a restore must not
    // do. Failure reports for this restore use the same route attempt id.
    let route = super::activation_support::space_api_route_identity_from_start_request(req)?;
    let Some(activation_attempt_id) = route.activation_attempt_id else {
        return Err(Status::invalid_argument(format!(
            "checkpoint {SUSPEND_COLD_BOOT_CHECKPOINT:?} requires \
             route_identity.activation_attempt_id"
        )));
    };
    Ok(Some(ColdBootRestoreIntent {
        target_environment,
        activation_attempt_id,
    }))
}

/// Refuse a well-formed cold-boot restore on a worker that can't run one.
///
/// `FAILED_PRECONDITION`, like an older sandbox-manager's refusal of this
/// checkpoint on a suspended row, so the control plane
/// treats it as this worker's refusal rather than a malformed request.
pub(super) fn refuse_unsupported(intent: &ColdBootRestoreIntent) -> Status {
    Status::failed_precondition(format!(
        "cold-boot restore to {} isn't supported by this sandbox-manager",
        intent.target_environment
    ))
}

#[cfg(test)]
mod tests;
