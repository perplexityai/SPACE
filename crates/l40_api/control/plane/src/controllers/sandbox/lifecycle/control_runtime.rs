//! The control-plane runtime client: a control verb's connection to the
//! runtime, which wakes the sandbox when a wake can give the row one.

use axum::http::StatusCode;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::Db;

use crate::controllers::ControllerError;
use crate::controllers::sandbox::DEFAULT_BLOCKING_WAIT_TIMEOUT;
use crate::controllers::sandbox::lifecycle_controller::LifecycleController;
use crate::controllers::substrate::{RuntimeClient, SubstrateAdapter};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::Sandbox;

impl LifecycleController {
    pub(crate) async fn control_runtime_client(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        action: super::SandboxAction,
    ) -> Result<RuntimeClient, ControllerError> {
        // Drain gate runs **before** the first `runtime_client(...)` call. The
        // kubernetes substrate's `runtime_client` does in-line recovery on
        // non-dormant recoverable lifecycles (`ensure_pod_exists` +
        // `poll_until_command_ready`) when the pod IP is gone, so a guard
        // placed in the `Err(_)` arm fires too late — by then the substrate
        // has already created a replacement pod targeted at
        // `target_node_id`, which on a draining node is exactly the race
        // we're trying to prevent. Use the unconditional gate (not the
        // dormant-only one) because the k8s recovery / wake path fires for
        // any unreachable runtime, including non-dormant lifecycles.
        //
        // `action` is the caller's verb (`Update`, etc.) so the 409 body
        // names the operation the user actually invoked instead of the
        // misleading literal `wake`.
        super::ensure_resolved_node_not_draining(db, sandbox.id, action).await?;
        // Pass the limiter into the first `runtime_client` call: on the k8s
        // substrate it does in-line recovery (recreating a pod) for a
        // recoverable non-dormant lifecycle whose pod is gone, and that
        // recreation is a real activation the fallback charge below never sees
        // (recovery makes the call succeed, so we never reach the `Err` arm).
        // A live pod that is merely reconnected to charges nothing.
        let charge = crate::controllers::substrate::RecoveryCharge::enforce(
            self.cluster_admission.as_ref(),
            crate::controllers::substrate::CapPolicy::Check,
            crate::controllers::substrate::ActivationAttribution::inherit(
                sandbox.activating_client_id.as_ref(),
            ),
        );
        // The fallback below charges the wake itself.
        let paid = charge.after_charge();
        match self.substrate.runtime_client(sandbox.id, charge).await {
            Ok(client) => Ok(client),
            // A recovery admission refusal from the first call must propagate,
            // not fall into the dormant-wake fallback below, which no-ops the
            // charge for a live lifecycle and then `wake_execution`s the pod
            // back anyway, re-opening the lost-pod bypass. Only genuine "not
            // assigned / unreachable" errors should reach the wake path.
            Err(err) if control_fallback_passes_through(&err) => Err(err),
            // Any other failure wakes and reconnects only where a wake can
            // give the row a runtime; otherwise, including for a label that
            // does not parse, the last arm returns the error.
            Err(_)
                if sandbox
                    .managed_by
                    .parse::<SubstrateKind>()
                    .is_ok_and(SubstrateKind::wakes_after_failed_control_connect) =>
            {
                super::user_admission::admit_user_lifecycle(
                    sandbox.id,
                    super::user_admission::UserLifecycleRequest::ControlWake(action),
                );
                // Fallback wake for a dormant sandbox (the non-recovering
                // `runtime_client` path errored). `wake_execution` spends a real
                // node slot for a suspended (Restore) or created (Cold) sandbox.
                // Fails open on limiter errors.
                let live = crate::client_live_cap::LiveHandoff::new(
                    super::charge_control_wake_activation(self.cluster_admission.as_ref(), sandbox)
                        .await?,
                );
                self.substrate
                    .wake_execution(
                        SandboxApiMetricIdentity::native("spaced"),
                        sandbox,
                        DEFAULT_BLOCKING_WAIT_TIMEOUT,
                        None,
                        // Charged just above; it carries the reservation.
                        paid.clone().with_live(&live),
                    )
                    .await
                    .map_err(ControllerError::from)?;
                live.keep();
                self.substrate.runtime_client(sandbox.id, paid).await
            }
            Err(err) => Err(err),
        }
    }
}

/// Whether `control_runtime_client` returns its first, charged call's error
/// rather than trying the uncharged fallback wake: any `429`, and any
/// activation admission refusal whatever its status. Falling back on a
/// refusal would rebuild the pod under a weaker charge than the one that was
/// just refused. Today every refusal that charge can raise is a `429`; the
/// marker keeps a refusal answered with another status, such as a `503`,
/// from slipping past if that charge ever raises one.
fn control_fallback_passes_through(err: &ControllerError) -> bool {
    err.status() == StatusCode::TOO_MANY_REQUESTS || err.activation_rejection().is_some()
}

#[cfg(test)]
mod tests;
