//! Re-arming a sandbox's open port exposures by enqueueing their
//! reconciliation again: one port that is open but not yet applied on the
//! sandbox's node, or, best-effort, every open port once a lifecycle action
//! has brought the sandbox back.

use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_state_reconciliation::ReconcileReason;
use pplx_space_substrate::fetch_sandbox;

use crate::controller::LifecycleController;
use crate::reconcile_queue::{ReconcileRef, enqueue_sandbox_reconcile_and_trigger};
use pplx_space_substrate::controller_error::{ControllerError, db_contention_error};

impl LifecycleController {
    /// Enqueue the reconciliation of `sandbox_id`'s port exposures again, so
    /// its node re-applies an open port it has not applied yet.
    pub async fn reconcile_sandbox_port_exposure(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) -> Result<(), ControllerError> {
        enqueue_sandbox_reconcile_and_trigger(
            db,
            sandbox_id,
            &[ReconcileRef::sandbox_desired_state(sandbox_id)],
            ReconcileReason::SandboxPortExposureUpdated,
        )
        .await
        .map_err(|error| {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                %error,
                "failed to enqueue sandbox port exposure reconciliation"
            );
            db_contention_error(
                "failed to enqueue sandbox port exposure reconciliation",
                &error,
            )
        })?;
        Ok(())
    }

    pub(super) async fn reconcile_open_sandbox_port_exposures_best_effort(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) {
        // A sandbox with no row, or one whose read failed, re-arms nothing.
        let Ok(Some(_)) = fetch_sandbox(db, sandbox_id).await else {
            return;
        };
        let Ok(exposures) =
            pplx_space_sandbox_store::port_exposures::list_open(db, sandbox_id).await
        else {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                "failed to load sandbox port exposures for reconciliation"
            );
            return;
        };

        for exposure in exposures {
            if let Err(error) = self
                .reconcile_sandbox_port_exposure(db, exposure.sandbox_id)
                .await
            {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    %error,
                    "failed to reconcile sandbox port exposure"
                );
            }
        }
    }
}
