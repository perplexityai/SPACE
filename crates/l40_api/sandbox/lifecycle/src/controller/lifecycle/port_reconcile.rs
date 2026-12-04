//! Re-arming a sandbox's open port exposures by enqueueing their
//! reconciliation again: one port that is open but not yet applied on the
//! sandbox's node, or, best-effort, every open port once a lifecycle action
//! has brought the sandbox back.

use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_state_reconciliation::ReconcileReason;
use pplx_space_substrate::fetch_sandbox;

use crate::controller::LifecycleController;
use crate::port_exposure::SandboxPortExposure;
use crate::reconcile_queue::{ReconcileRef, enqueue_sandbox_reconcile_and_trigger};
use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;
use pplx_space_substrate::controller_error::{ControllerError, db_contention_error};

impl LifecycleController {
    pub async fn reconcile_sandbox_port_exposure(
        &self,
        db: &Db,
        _sandbox: &Sandbox,
        exposure: SandboxPortExposure,
    ) -> Result<SandboxPortExposure, ControllerError> {
        enqueue_sandbox_reconcile_and_trigger(
            db,
            exposure.sandbox_id,
            &[ReconcileRef::sandbox_desired_state(exposure.sandbox_id)],
            ReconcileReason::SandboxPortExposureUpdated,
        )
        .await
        .map_err(|error| {
            tracing::warn!(
                sandbox_id = %exposure.sandbox_id,
                %error,
                "failed to enqueue sandbox port exposure reconciliation"
            );
            db_contention_error(
                "failed to enqueue sandbox port exposure reconciliation",
                &error,
            )
        })?;
        Ok(exposure)
    }

    pub(super) async fn reconcile_open_sandbox_port_exposures_best_effort(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) {
        let Ok(Some(sandbox)) = fetch_sandbox(db, sandbox_id).await else {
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
                .reconcile_sandbox_port_exposure(db, &sandbox, exposure.into())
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
