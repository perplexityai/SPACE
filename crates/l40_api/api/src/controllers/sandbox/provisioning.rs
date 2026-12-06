//! [`SandboxProvisioning`] for [`SandboxController`]: one-line forwards to
//! the controller's own methods and its lifecycle controller, so the public
//! operation executors reach the creates, the update and the federated grant
//! without naming the controller. The two creates forward the response's
//! lifecycle, the one field the create executor reads; the fork restore
//! forwards nothing, as the fork executor reads none.

use pplx_space_postgres_pool::Db;
use pplx_space_public_operation_engine::sandbox_provisioning::SandboxProvisioning;
use pplx_space_sandbox_lifecycle::controller::LifecycleController;
use pplx_space_sandbox_model::SandboxId;

use super::{FederatedSandboxCreateContext, RestoreForkDiskAsNewContext, SandboxController};
use crate::controllers::ControllerError;
use crate::controllers::substrate::AdmittedPoolClaim;
use crate::federated_identity::{FederatedOwner, FederatedServiceGrant};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::{CreateSandboxRequest, Sandbox, UpdateSandboxRequest, User};

#[async_trait::async_trait]
impl SandboxProvisioning for SandboxController {
    fn lifecycle(&self) -> &LifecycleController {
        SandboxController::lifecycle(self)
    }

    async fn create_with_sandbox_id(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        federated: FederatedSandboxCreateContext<'_>,
    ) -> Result<Option<String>, ControllerError> {
        SandboxController::create_with_sandbox_id(
            self,
            db,
            actor,
            req,
            metric_identity,
            sandbox_id,
            federated,
        )
        .await
        .map(|response| response.lifecycle)
    }

    async fn create_with_admitted_pool_claim(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        admitted: AdmittedPoolClaim,
        federated: FederatedSandboxCreateContext<'_>,
    ) -> Result<Option<String>, ControllerError> {
        SandboxController::create_with_admitted_pool_claim(
            self,
            db,
            actor,
            req,
            metric_identity,
            sandbox_id,
            admitted,
            federated,
        )
        .await
        .map(|response| response.lifecycle)
    }

    async fn restore_fork_disk_as_new(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        restore: RestoreForkDiskAsNewContext<'_>,
    ) -> Result<(), ControllerError> {
        SandboxController::restore_fork_disk_as_new(self, db, actor, req, metric_identity, restore)
            .await
            .map(|_| ())
    }

    async fn update(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
        req: UpdateSandboxRequest,
        expected_network_policy_generation: Option<u64>,
    ) -> Result<Option<u64>, ControllerError> {
        SandboxController::update(
            self,
            db,
            sandbox,
            id,
            req,
            expected_network_policy_generation,
        )
        .await
    }

    async fn upsert_federated_service_grant(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        owner: &FederatedOwner,
        grant: &FederatedServiceGrant,
    ) -> Result<(), ControllerError> {
        SandboxController::upsert_federated_service_grant(self, db, sandbox_id, owner, grant).await
    }
}
