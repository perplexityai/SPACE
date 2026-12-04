//! [`SandboxProvisioning`] for [`SandboxController`]: one-line forwards to
//! the controller's own methods, so the public operation executors reach the
//! creates, the update and the federated and egress-profile reads without
//! naming the controller. Each create forwards the response's lifecycle, the
//! one field an executor reads.

use pplx_space_postgres_pool::Db;
use pplx_space_public_operation_engine::sandbox_provisioning::SandboxProvisioning;
use pplx_space_sandbox_model::SandboxId;

use super::{FederatedSandboxCreateContext, RestoreForkDiskAsNewContext, SandboxController};
use crate::controllers::ControllerError;
use crate::controllers::substrate::AdmittedPoolClaim;
use crate::egress_profiles::EgressProfileSelection;
use crate::federated_identity::{FederatedOwner, FederatedServiceGrant};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::{CreateSandboxRequest, Sandbox, UpdateSandboxRequest, User};

#[async_trait::async_trait]
impl SandboxProvisioning for SandboxController {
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
    ) -> Result<Option<String>, ControllerError> {
        SandboxController::restore_fork_disk_as_new(self, db, actor, req, metric_identity, restore)
            .await
            .map(|response| response.lifecycle)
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

    async fn load_egress_profiles(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) -> Result<EgressProfileSelection, ControllerError> {
        crate::egress_profiles::load(db, sandbox_id).await
    }

    fn sandbox_matches_federated_owner(&self, sandbox: &Sandbox, owner: &FederatedOwner) -> bool {
        super::sandbox_matches_federated_owner(sandbox, owner)
    }
}
