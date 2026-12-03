//! [`SandboxController`]'s one-line delegates to [`SandboxLifecycle`], so its
//! callers keep calling the controller.

use super::SandboxController;
use super::lifecycle::SandboxAction;
use super::sandbox_lifecycle::SandboxLifecycle;
use super::updates::{AccessIdleTimeoutOutcome, AutoLifecycleTouchOutcome};
use crate::controllers::ControllerError;
use crate::controllers::substrate::{ActivationClient, RuntimeClient};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::{Sandbox, SandboxActivationRequest};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_postgres_pool::{Db, Tx};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::access_idle_update::Operation as AccessIdleOperation;

impl SandboxController {
    #[cfg(test)]
    pub(super) async fn resume_request_with_current_policy(
        &self,
        db: &Db,
        id: SandboxId,
        client: &mut RuntimeClient,
        activation: crate::controllers::substrate::ActivationOptions,
    ) -> Result<pplx_space_sbx_mgr_client::proto::ResumeRequest, ControllerError> {
        self.lifecycle
            .resume_request_with_current_policy(db, id, client, activation)
            .await
    }

    pub(super) async fn reachable_runtime_client_or_unavailable(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<RuntimeClient, ControllerError> {
        self.lifecycle
            .reachable_runtime_client_or_unavailable(sandbox_id)
            .await
    }

    pub(super) async fn admit_cluster_cold_create(&self) -> Result<(), ControllerError> {
        self.lifecycle.admit_cluster_cold_create().await
    }

    #[cfg(all(test, feature = "kubernetes"))]
    pub(super) async fn admit_action_cluster_activation(
        &self,
        action: SandboxAction,
        lifecycle: Option<pplx_space_sandbox_model::SandboxLifecycle>,
        sandbox_id: SandboxId,
        attribution: &crate::controllers::substrate::ActivationAttribution,
    ) -> Result<Option<crate::client_live_cap::LiveReservation>, ControllerError> {
        self.lifecycle
            .admit_action_cluster_activation(action, lifecycle, sandbox_id, attribution)
            .await
    }

    pub async fn delete(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        self.lifecycle.delete(db, id, sandbox).await
    }

    pub async fn delete_control_plane(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        self.lifecycle.delete_control_plane(db, id, sandbox).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn action(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
        metric_identity: SandboxApiMetricIdentity,
        action: SandboxAction,
        activation: Option<SandboxActivationRequest>,
        activating_client: ActivationClient,
    ) -> Result<serde_json::Value, ControllerError> {
        self.lifecycle
            .action(
                db,
                id,
                sandbox,
                metric_identity,
                action,
                activation,
                activating_client,
            )
            .await
    }

    pub(crate) async fn control_runtime_client(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        action: SandboxAction,
    ) -> Result<RuntimeClient, ControllerError> {
        self.lifecycle
            .control_runtime_client(db, sandbox, action)
            .await
    }

    pub async fn set_snapshots_enabled_desired(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        enabled: bool,
    ) -> Result<serde_json::Value, ControllerError> {
        self.lifecycle
            .set_snapshots_enabled_desired(db, sandbox, enabled)
            .await
    }

    pub(super) async fn persist_auto_lifecycle_policy(
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        policy: &AutoLifecyclePolicy,
    ) -> Result<(), ControllerError> {
        SandboxLifecycle::persist_auto_lifecycle_policy(tx, sandbox_id, policy).await
    }

    pub(crate) async fn set_access_idle_timeout(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        timeout_secs: u32,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        expected_policy: Option<&AutoLifecyclePolicy>,
    ) -> Result<AccessIdleTimeoutOutcome, ControllerError> {
        self.lifecycle
            .set_access_idle_timeout(
                db,
                sandbox,
                timeout_secs,
                observed_at,
                deadline,
                expected_policy,
            )
            .await
    }

    pub(crate) async fn update_access_idle_deadline(
        &self,
        sandbox: &Sandbox,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        operation: AccessIdleOperation,
    ) -> Result<(), ControllerError> {
        self.lifecycle
            .update_access_idle_deadline(sandbox, observed_at, deadline, operation)
            .await
    }

    #[cfg(test)]
    pub(super) async fn send_access_idle_deadline(
        &self,
        client: RuntimeClient,
        sandbox_id: SandboxId,
        generation: i64,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        operation: AccessIdleOperation,
    ) -> Result<(), ControllerError> {
        self.lifecycle
            .send_access_idle_deadline(
                client,
                sandbox_id,
                generation,
                observed_at,
                deadline,
                operation,
            )
            .await
    }

    pub(crate) async fn touch_auto_lifecycle_access_if_started(
        &self,
        sandbox: &Sandbox,
        observed_at: prost_types::Timestamp,
    ) -> Result<AutoLifecycleTouchOutcome, ControllerError> {
        self.lifecycle
            .touch_auto_lifecycle_access_if_started(sandbox, observed_at)
            .await
    }

    pub async fn rollback(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
        snapshot_name: String,
        auto_restart: bool,
    ) -> Result<serde_json::Value, ControllerError> {
        self.lifecycle
            .rollback(db, sandbox, id, snapshot_name, auto_restart)
            .await
    }

    pub(super) async fn rollback_created_sandbox(&self, db: &Db, sandbox_id: SandboxId) {
        self.lifecycle
            .rollback_created_sandbox(db, sandbox_id)
            .await
    }
}
