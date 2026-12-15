//! [`SandboxController`]'s one-line delegates to [`LifecycleController`], so
//! its callers keep calling the controller: one for every `pub` method, and
//! for every other method that code outside the lifecycle calls through the
//! controller.

use super::SandboxController;
use super::lifecycle::{IdleDeleteGuard, SandboxAction};
#[cfg(doc)]
use super::lifecycle_controller::LifecycleController;
use super::updates::{AccessIdleTimeoutOutcome, AutoLifecycleTouchOutcome};
use crate::controllers::ControllerError;
use crate::controllers::substrate::{ActivationClient, RuntimeClient};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::{Sandbox, SandboxActivationRequest};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::access_idle_update::Operation as AccessIdleOperation;

impl SandboxController {
    /// Forwards to `LifecycleController::admit_cluster_cold_create`.
    ///
    /// [`LifecycleController::admit_cluster_activation`] for a cold create,
    /// the one activation that always builds a new pod kube-scheduler places,
    /// which the slot check also reads.
    pub(super) async fn admit_cluster_cold_create(&self) -> Result<(), ControllerError> {
        self.lifecycle.admit_cluster_cold_create().await
    }

    /// Forwards to `LifecycleController::delete`.
    pub async fn delete(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        self.lifecycle.delete(db, id, sandbox).await
    }

    /// Forwards to `LifecycleController::delete_control_plane`.
    pub async fn delete_control_plane(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        self.lifecycle.delete_control_plane(db, id, sandbox).await
    }

    /// Forwards to `LifecycleController::delete_control_plane_with_guard`.
    pub(crate) async fn delete_control_plane_with_guard(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
        idle_guard: Option<IdleDeleteGuard>,
    ) -> Result<(), ControllerError> {
        self.lifecycle
            .delete_control_plane_with_guard(db, id, sandbox, idle_guard)
            .await
    }

    /// Forwards to `LifecycleController::action`.
    #[allow(
        clippy::too_many_arguments,
        reason = "forwards LifecycleController::action's parameters unchanged"
    )]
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

    pub(crate) async fn connect_wake(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        identity: SandboxApiMetricIdentity,
        in_place: Option<pplx_space_sbx_mgr_client::proto::SandboxLifecycleState>,
        client: ActivationClient,
        started: std::time::Instant,
    ) -> Result<(), ControllerError> {
        use crate::metrics::sandbox::api::{
            ReconnectOutcome as Outcome, ReconnectReason as Reason, ReconnectTerminalPhase as Phase,
        };
        use AutoLifecycleTouchOutcome::{AlreadyCurrent, Applied, Disabled};
        use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
        let lifecycle = &self.lifecycle;
        let args = (None, client);
        let run =
            |action| lifecycle.tracked_action(db, sandbox, identity, action, args, Some(started));
        let now = std::time::SystemTime::now();
        let result = match in_place {
            Some(SandboxLifecycleState::Started) => self
                .touch_auto_lifecycle_access_if_started(sandbox, now.into())
                .await
                .and_then(|outcome| match outcome {
                    Applied | AlreadyCurrent | Disabled => Ok(()),
                    _ => Err(ControllerError::service_unavailable(
                        "resident keepalive failed",
                    )),
                }),
            Some(SandboxLifecycleState::Paused) => {
                let budget = super::DEFAULT_BLOCKING_WAIT_TIMEOUT;
                let remaining = budget.saturating_sub(started.elapsed());
                let resume = Box::pin(run(SandboxAction::Resume));
                let elapsed = ControllerError::service_unavailable("connect deadline elapsed");
                tokio::time::timeout(remaining, resume)
                    .await
                    .unwrap_or(Err(elapsed))
                    .map(drop)
            }
            _ => return Box::pin(run(SandboxAction::Wake)).await.map(drop),
        };
        let (outcome, phase, reason) = if result.is_err() {
            (Outcome::WakeFailed, Phase::Api, Reason::Unavailable)
        } else if in_place == Some(SandboxLifecycleState::Started) {
            (Outcome::Connected, Phase::NoWake, Reason::NoWakeNeeded)
        } else {
            (Outcome::WakeSubmitted, Phase::Ready, Reason::Ok)
        };
        use super::record_reconnect_attempt as record;
        let initial = &sandbox.lifecycle;
        record(identity, initial, outcome, phase, reason, started);
        result
    }

    /// Forwards to `LifecycleController::stats`.
    pub async fn stats(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
    ) -> Result<pplx_space_sbx_mgr_client::proto::StatsResponse, ControllerError> {
        self.lifecycle.stats(db, sandbox, id).await
    }

    /// Forwards to `LifecycleController::control_runtime_client`.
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

    /// Forwards to `LifecycleController::set_snapshots_enabled_desired`.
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

    /// Forwards to `LifecycleController::set_auto_lifecycle_policy`.
    pub async fn set_auto_lifecycle_policy(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        policy: AutoLifecyclePolicy,
    ) -> Result<(), ControllerError> {
        self.lifecycle
            .set_auto_lifecycle_policy(db, sandbox, policy)
            .await
    }

    /// Forwards to `LifecycleController::set_access_idle_timeout`.
    ///
    /// Persist timeout intent. A call that leaves the normalized policy
    /// unchanged and matches any `expected_policy` is decided from one unlocked
    /// read when that read settles runtime presence: created, paused or
    /// suspended (stored only), or started with a known execution generation
    /// (runtime reset). Such a call is ordered before any writer still holding
    /// the sandbox row lock. Every other call reads under the row lock, so its
    /// absence decision serializes with execution acquisition. The request
    /// budget includes the transaction and any observation of an already-owned
    /// activation; this never starts one.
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

    /// Forwards to `LifecycleController::update_access_idle_deadline`.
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

    /// Forwards to `LifecycleController::touch_auto_lifecycle_access_if_started`.
    pub(crate) async fn touch_auto_lifecycle_access_if_started(
        &self,
        sandbox: &Sandbox,
        observed_at: prost_types::Timestamp,
    ) -> Result<AutoLifecycleTouchOutcome, ControllerError> {
        self.lifecycle
            .touch_auto_lifecycle_access_if_started(sandbox, observed_at)
            .await
    }

    /// Forwards to `LifecycleController::rollback`.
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

    /// Forwards to `LifecycleController::rollback_created_sandbox`.
    #[cfg(all(test, feature = "kubernetes"))]
    pub(super) async fn rollback_created_sandbox(&self, db: &Db, sandbox_id: SandboxId) {
        self.lifecycle
            .rollback_created_sandbox(db, sandbox_id)
            .await
    }

    /// Forwards to `LifecycleController::rollback_fenced`.
    pub(super) async fn rollback_created_sandbox_fenced(
        &self,
        db: &Db,
        id: SandboxId,
        fence: pplx_space_sandbox_store::create::CreateRollbackFence,
    ) -> bool {
        self.lifecycle.rollback_fenced(db, id, Some(fence)).await
    }

    pub(super) async fn rollback_created_and_release_lease(
        &self,
        db: &Db,
        id: SandboxId,
        fence: pplx_space_sandbox_store::create::CreateRollbackFence,
        lease: Option<pplx_space_substrate::ActivationLeaseCompletion>,
    ) -> bool {
        use pplx_space_substrate::SubstrateAdapter;
        let removed = self.rollback_created_sandbox_fenced(db, id, fence).await;
        if !removed {
            self.lifecycle
                .substrate
                .complete_activation_lease(id, lease)
                .await;
        }
        removed
    }
}
