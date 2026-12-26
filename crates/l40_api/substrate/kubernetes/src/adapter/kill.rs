//! A kill whose launch has lost its pod. Once a direct read shows the pod of
//! the newest launch gone, the kill settles that launch and creates no pod.
//! Every other kill goes on as any call that needs a worker does.
//!
//! The gone pod's execution is retired by the cleanup data-plane calls use,
//! which refuses once the execution has moved since it was read.
//!
//! That cleanup clears the pod's identity from a failed recovery it cannot
//! suspend. A kill retires such a launch as any other, so that the row still
//! names it when the kill is repeated.
//!
//! A kill does not settle a suspended sandbox, including one that cleanup has
//! just suspended. It answers as data-plane calls do.
//!
//! Nor does it settle a `started` sandbox whose lost pod left nothing to
//! restore from now. Where recovery would refuse or wait, the kill answers in
//! recovery's words and writes nothing.
//!
//! The row then reads `stopped`, so a create that was on its way for a sandbox
//! that was not stopped is refused at its claim. Not covered: a process that
//! stalls past its operation claim and then wakes can still start a stopped
//! sandbox, because a start of a stopped row claims from `stopped`.

use super::*;
use pplx_space_sandbox_store::k8s_executions::NewestLaunch;

/// Whether a gone pod can settle a kill of a row in `lifecycle`. The others
/// are held by a teardown, a suspend or a restore that finishes on its own.
fn kill_may_settle(lifecycle: &str) -> bool {
    use SandboxLifecycle as L;
    matches!(
        lifecycle.parse::<L>(),
        Ok(L::Created
            | L::Creating
            | L::Starting
            | L::Started
            | L::Pausing
            | L::Paused
            | L::Resuming
            | L::Checkpointing
            | L::Stopped
            | L::Quarantined
            | L::Failed)
    )
}

fn kill_not_finished(why: &str) -> ControllerError {
    ControllerError::service_unavailable(format!("kill not finished: {why}; retry"))
}

/// What data-plane calls answer where no worker is assigned, as to a suspended
/// sandbox. A retry does not change it, so it does not ask for one.
fn unassigned_sandbox() -> ControllerError {
    ControllerError::service_unavailable("sandbox is not assigned to a node-api")
}

impl KubernetesSubstrate {
    /// Settles the newest launch if the apiserver itself shows its pod gone.
    /// `false` where it does not: the pod is there, the read failed, or no
    /// pod uid is recorded to ask about. An error means the pod is gone and
    /// the kill cannot be recorded, so no pod may be created for it either.
    pub(super) async fn settle_gone_launch_for_kill(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, ControllerError> {
        // Read before the apiserver is asked, so that the cleanup refuses an
        // execution that anything else has claimed since.
        let execution = self
            .store
            .active_execution_status(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        let Some(launch) = self
            .store
            .newest_launch(sandbox_id)
            .await
            .map_err(ControllerError::from)?
        else {
            return Ok(false);
        };
        let Some(uid) = launch
            .pod_uid
            .as_deref()
            .map(str::trim)
            .and_then(|uid| PodUid::parse(uid).ok())
        else {
            return Ok(false);
        };
        let read = tokio::time::timeout(
            self.budgets.readiness_pod_get,
            self.read_pod_for_kill(&launch.pod_namespace, &launch.pod_name),
        )
        .await;
        match read {
            Ok(Ok(None)) => {}
            Ok(Ok(Some(_))) => return Ok(false),
            Ok(Err(error)) => {
                tracing::warn!(%sandbox_id, %error, "a kill could not read the launch's pod");
                return Ok(false);
            }
            Err(_) => {
                tracing::warn!(%sandbox_id, "a kill's read of the launch's pod was not answered");
                return Ok(false);
            }
        }
        let may_settle =
            kill_may_settle(&launch.lifecycle) && !launch.attempt_live && !launch.upgrade_unsettled;
        if is_suspended_lifecycle(&launch.lifecycle) {
            return Err(unassigned_sandbox());
        }
        if !may_settle {
            return Err(kill_not_finished("other work holds the sandbox"));
        }
        self.refuse_as_recovery_would(sandbox_id, &launch, &uid, execution.as_ref())
            .await
            .map_err(ControllerError::from)?;
        let changed = || kill_not_finished("the sandbox changed while it was checked");
        if let Some(execution) = execution {
            if execution.generation != launch.generation
                || execution.pod_uid.as_ref().map(PodUid::as_str) != Some(uid.as_str())
            {
                return Err(changed());
            }
            self.retire_gone_launch(sandbox_id, &execution, &uid)
                .await
                .map_err(|error| {
                    tracing::warn!(%sandbox_id, %error, "a kill could not retire a gone launch");
                    changed()
                })?;
        }
        // The cleanup leaves the execution active where something else owns
        // the teardown, and returns the same success.
        let Some(after) = self
            .store
            .newest_launch(sandbox_id)
            .await
            .map_err(ControllerError::from)?
        else {
            return Err(changed());
        };
        // The cleanup suspends a sandbox that has a current suspend snapshot.
        if is_suspended_lifecycle(&after.lifecycle) {
            return Err(unassigned_sandbox());
        }
        if after.active
            || after.generation != launch.generation
            || after.pod_uid != launch.pod_uid
            || after.lifecycle != launch.lifecycle
            || !self
                .store
                .stop_for_gone_launch(sandbox_id, &after)
                .await
                .map_err(ControllerError::from)?
        {
            return Err(changed());
        }
        Ok(true)
    }

    /// `None` only for a `Status` failure with code 404 and reason `NotFound`,
    /// so that no answer short of the apiserver's "no such pod" counts. The
    /// client's `get_opt` goes by the reason alone.
    async fn read_pod_for_kill(
        &self,
        namespace: &str,
        pod_name: &str,
    ) -> Result<Option<SandboxPodView>, kube::Error> {
        let pods: Api<Pod> = Api::namespaced(self.k8s.client.clone(), namespace);
        match pods.get(pod_name).await {
            Ok(pod) => Ok(Some(SandboxPodView::from(pod))),
            Err(kube::Error::Api(status))
                if status.is_failure() && status.code == 404 && status.reason == "NotFound" =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Retires a gone pod's execution as data-plane calls do, keeping the pod's
    /// identity on the row.
    async fn retire_gone_launch(
        &self,
        sandbox_id: SandboxId,
        execution: &ActiveExecutionStatusRow,
        uid: &PodUid,
    ) -> Result<(), SubstrateError> {
        if execution.state != ActiveExecutionState::RecoveryFailed {
            return self
                .retire_authoritatively_missing_pod(sandbox_id, execution, None, true)
                .await;
        }
        if !self
            .store
            .suspend_gone_failed_recovery(sandbox_id, execution)
            .await?
        {
            self.store
                .forget_missing_pod_tracking_if_unchanged(sandbox_id, execution, Some(uid.as_str()))
                .await?;
        }
        Ok(())
    }

    /// Returns what a recovery of this sandbox would refuse or wait on. Only
    /// reads, so nothing has changed when it does.
    async fn refuse_as_recovery_would(
        &self,
        sandbox_id: SandboxId,
        launch: &NewestLaunch,
        uid: &PodUid,
        execution: Option<&ActiveExecutionStatusRow>,
    ) -> Result<(), SubstrateError> {
        if launch.lifecycle.parse() != Ok(SandboxLifecycle::Started) {
            return Ok(());
        }
        // Recovery keeps the execution of a pod the cache still holds, or of
        // one it has already claimed. Otherwise it retires it and claims the
        // next.
        let cached = self
            .lookup_sandbox_pod(&launch.pod_name)
            .is_some_and(|pod| pod.uid() == Some(uid.as_str()));
        if !cached && self.store.retirement_would_suspend(sandbox_id).await? {
            return Ok(());
        }
        use ActiveExecutionState::{Recovering, RecoveryFailed};
        let kept =
            cached || execution.is_some_and(|row| matches!(row.state, Recovering | RecoveryFailed));
        if kept
            && self
                .store
                .suspend_upload_holds(sandbox_id, launch.generation)
                .await?
        {
            return Err(SubstrateError::suspend_in_flight(sandbox_id));
        }
        if !self.store.prior_state_exists(sandbox_id).await? {
            return Ok(());
        }
        let generation =
            ExecutionGeneration::new(launch.generation + i64::from(!kept)).map_err(|error| {
                SubstrateError::Failed {
                    message: format!("invalid execution generation: {error}"),
                }
            })?;
        let context = self.store.unclaimed_restore_context(sandbox_id).await?;
        self.started_recovery_pin_or_refusal(sandbox_id, generation, context)
            .await
            .map(drop)
    }
}
