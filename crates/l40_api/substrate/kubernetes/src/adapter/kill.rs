//! A kill no worker can be reached for. It succeeds only once the newest
//! launch's pod is shown gone, and it never creates one.
//!
//! The resolver that data-plane calls use takes a replacement pod found under
//! the recorded name into the row, and deletes terminal pods. A kill runs it
//! only after a direct read showed a ready pod that is not known to be another
//! launch's.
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
//! Where nothing recorded can ever show the pod gone, the kill answers as
//! data-plane calls do, without asking for a retry.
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

/// What a direct read of the newest launch's pod showed.
pub(super) enum LaunchPod {
    /// No pod, and the row records that the sandbox no longer runs.
    Gone,
    /// A ready pod, not known to be another launch's: its worker is asked.
    Ready {
        generation: i64,
        pod_uid: Option<String>,
    },
}

pub(super) fn kill_not_finished(why: &str) -> ControllerError {
    ControllerError::service_unavailable(format!("kill not finished: {why}; retry"))
}

/// What data-plane calls answer where no worker is assigned, as to a suspended
/// sandbox. A retry does not change it, so it does not ask for one.
fn unassigned_sandbox() -> ControllerError {
    ControllerError::service_unavailable("sandbox is not assigned to a node-api")
}

impl KubernetesSubstrate {
    /// Reads the newest launch's pod from the apiserver itself. Anything that
    /// is neither of the two answers is a 503.
    pub(super) async fn read_launch_for_kill(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<LaunchPod, ControllerError> {
        self.store
            .require_sandbox(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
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
            return Err(unassigned_sandbox());
        };
        let uid = launch
            .pod_uid
            .as_deref()
            .map(str::trim)
            .and_then(|uid| PodUid::parse(uid).ok());
        let read = tokio::time::timeout(
            self.budgets.readiness_pod_get,
            self.read_pod_for_kill(&launch.pod_namespace, &launch.pod_name),
        )
        .await;
        let pod = match read {
            Ok(Ok(pod)) => pod,
            Ok(Err(error)) => {
                tracing::warn!(%sandbox_id, %error, "a kill could not read the launch's pod");
                return Err(kill_not_finished("the runtime could not be read"));
            }
            Err(_) => return Err(kill_not_finished("the runtime could not be read")),
        };
        let may_settle =
            kill_may_settle(&launch.lifecycle) && !launch.attempt_live && !launch.upgrade_unsettled;
        if let Some(pod) = pod {
            // A pod of another launch under the name is left alone.
            if uid
                .as_ref()
                .is_some_and(|uid| pod.uid() != Some(uid.as_str()))
            {
                return Err(kill_not_finished("the runtime is still there"));
            }
            // A ready pod's worker may only be slow to answer.
            if pod.is_ready() && !pod.is_terminal() && !pod.is_deleting() {
                return Ok(LaunchPod::Ready {
                    generation: launch.generation,
                    pod_uid: pod.uid().map(str::to_owned),
                });
            }
            if let Some(uid) = uid
                && may_settle
                && !pod.is_deleting()
            {
                self.delete_launch_pod(sandbox_id, &launch, &uid).await;
            }
            return Err(kill_not_finished("the runtime is still there"));
        }
        if is_suspended_lifecycle(&launch.lifecycle) {
            return Err(unassigned_sandbox());
        }
        if !may_settle {
            return Err(kill_not_finished("other work holds the sandbox"));
        }
        let Some(uid) = uid else {
            use SandboxLifecycle as L;
            // No create is on its way to record a uid for these.
            let failed_recovery = execution.as_ref().is_some_and(|row| {
                row.generation == launch.generation
                    && row.state == ActiveExecutionState::RecoveryFailed
            });
            let settled = matches!(
                launch.lifecycle.parse::<L>(),
                Ok(L::Created | L::Paused | L::Stopped | L::Quarantined | L::Failed)
            );
            return Err(if failed_recovery || settled {
                unassigned_sandbox()
            } else {
                kill_not_finished("the launch's identity is not recorded yet")
            });
        };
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
        Ok(LaunchPod::Gone)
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

    /// The worker of the pod the direct read showed, and of no other: resolving
    /// may meet a newer launch, which the kill leaves alone.
    pub(super) async fn ready_launch_client(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
    ) -> Result<RuntimeClient, ControllerError> {
        let still_there = || kill_not_finished("the runtime is still there");
        let pod = match self.resolve_pod_instance(sandbox_id).await {
            Ok(Some(pod)) => pod,
            Ok(None) => return Err(still_there()),
            Err(error) => {
                tracing::warn!(%sandbox_id, %error, "a kill could not reach a ready pod");
                return Err(still_there());
            }
        };
        if pod.sandbox_restoring || pod.unsettled_stopped_upgrade {
            return Err(still_there());
        }
        if pod.generation != generation || pod.pod_uid.as_ref().map(PodUid::as_str) != pod_uid {
            return Err(kill_not_finished(
                "the sandbox changed while it was checked",
            ));
        }
        self.kept_worker_client(&pod).await.map_err(|error| {
            tracing::warn!(%sandbox_id, %error, "a kill could not reach a ready pod");
            still_there()
        })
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

    /// Best effort: the kill answers 503 either way, and its retry reads again.
    ///
    /// The pod may hold the only copy of a suspending guest's state, and its
    /// uid does not change when a suspend takes it. So the launch is checked
    /// again here, and its row stays locked until the apiserver has answered.
    async fn delete_launch_pod(&self, sandbox_id: SandboxId, seen: &NewestLaunch, uid: &PodUid) {
        let row = match self
            .store
            .lock_launch_for_pod_delete(sandbox_id, seen)
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(%sandbox_id, %error, "a kill could not check a pod before deleting it");
                return;
            }
        };
        let pod_name = seen.pod_name.as_str();
        let pods: Api<Pod> = Api::namespaced(self.k8s.client.clone(), &seen.pod_namespace);
        let params = pod_delete_params(uid, None);
        let delete = pods.delete(pod_name, &params);
        match tokio::time::timeout(self.budgets.readiness_pod_get, delete).await {
            Ok(Ok(_)) => {}
            Ok(Err(kube::Error::Api(response))) if matches!(response.code, 404 | 409) => {}
            Ok(Err(error)) => {
                tracing::warn!(%pod_name, %error, "a kill could not delete a pod");
            }
            Err(_) => tracing::warn!(%pod_name, "a kill's pod delete was not answered"),
        }
        // Nothing was written; this only releases the lock before the answer.
        if let Err(error) = row.rollback().await {
            tracing::warn!(%sandbox_id, %error, "a kill could not release a sandbox row");
        }
    }
}
