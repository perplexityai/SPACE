//! The write that starts a resident resume: `paused → resuming` in the
//! node-local SQLite `sandboxes.state`.

use super::super::cleanup_support::require_state_write_from;
use super::*;

#[cfg(test)]
mod tests;

#[cfg(test)]
tokio::task_local! {
    /// Holds a resume between its pre-wake policy gate and this write, so a
    /// test can move the row in that window.
    static BEGIN_BARRIER: Arc<super::super::cleanup_executor::TestAdmissionBarrier>;
}

impl SandboxManagerService {
    /// Persist `resuming` for the `paused` row `resume_after_wake_lock`
    /// validated before its pre-wake policy gate.
    ///
    /// Stop takes neither the wake nor the artifact lock, and its runtime gate
    /// admits the paused VM because its `fc.pid` resolves, so Stop can settle
    /// `stopped` during the gate. Each branch
    /// therefore writes only over `paused`, and a resume that lost the race
    /// fails here, before any node-manager call: with an activation policy as
    /// `FailedPrecondition`, without one as `Aborted`.
    ///
    /// Start doesn't take the wake lock either, so for a `GuardedWake`
    /// (`guarded_pod_uid` set) the row can come to run for another pod after
    /// the Wake compared it. The write compares again in its own transaction
    /// and refuses a STARTED or PAUSED row whose route names another pod, or
    /// none, with `FailedPrecondition`, writing nothing.
    pub(super) async fn begin_resident_resume(
        &self,
        sandbox_id: &str,
        activation_policy: Option<(&AutoLifecyclePolicy, Option<ExecutionGeneration>)>,
        guarded_pod_uid: Option<&pplx_space_k8s_ids::PodUid>,
    ) -> Result<(), Status> {
        #[cfg(test)]
        if let Ok(barrier) = BEGIN_BARRIER.try_with(Arc::clone) {
            barrier.entered.notify_one();
            let _permit = barrier.release.acquire().await.unwrap();
        }
        let db = self.db_conn()?;
        let policy_admission_error =
            |error| Status::internal(format!("resume policy admission failed: {error}"));
        let changed = || Status::failed_precondition("resident execution changed before resume");
        if let Some(pod_uid) = guarded_pod_uid {
            return match crate::db::begin_resident_resume_for_pod(
                &db,
                sandbox_id,
                activation_policy.map(|(policy, generation)| (generation, policy)),
                pod_uid,
            ) {
                Err(error) if activation_policy.is_some() => Err(policy_admission_error(error)),
                Err(error) => require_state_write_from(Err(error), "begin resident resume"),
                Ok(crate::db::PodResumeBegin::OtherPod) => {
                    Err(Status::failed_precondition(format!(
                        "GuardedWake: {}, not the pod the request names",
                        crate::db::ActivationOperationError::OtherPod
                    )))
                }
                Ok(crate::db::PodResumeBegin::WithPolicy(true)) => Ok(()),
                Ok(crate::db::PodResumeBegin::WithPolicy(false)) => Err(changed()),
                Ok(crate::db::PodResumeBegin::WithoutPolicy(outcome)) => {
                    require_state_write_from(Ok(outcome), "begin resident resume")
                }
            };
        }
        if let Some((policy, generation)) = activation_policy {
            if !crate::db::begin_resident_resume_with_policy(&db, sandbox_id, generation, policy)
                .map_err(policy_admission_error)?
            {
                return Err(changed());
            }
            return Ok(());
        }
        require_state_write_from(
            crate::db::update_state_from(&db, sandbox_id, &crate::db::edges::RESUME_BEGIN),
            "begin resident resume",
        )
    }
}
