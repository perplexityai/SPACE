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
    /// (`guarded_pod` set) the row can come to run for another pod after
    /// the Wake compared it. The write compares again in its own transaction
    /// and refuses a STARTED or PAUSED row whose route names another pod, or
    /// none, with `FailedPrecondition`, writing nothing. When the write is
    /// refused because the row is in a state other than `paused`,
    /// [`GuardedStartPod::found_row_changed`] is set and the Wake reads the
    /// row again. The same happens, before the write, for a `paused` row on
    /// another node execution than the one the Wake decided from: the read
    /// and the write hold the same database guard. A `paused` row on another
    /// execution generation keeps the refusal.
    ///
    /// [`GuardedStartPod::found_row_changed`]: super::super::start::GuardedStartPod::found_row_changed
    pub(super) async fn begin_resident_resume(
        &self,
        sandbox_id: &str,
        activation_policy: Option<(&AutoLifecyclePolicy, Option<ExecutionGeneration>)>,
        guarded_pod: Option<&super::super::start::GuardedStartPod>,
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
        if let Some(guarded_pod) = guarded_pod {
            if let Some(row) = crate::db::read::sandbox(&db, sandbox_id)
                .map_err(|error| Status::internal(format!("db error: {error}")))?
                .filter(|row| {
                    row.state.is_unowned(SandboxState::Paused)
                        && !crate::db::route_names_another_live_pod(
                            row,
                            Some(guarded_pod.pod_uid()),
                        )
                })
            {
                guarded_pod.require_node_execution(&row)?;
            }
            let begun = crate::db::begin_resident_resume_for_pod(
                &db,
                sandbox_id,
                activation_policy.map(|(policy, generation)| (generation, policy)),
                guarded_pod.pod_uid(),
            );
            let refused = match &begun {
                Ok(crate::db::PodResumeBegin::WithPolicy(applied)) => !applied,
                Ok(crate::db::PodResumeBegin::WithoutPolicy(outcome)) => {
                    !matches!(outcome, crate::db::StateWriteOutcome::Applied { .. })
                }
                Ok(crate::db::PodResumeBegin::OtherPod) | Err(_) => false,
            };
            if refused
                && crate::db::read::sandbox(&db, sandbox_id)
                    .map_err(|error| Status::internal(format!("db error: {error}")))?
                    .is_some_and(|row| !row.state.is_unowned(SandboxState::Paused))
            {
                guarded_pod.mark_row_changed();
            }
            return match begun {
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
