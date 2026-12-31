use pplx_space_node_runtime_core::cgroup::MemoryAllocation;
use pplx_space_node_runtime_core::proto::UsageTransition;
use pplx_space_node_runtime_core::usage_report;

use super::*;
use crate::usage::{Fact, Transition};

#[cfg(test)]
mod tests;

impl RuntimeSupervisorService {
    /// Takes the same locks as a limit update, so a report never lands in the
    /// middle of one, and never for an execution that was replaced.
    pub(super) async fn record_usage_transition_owned(
        &self,
        req: RecordUsageTransitionRequest,
        caller: Option<launch::ProcessHandle>,
    ) -> Result<Response<RecordUsageTransitionResponse>, Status> {
        let sandbox_id = parse_sandbox_id(&req.sandbox_id)?;
        let fact = parse_fact(&req)?;
        let launch_lock = self.launch_lock((sandbox_id, FIRECRACKER_LAUNCH_LOCK.to_string()));
        let _launch_guard = await_runtime_lock(launch_lock.lock()).await?;
        let runtime_lock = self.runtime_lock(sandbox_id);
        let _runtime_guard = await_runtime_lock(runtime_lock.read()).await?;
        execution::check_caller(caller.as_ref())?;
        let execution = self
            .check_execution(sandbox_id, &req.execution_id, None, false)
            .await?;
        let slot = self.acquire_blocking_slot().await?;
        let usage = self.usage.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            usage.record_with_owner(sandbox_id, execution, fact, req.usage_owner_json)
        })
        .await
        .map_err(|error| Status::internal(format!("usage transition task failed: {error}")))?
        .map_err(|error| Status::aborted(error.to_string()))?;
        Ok(Response::new(RecordUsageTransitionResponse {}))
    }
}

fn parse_fact(req: &RecordUsageTransitionRequest) -> Result<Fact, Status> {
    Ok(Fact {
        transition: parse_transition(req)?,
        at: usage_report::instant_at(req.observed_monotonic_ns)
            .ok_or_else(|| Status::invalid_argument("observed_monotonic_ns is not a past time"))?,
        continuity: req
            .continuity_id
            .parse()
            .map_err(|_| Status::invalid_argument("continuity_id must be a UUID"))?,
    })
}

fn parse_transition(req: &RecordUsageTransitionRequest) -> Result<Transition, Status> {
    match req.transition() {
        UsageTransition::VerifiedRunning => Ok(Transition::VerifiedRunning {
            memory: req.guest_memory_mib.zip(req.cgroup_memory_mib).map(
                |(guest_mib, cgroup_mib)| MemoryAllocation {
                    guest_mib,
                    cgroup_mib,
                },
            ),
        }),
        UsageTransition::HaltRequested => Ok(Transition::HaltRequested),
        UsageTransition::Paused => Ok(Transition::Paused),
        UsageTransition::PauseFailed => Ok(Transition::PauseFailed),
        UsageTransition::Unspecified => {
            Err(Status::invalid_argument("usage transition is required"))
        }
    }
}
