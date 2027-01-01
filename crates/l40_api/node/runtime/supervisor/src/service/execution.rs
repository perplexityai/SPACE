use super::*;
use pplx_space_node_runtime_core::proto::{BindExecutionRequest, RetireExecutionRequest};
use pplx_space_sandbox_model::SandboxActivationAttemptId;

pub(super) fn pin_caller<T>(request: &Request<T>) -> Result<launch::ProcessHandle, Status> {
    let pid = pplx_space_uds_peer_auth::peer_identity_from_tonic_request(request)
        .and_then(|peer| peer.pid())
        .and_then(|pid| u32::try_from(pid).ok())
        .ok_or_else(|| {
            Status::permission_denied("execution mutations require a kernel peer process identity")
        })?;
    launch::ProcessHandle::open(pid)
        .map_err(|error| Status::unavailable(format!("pin lifecycle caller: {error}")))
}

pub(super) fn check_caller(caller: Option<&launch::ProcessHandle>) -> Result<(), Status> {
    if let Some(caller) = caller
        && caller
            .has_exited()
            .map_err(|error| Status::unavailable(format!("observe lifecycle caller: {error}")))?
    {
        return Err(Status::aborted(
            "lifecycle caller exited before runtime mutation",
        ));
    }
    Ok(())
}

pub(super) fn parse_execution(raw: &str) -> Result<SandboxActivationAttemptId, Status> {
    raw.parse()
        .map_err(|error| Status::invalid_argument(format!("invalid execution identity: {error}")))
}

fn require_quiescence(sandbox_id: SandboxId) -> Result<(), Status> {
    if !cgroup::sandbox_is_quiescent(&sandbox_id.to_string())
        .map_err(|error| Status::unavailable(format!("runtime occupancy unavailable: {error}")))?
    {
        return Err(Status::failed_precondition(
            "stop the current runtime before changing execution identity",
        ));
    }
    Ok(())
}

// Called under the runtime write lock after quiescence, before retiring
// the only live timer. A failed sync must leave the execution retryable.
fn retain_stop(
    store: &crate::execution_store::ExecutionStore,
    cutoffs: &DashMap<SandboxId, cutoff::Guard>,
    sandbox: SandboxId,
    execution: SandboxActivationAttemptId,
) -> Result<(), Status> {
    if let Some(mut guard) = cutoffs.get_mut(&sandbox)
        && guard.cutoff.execution == execution
    {
        let mut receipt = guard.cutoff;
        receipt
            .stopped_at
            .get_or_insert_with(std::time::SystemTime::now);
        if !store
            .persist_cutoff(sandbox, receipt)
            .map_err(store_status)?
        {
            return Err(Status::unavailable("stop receipt not synced"));
        }
        guard.cutoff = receipt;
    } else if store.dispatch {
        store
            .mark_stopped(sandbox, execution)
            .map_err(store_status)?;
    }
    Ok(())
}

impl RuntimeSupervisorService {
    pub(super) async fn execution_io<T: Send + 'static>(
        &self,
        work: impl FnOnce(crate::execution_store::ExecutionStore) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let slot = self.acquire_blocking_slot().await?;
        let store = self.execution_store.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            work(store)
        })
        .await
        .map_err(|error| Status::unavailable(format!("execution store task failed: {error}")))?
    }

    pub(super) async fn check_execution(
        &self,
        sandbox: SandboxId,
        requested: &str,
        previous: Option<&str>,
        cleanup: bool,
    ) -> Result<SandboxActivationAttemptId, Status> {
        if requested.is_empty() {
            return Err(Status::failed_precondition(
                "runtime execution identity is missing",
            ));
        }
        let requested = parse_execution(requested)?;
        let previous = previous.map(parse_execution).transpose()?;
        self.check_parsed_execution(sandbox, requested, previous, cleanup)
            .await
    }

    pub(super) async fn check_parsed_execution(
        &self,
        sandbox: SandboxId,
        requested: SandboxActivationAttemptId,
        previous: Option<SandboxActivationAttemptId>,
        cleanup: bool,
    ) -> Result<SandboxActivationAttemptId, Status> {
        self.execution_io(move |store| {
            let current = store.read(sandbox).map_err(store_status)?;
            if !cleanup && store.stopped(sandbox, requested).map_err(store_status)? {
                return Err(Status::failed_precondition("execution retired"));
            }
            match current {
                Some(current) if requested == current || previous == Some(current) => Ok(requested),
                None if cleanup => {
                    require_quiescence(sandbox)?;
                    Ok(requested)
                }
                _ => Err(Status::failed_precondition(
                    "runtime execution identity is missing or superseded",
                )),
            }
        })
        .await
    }

    pub(super) async fn bind_execution_owned(
        &self,
        request: BindExecutionRequest,
        caller: launch::ProcessHandle,
        _guard: tokio::sync::OwnedRwLockWriteGuard<()>,
    ) -> Result<(), Status> {
        let sandbox = parse_sandbox_id(&request.sandbox_id)?;
        let execution = parse_execution(&request.execution_id)?;
        let previous = request
            .previous_id
            .as_deref()
            .map(parse_execution)
            .transpose()?;
        check_caller(Some(&caller))?;
        let usage = self.usage.clone();
        let cutoffs = self.cutoffs.clone();
        self.execution_io(move |store| {
            check_caller(Some(&caller))?;
            let current = store.read(sandbox).map_err(store_status)?;
            if store.stopped(sandbox, execution).map_err(store_status)? {
                return Err(Status::failed_precondition("execution was stopped"));
            }
            if current == Some(execution) {
                // A previous rename may have succeeded before its directory
                // sync failed. Never clear a fence for the current owner.
                cutoffs.remove_if(&sandbox, |_, g| g.cutoff.execution != execution);
                return Ok(());
            }
            if current.is_some() && current != previous {
                return Err(Status::failed_precondition(
                    "runtime execution binding was superseded",
                ));
            }
            if current.is_some_and(|id| execution <= id)
                && (store.dispatch || cutoffs.contains_key(&sandbox))
            {
                return Err(Status::failed_precondition("execution did not advance"));
            }
            require_quiescence(sandbox)?;
            if let Some(previous) = current {
                retain_stop(&store, &cutoffs, sandbox, previous)?;
            }
            usage.ended(sandbox);
            store.write(sandbox, execution).map_err(store_status)?;
            cutoffs.remove(&sandbox);
            Ok(())
        })
        .await
    }

    pub(super) async fn retire_execution_owned(
        &self,
        request: RetireExecutionRequest,
        caller: launch::ProcessHandle,
    ) -> Result<(), Status> {
        let sandbox = parse_sandbox_id(&request.sandbox_id)?;
        let execution = parse_execution(&request.execution_id)?;
        let lock = self.runtime_lock(sandbox);
        let _guard = await_runtime_lock(lock.write()).await?;
        check_caller(Some(&caller))?;
        let usage = self.usage.clone();
        let cutoffs = self.cutoffs.clone();
        self.execution_io(move |store| {
            check_caller(Some(&caller))?;
            let current = store.read(sandbox).map_err(store_status)?;
            if current.is_some_and(|id| id != execution) {
                return Err(Status::failed_precondition(
                    "runtime execution retirement was superseded",
                ));
            }
            require_quiescence(sandbox)?;
            if current.is_some() {
                retain_stop(&store, &cutoffs, sandbox, execution)?;
            }
            usage.ended(sandbox);
            store.remove(sandbox).map_err(store_status)?;
            cutoffs.remove(&sandbox);
            Ok(())
        })
        .await
    }
}

fn store_status(error: std::io::Error) -> Status {
    Status::unavailable(format!("runtime execution store unavailable: {error}"))
}
