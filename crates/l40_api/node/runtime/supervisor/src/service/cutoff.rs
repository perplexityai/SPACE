//! One active whole-VM fallback per execution. Only verified withdrawal
//! before the deadline retires it. Guest exit and disconnect never do.
use super::*;
use crate::execution_store::Cutoff;
use pplx_space_node_runtime_core::proto::{
    ArmExecutionCutoffRequest, ExecutionCutoffStatus, ExecutionCutoffTarget,
    ReportExecutionWithdrawalRequest,
};
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use std::time::SystemTime;
use tokio::time::Instant;

pub(super) struct Guard {
    pub(super) cutoff: Cutoff,
    deadline: Instant,
    durable: bool,
}

fn target_ids(
    target: &ExecutionCutoffTarget,
) -> Result<(SandboxId, SandboxActivationAttemptId, [u8; 16]), Status> {
    Ok((
        parse_sandbox_id(&target.sandbox_id)?,
        execution::parse_execution(&target.execution_id)?,
        uuid_bytes(&target.operation_id)?,
    ))
}

fn uuid_bytes(value: &str) -> Result<[u8; 16], Status> {
    uuid::Uuid::parse_str(value)
        .ok()
        .filter(|id| !id.is_nil())
        .map(uuid::Uuid::into_bytes)
        .ok_or_else(|| Status::invalid_argument("invalid cutoff identity"))
}

impl Cutoff {
    fn binding(target: &ExecutionCutoffTarget) -> Result<Self, Status> {
        let (_, execution, operation) = target_ids(target)?;
        Ok(Self {
            execution,
            operation,
            launch_digest: target
                .launch_digest
                .as_slice()
                .try_into()
                .ok()
                .filter(|digest: &[u8; 32]| *digest != [0; 32])
                .ok_or_else(|| Status::invalid_argument("invalid launch digest"))?,
            daemon: uuid_bytes(&target.daemon_id)?,
            dispatch: uuid_bytes(&target.dispatch_id)?,
            withdrawn_at: None,
            stopped_at: None,
            deadlines: None,
        })
    }

    fn matches(
        self,
        execution: SandboxActivationAttemptId,
        operation: [u8; 16],
        target: &ExecutionCutoffTarget,
    ) -> bool {
        self.execution == execution
            && self.operation == operation
            && self.launch_digest.as_slice() == target.launch_digest
            && uuid_bytes(&target.daemon_id).ok() == Some(self.daemon)
            && uuid_bytes(&target.dispatch_id).ok() == Some(self.dispatch)
    }
}

impl Guard {
    fn status(
        &self,
        target: ExecutionCutoffTarget,
        shutdown: &CancellationToken,
    ) -> ExecutionCutoffStatus {
        ExecutionCutoffStatus {
            armed: self.durable
                && self.cutoff.withdrawn_at.is_none()
                && !shutdown.is_cancelled()
                && self.cutoff.stopped_at.is_none()
                && Instant::now() < self.deadline
                && self
                    .cutoff
                    .deadlines
                    .is_some_and(|(at, _)| SystemTime::now() < at),
            target: Some(target),
            stop_by: self.cutoff.deadlines.map(|(_, by)| by.into()),
            withdraw_at: self.cutoff.deadlines.map(|(at, _)| at.into()),
            stopped_at: self.cutoff.stopped_at.map(Into::into),
            withdrawn_at: self.cutoff.withdrawn_at.map(Into::into),
        }
    }
}

impl RuntimeSupervisorService {
    // The live map owns timers only. Lookup by operation survives slot reuse
    // and retirement; a historical receipt can never authorize another arm.
    async fn saved_cutoff(&self, target: &ExecutionCutoffTarget) -> Result<Option<Cutoff>, Status> {
        let (sandbox, execution, operation) = target_ids(target)?;
        let record = self
            .execution_io(move |store| {
                store
                    .cutoff(sandbox, execution, operation)
                    .map_err(|_| Status::unavailable("cannot read cutoff"))
            })
            .await?;
        if record.is_some_and(|record| !record.matches(execution, operation, target)) {
            return Err(Status::failed_precondition("cutoff binding changed"));
        }
        Ok(record)
    }

    pub(crate) fn recover_cutoffs(&self) -> std::io::Result<()> {
        // A restart destroys the monotonic anchor. Do not infer a new
        // remaining lifetime from a possibly regressed wall clock.
        for (sandbox, cutoff) in self.execution_store.cutoffs()? {
            if cutoff.stopped_at.is_some() {
                self.remember_cutoff(sandbox, cutoff, Instant::now(), true);
            } else {
                self.watch_cutoff(sandbox, cutoff, Instant::now(), true);
            }
        }
        Ok(())
    }

    pub(super) fn require_unfenced(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
    ) -> Result<(), Status> {
        if self
            .cutoffs
            .get(&sandbox)
            .is_some_and(|g| g.cutoff.execution == execution && g.cutoff.withdrawn_at.is_none())
        {
            return Err(Status::failed_precondition(
                "execution has an irreversible cutoff",
            ));
        }
        Ok(())
    }

    pub(super) async fn inspect_cutoff(
        &self,
        target: ExecutionCutoffTarget,
    ) -> Result<ExecutionCutoffStatus, Status> {
        // Capture admission asks only whether this execution is clear. It
        // cannot discover a dispatch identity or acknowledge withdrawal.
        if target.operation_id.is_empty()
            && target.dispatch_id.is_empty()
            && target.launch_digest.is_empty()
            && target.daemon_id.is_empty()
        {
            let sandbox = parse_sandbox_id(&target.sandbox_id)?;
            let execution = execution::parse_execution(&target.execution_id)?;
            let _guard = await_runtime_lock(self.runtime_lock(sandbox).read_owned()).await?;
            self.check_parsed_execution(sandbox, execution, None, false)
                .await?;
            self.require_unfenced(sandbox, execution)?;
            return Ok(ExecutionCutoffStatus {
                target: Some(target),
                ..Default::default()
            });
        }
        let (sandbox, execution, operation) = target_ids(&target)?;
        let _guard = await_runtime_lock(self.runtime_lock(sandbox).read_owned()).await?;
        if let Some(guard) = self.cutoffs.get(&sandbox)
            && guard.cutoff.matches(execution, operation, &target)
        {
            return Ok(guard.status(target, &self.shutdown));
        }
        let cutoff = match self.saved_cutoff(&target).await? {
            Some(c) if c.withdrawn_at.is_some() || c.stopped_at.is_some() => c,
            None if self
                .execution_io(move |store| {
                    store
                        .stopped(sandbox, execution)
                        .map_err(|_| Status::unavailable("cannot read retirement"))
                })
                .await? =>
            {
                let mut retired = Cutoff::binding(&target)?;
                retired.stopped_at = Some(SystemTime::now());
                retired
            }
            _ => return Err(Status::not_found("no matching cutoff")),
        };
        Ok(Guard {
            cutoff,
            deadline: Instant::now(),
            durable: true,
        }
        .status(target, &self.shutdown))
    }

    pub(super) async fn report_withdrawal(
        &self,
        req: ReportExecutionWithdrawalRequest,
        caller: launch::ProcessHandle,
    ) -> Result<ExecutionCutoffStatus, Status> {
        if req.settlement_committed == req.admission_closed
            || req.admission_closed != req.tree_drained
        {
            return Err(Status::failed_precondition(
                "unqualified withdrawal evidence",
            ));
        }
        let target = req
            .target
            .ok_or_else(|| Status::invalid_argument("missing cutoff target"))?;
        let (sandbox, execution, operation) = target_ids(&target)?;
        let _lock = await_runtime_lock(self.runtime_lock(sandbox).write_owned()).await?;
        execution::check_caller(Some(&caller))?;
        if req.settlement_committed {
            let binding = Cutoff::binding(&target)?;
            self.saved_cutoff(&target).await?;
            self.execution_io(move |store| {
                execution::check_caller(Some(&caller))?;
                store
                    .reclaim_cutoff(sandbox, binding)
                    .map_err(|_| Status::unavailable("receipt retirement pending"))
            })
            .await?;
            return Ok(ExecutionCutoffStatus {
                target: Some(target),
                stopped_at: Some(SystemTime::now().into()),
                ..Default::default()
            });
        }
        self.check_parsed_execution(sandbox, execution, None, false)
            .await?;
        let mut cutoff = if let Some(guard) = self.cutoffs.get(&sandbox)
            && guard.cutoff.matches(execution, operation, &target)
        {
            let status = guard.status(target.clone(), &self.shutdown);
            if status.withdrawn_at.is_some() || status.stopped_at.is_some() {
                return Ok(status);
            }
            if !status.armed {
                return Err(Status::failed_precondition("cutoff already withdrawing"));
            }
            guard.cutoff
        } else {
            // Serialize a never-armed close with a delayed arm. Do not replace
            // another operation's timer, even if this report is replayed.
            match self.saved_cutoff(&target).await? {
                Some(saved) if saved.withdrawn_at.is_some() || saved.stopped_at.is_some() => {
                    return Ok(Guard {
                        cutoff: saved,
                        deadline: Instant::now(),
                        durable: true,
                    }
                    .status(target, &self.shutdown));
                }
                Some(_) => return Err(Status::unavailable("cutoff recovery pending")),
                None => Cutoff::binding(&target)?,
            }
        };
        cutoff.withdrawn_at = Some(SystemTime::now());
        let durable = self
            .execution_io(move |store| {
                execution::check_caller(Some(&caller))?;
                store
                    .persist_cutoff(sandbox, cutoff)
                    .map_err(|_| Status::unavailable("cannot persist withdrawal"))
            })
            .await?;
        if !durable {
            return Err(Status::unavailable("withdrawal not synced"));
        }
        self.cutoffs.remove_if(&sandbox, |_, guard| {
            guard.cutoff.matches(execution, operation, &target)
        });
        Ok(Guard {
            cutoff,
            deadline: Instant::now(),
            durable: true,
        }
        .status(target, &self.shutdown))
    }

    pub(super) async fn arm_cutoff(
        &self,
        req: ArmExecutionCutoffRequest,
        caller: launch::ProcessHandle,
    ) -> Result<ExecutionCutoffStatus, Status> {
        if !req.allow_vm_fence {
            return Err(Status::failed_precondition(
                "whole-runtime stop not authorized",
            ));
        }
        let target = req
            .target
            .ok_or_else(|| Status::invalid_argument("missing cutoff target"))?;
        let (sandbox, execution, _) = target_ids(&target)?;
        let stop_by = req
            .stop_by
            .filter(|t| (0..1_000_000_000).contains(&t.nanos))
            .and_then(|t| SystemTime::try_from(t).ok())
            .ok_or_else(|| Status::invalid_argument("invalid cutoff deadline"))?;
        let withdraw_at = req
            .withdraw_at
            .filter(|t| (0..1_000_000_000).contains(&t.nanos))
            .and_then(|t| SystemTime::try_from(t).ok())
            .filter(|t| *t < stop_by)
            .ok_or_else(|| Status::invalid_argument("missing withdrawal margin"))?;
        let mut cutoff = Cutoff::binding(&target)?;
        cutoff.deadlines = Some((withdraw_at, stop_by));
        let anchor = Instant::now();
        let now = SystemTime::now();
        let remaining = withdraw_at.duration_since(now).unwrap_or_default();
        if stop_by.duration_since(withdraw_at).unwrap_or_default() < Duration::from_secs(1)
            || remaining.is_zero()
            || stop_by.duration_since(now).unwrap_or_default() > Duration::from_secs(300)
        {
            return Err(Status::failed_precondition(
                "cutoff outside admission window",
            ));
        }
        let deadline = anchor + remaining;
        let _guard = await_runtime_lock(self.runtime_lock(sandbox).write_owned()).await?;
        execution::check_caller(Some(&caller))?;
        self.check_parsed_execution(sandbox, execution, None, false)
            .await?;
        if deadline <= Instant::now() || withdraw_at <= SystemTime::now() {
            return Err(Status::deadline_exceeded("cutoff elapsed before arming"));
        }
        if let Some(prior) = self.cutoffs.get(&sandbox) {
            let status = prior.status(target, &self.shutdown);
            if !status.armed {
                return Err(Status::failed_precondition("cutoff already withdrawing"));
            }
            if prior.cutoff != cutoff {
                return Err(Status::already_exists(
                    "execution already has a different cutoff",
                ));
            }
            return Ok(status);
        }
        if self.saved_cutoff(&target).await?.is_some() {
            return Err(Status::failed_precondition(
                "operation already closed or recovering",
            ));
        }
        let durable = self
            .execution_io(move |store| {
                execution::check_caller(Some(&caller))?;
                store
                    .persist_cutoff(sandbox, cutoff)
                    .map_err(|_| Status::unavailable("cannot persist cutoff"))
            })
            .await?;
        self.watch_cutoff(sandbox, cutoff, deadline, durable);
        if !durable {
            return Err(Status::unavailable("cutoff published but not synced"));
        }
        let status = self
            .cutoffs
            .get(&sandbox)
            .expect("runtime write lock holds cutoff")
            .status(target, &self.shutdown);
        if !status.armed {
            return Err(Status::deadline_exceeded("cutoff elapsed while arming"));
        }
        Ok(status)
    }

    pub(super) fn remember_cutoff(
        &self,
        sandbox: SandboxId,
        cutoff: Cutoff,
        deadline: Instant,
        durable: bool,
    ) {
        self.cutoffs.insert(
            sandbox,
            Guard {
                cutoff,
                deadline,
                durable,
            },
        );
    }

    fn watch_cutoff(&self, sandbox: SandboxId, cutoff: Cutoff, deadline: Instant, durable: bool) {
        let (withdraw_at, stop_by) = cutoff.deadlines.expect("armed cutoff has deadlines");
        self.remember_cutoff(sandbox, cutoff, deadline, durable);
        let service = self.clone();
        self.operations.spawn(async move {
            // Shutdown withdraws early. The next supervisor also fences
            // recovered records before allowing another launch.
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now()).min(
                    withdraw_at
                        .duration_since(SystemTime::now())
                        .unwrap_or_default(),
                );
                if remaining.is_zero() {
                    break;
                }
                tokio::select! {
                    () = service.shutdown.cancelled() => break,
                    () = tokio::time::sleep(remaining.min(Duration::from_millis(250))) => {}
                }
                if !service
                    .cutoffs
                    .get(&sandbox)
                    .is_some_and(|g| g.cutoff == cutoff)
                {
                    return;
                }
            }
            // Serialize with acceptance of a report. Once withdrawal wins,
            // even a backwards wall-clock step cannot reopen the guard.
            {
                let _lock = service.runtime_lock(sandbox).write_owned().await;
                let Some(mut guard) = service.cutoffs.get_mut(&sandbox) else {
                    return;
                };
                if guard.cutoff != cutoff {
                    return;
                }
                guard.deadline = Instant::now();
            }
            let mut retry = Duration::from_millis(100);
            loop {
                if !service
                    .cutoffs
                    .get(&sandbox)
                    .is_some_and(|g| g.cutoff == cutoff)
                {
                    return;
                }
                let request = StopSandboxRuntimeRequest {
                    sandbox_id: sandbox.to_string(),
                    execution_id: cutoff.execution.to_string(),
                    immediate_kill: true,
                    previous_execution_id: None,
                };
                if service
                    .stop_sandbox_runtime_owned(request, None)
                    .await
                    .is_ok()
                    && cgroup::sandbox_is_quiescent(&sandbox.to_string()).unwrap_or(false)
                {
                    let _lock = service.runtime_lock(sandbox).write_owned().await;
                    if !service
                        .cutoffs
                        .get(&sandbox)
                        .is_some_and(|g| g.cutoff == cutoff)
                    {
                        return;
                    }
                    let stopped = SystemTime::now();
                    if stopped > stop_by {
                        tracing::error!(%sandbox, "runtime cutoff deadline missed");
                    }
                    let mut receipt = cutoff;
                    receipt.stopped_at = Some(stopped);
                    if matches!(
                        service
                            .execution_io(move |store| store
                                .persist_cutoff(sandbox, receipt)
                                .map_err(|_| Status::unavailable("cannot persist stop receipt")))
                            .await,
                        Ok(true)
                    ) {
                        if let Some(mut g) = service.cutoffs.get_mut(&sandbox) {
                            g.cutoff = receipt;
                        }
                        return;
                    }
                }
                tracing::error!(%sandbox, "runtime cutoff not confirmed");
                tokio::select! {
                    () = service.shutdown.cancelled() => return,
                    () = tokio::time::sleep(retry) => {}
                }
                retry = (retry * 2).min(Duration::from_secs(2));
            }
        });
    }
}
