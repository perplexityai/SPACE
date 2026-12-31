//! A session reference is not a permit. Never retry the claim or the send.
use super::*;
use pplx_space_execution_common::proto::{
    ArmExecutionCutoffRequest, ExecutionCutoffTarget, ReportExecutionWithdrawalRequest,
};
use pplx_space_node_api_client::{
    cluster,
    proto::{
        ClaimProcessDispatchRequest, DispatchCursor, GetNodeSandboxDesiredStateRequest,
        ProcessDispatchStatus, ReportProcessDispatchRequest,
        process_dispatch_status::{Outcome, Runtime},
        report_process_dispatch_request::Evidence,
    },
};
use std::time::{Duration, SystemTime};

const ATTEMPT: Duration = Duration::from_secs(12);
const PAGE: usize = 32;
const CONCURRENCY: usize = 8;

fn after(row: &ProcessDispatchStatus) -> Result<DispatchCursor, Status> {
    Ok(DispatchCursor {
        after_revoked: row.revoked,
        after_recover_by: row.recover_by,
        after_operation_id: row
            .dispatch
            .as_ref()
            .ok_or_else(refused)?
            .operation_id
            .clone(),
    })
}

// Revocation moves a row behind an ordinary keyset cursor. Revisit the revoked
// prefix, rotating through it so receipts and repeated failures cannot pin it.
async fn recovery_page<F: Future<Output = Result<Vec<ProcessDispatchStatus>, Status>>>(
    [scan, priority]: &mut [DispatchCursor; 2],
    restoring: bool,
    mut fetch: impl FnMut(DispatchCursor) -> F,
) -> Result<Vec<ProcessDispatchStatus>, Status> {
    let rows = fetch(scan.clone()).await?;
    let mut batch = Vec::with_capacity(PAGE);
    if !restoring && !scan.after_operation_id.is_empty() && scan != priority {
        match fetch(priority.clone()).await {
            Ok(revoked) => {
                *priority = match revoked.last() {
                    Some(last) if last.revoked && revoked.len() == PAGE => after(last)?,
                    _ => DispatchCursor::default(),
                };
                for row in revoked.into_iter().filter(|r| r.revoked && !r.settled) {
                    if batch.len() == CONCURRENCY {
                        *priority = after(batch.last().ok_or_else(refused)?)?;
                        break;
                    }
                    batch.push(row);
                }
            }
            Err(error) => tracing::warn!(code = ?error.code(), "dispatch priority scan deferred"),
        }
    } else if !restoring && scan == priority {
        *priority = DispatchCursor::default();
    }
    // Advance only through the consumed prefix. Prefer the newer observation
    // when the same operation appears in both reads.
    let mut next = match rows.last() {
        Some(last) if rows.len() == PAGE => after(last)?,
        _ => DispatchCursor::default(),
    };
    let mut rows = rows;
    rows.retain(|row| {
        !batch.iter().any(|r| {
            r.dispatch
                .as_ref()
                .zip(row.dispatch.as_ref())
                .is_some_and(|(a, b)| a.operation_id == b.operation_id)
        })
    });
    let room = PAGE - batch.len();
    if rows.len() > room {
        rows.truncate(room);
        next = after(rows.last().ok_or_else(refused)?)?;
    }
    *scan = next;
    batch.extend(rows);
    batch.sort_by_key(|row| !row.revoked || row.settled);
    Ok(batch)
}

#[tokio::test]
async fn revocation_rotates_past_receipts_without_skipping_ordinary_work() {
    // Order by (!revoked, recover_by, operation_id) with equal recovery times.
    let row = |id: u8, revoked, settled| {
        let mut r = ProcessDispatchStatus {
            revoked,
            settled,
            ..Default::default()
        };
        r.dispatch.get_or_insert_default().operation_id = vec![id];
        r
    };
    let id = |r: &ProcessDispatchStatus| r.dispatch.as_ref().unwrap().operation_id[0];
    let mut cursors = [DispatchCursor::default(), DispatchCursor::default()];
    let mut work: Vec<_> = (1..=97).map(|i| row(i, false, false)).collect();
    let mut seen = std::collections::BTreeSet::new();
    for tick in 0..8 {
        if tick == 1 {
            work[32].revoked = true;
        }
        if tick == 2 {
            work.extend((98..=129).map(|i| row(i, true, true)));
            work.extend((130..=146).map(|i| row(i, true, false)));
        }
        work.sort_by_key(|r| (!r.revoked, id(r)));
        let mut reads = 0;
        let head = cursors[0].after_operation_id.is_empty();
        let batch = recovery_page(&mut cursors, false, |c| {
            reads += 1;
            std::future::ready(Ok(work
                .iter()
                .filter(|r| {
                    c.after_operation_id.is_empty()
                        || (!r.revoked, id(r)) > (!c.after_revoked, c.after_operation_id[0])
                })
                .take(PAGE)
                .cloned()
                .collect()))
        })
        .await
        .unwrap();
        assert!(reads <= if head { 1 } else { 2 });
        assert!(batch.len() <= PAGE);
        let ids: std::collections::BTreeSet<_> = batch.iter().map(id).collect();
        assert_eq!(ids.len(), batch.len());
        if tick == 1 {
            assert_eq!(id(&batch[0]), 33);
        }
        if tick == 3 {
            assert_eq!(
                id(&batch[0]),
                130,
                "skip a full prefix of receipts and failed work"
            );
        }
        // Leave every attempt pending, including the first revoked row.
        seen.extend(ids);
    }
    assert_eq!(seen, (1..=146).collect());
    // Even a short ordinary page can overflow the shared budget.
    cursors = [
        after(&row(70, false, false)).unwrap(),
        DispatchCursor::default(),
    ];
    let batch = recovery_page(&mut cursors, false, |c| {
        std::future::ready(Ok(if c.after_operation_id.is_empty() {
            (1..=8).map(|i| row(i, true, false)).collect()
        } else {
            (71..=97).map(|i| row(i, false, false)).collect()
        }))
    })
    .await
    .unwrap();
    assert_eq!(batch.len(), PAGE);
    assert_eq!(cursors[0].after_operation_id, [94]);
}

fn refused() -> Status {
    Status::failed_precondition("no qualified dispatch for this execution")
}

pub(super) fn observed_outcome(
    record: Option<&spaced_ops::ProcessInfo>,
    prior: Outcome,
    now: SystemTime,
    recover_by: SystemTime,
) -> Option<Evidence> {
    match record {
        Some(record) if record.exit.is_some() => Some(Evidence::Exited),
        Some(_) if prior == Outcome::Unspecified => Some(Evidence::Started),
        None if prior == Outcome::Unspecified && now >= recover_by => Some(Evidence::Unknown),
        _ => None,
    }
}

fn target(status: &ProcessDispatchStatus) -> Result<ExecutionCutoffTarget, Status> {
    let binding = status.dispatch.as_ref().ok_or_else(refused)?;
    let id = |bytes: &[u8]| {
        uuid::Uuid::from_slice(bytes)
            .map(|v| v.to_string())
            .map_err(|_| refused())
    };
    Ok(ExecutionCutoffTarget {
        sandbox_id: status.sandbox_id.clone(),
        execution_id: id(&status.node_execution_id)?,
        operation_id: id(&binding.operation_id)?,
        dispatch_id: id(&binding.dispatch_id)?,
        launch_digest: binding.launch_digest.clone(),
        daemon_id: binding.daemon_id.clone(),
    })
}

#[cfg(test)]
#[test]
fn cutoff_requires_the_claimed_vm_not_the_route_activation() {
    let mut status = ProcessDispatchStatus::default();
    let binding = status.dispatch.get_or_insert_default();
    binding.activation_id = uuid::Uuid::now_v7().as_bytes().to_vec();
    binding.operation_id = uuid::Uuid::now_v7().as_bytes().to_vec();
    binding.dispatch_id = uuid::Uuid::now_v7().as_bytes().to_vec();
    assert_eq!(
        target(&status).unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let execution = uuid::Uuid::now_v7();
    status.node_execution_id = execution.as_bytes().to_vec();
    assert_eq!(target(&status).unwrap().execution_id, execution.to_string());
}

async fn report(
    authority: &mut cluster::AuthenticatedClusterApiClient,
    status: &ProcessDispatchStatus,
    evidence: Evidence,
) -> Result<(), Status> {
    let binding = status.dispatch.as_ref().ok_or_else(refused)?;
    authority
        .report_process_dispatch(ReportProcessDispatchRequest {
            operation_id: binding.operation_id.clone(),
            dispatch_id: binding.dispatch_id.clone(),
            evidence: evidence as i32,
        })
        .await?;
    Ok(())
}

impl SandboxManagerService {
    pub(super) async fn dispatch_once(
        &self,
        sandbox: crate::db::SandboxRow,
        send: &spaced_ops::DispatchStart,
    ) -> Result<Response<BoxedStatusStream<SpacedProcessEvent>>, Status> {
        if self.node_managed_by.is_none()
            || std::env::var("SPACE_POLICY_DISPATCH").as_deref() != Ok("1")
        {
            return Err(refused());
        }
        let id = &sandbox.id;
        let identity = &sandbox.space_api_route_identity;
        let activation = identity.activation_attempt_id.ok_or_else(refused)?;
        let execution = sandbox.node_execution_id.ok_or_else(refused)?;
        let fence = self.route_stream_identity_token(&sandbox)?;
        let mut authority = cluster::connect_from_env().await.map_err(|_| refused())?;
        use spaced_ops::dispatch_start::Target;
        let Some(Target::Reference(reference)) = &send.target else {
            return Err(refused());
        };
        if send.start_by.is_some() {
            return Err(refused());
        }
        let config_guard = crate::guest_config::lock_sandbox_guest_config(id).await;
        let current = self.confined_execution(id, Some(execution))?;
        let state = crate::db::guest_config::get_guest_config(&*self.db_conn()?, id)
            .map_err(|_| refused())?
            .ok_or_else(refused)?;
        if state.applied_generation != state.generation {
            return Err(refused());
        }
        let config: pplx_space_guest_config::GuestConfigV1 =
            serde_json::from_str(state.config_json.as_deref().ok_or_else(refused)?)
                .map_err(|_| refused())?;
        if config.maximum_confinement.is_none() {
            return Err(refused());
        }
        let client = self.connect_spaced_host(&current).await?;
        let ack =
            crate::guest_config::configure_profiles(&client, &config, state.generation).await?;
        drop(config_guard);
        if ack.qualified_launches.is_empty()
            || ack.qualified_launches.len() > 16
            || ack
                .qualified_launches
                .iter()
                .any(|(path, digest)| digest.len() != 32 || !config.eligible_launch(path))
            || fence.token.is_cancelled()
            || ack.level() != spaced_ops::ConfinementLevel::Landlock
        {
            return Err(refused());
        }
        let permit = authority
            .claim_process_dispatch(ClaimProcessDispatchRequest {
                reference: Some(reference.clone()),
                guest: Some(ack.clone()),
                activation_id: activation.as_uuid().as_bytes().to_vec(),
                execution_generation: identity.execution_generation.ok_or_else(refused)?.get(),
                sandbox_id: id.clone(),
                node_execution_id: execution.as_uuid().as_bytes().to_vec(),
            })
            .await?
            .into_inner();
        let status = permit.status.ok_or_else(refused)?;
        let binding = status.dispatch.as_ref().ok_or_else(refused)?;
        if status.runtime() != Runtime::Open
            || status.settled
            || status.revoked
            || status.sandbox_id != *id
            || binding.operation_id != reference.operation_id
            || binding.dispatch_id != reference.dispatch_id
            || binding.process_id != reference.process_id
            || !ack
                .qualified_launches
                .values()
                .any(|digest| *digest == binding.launch_digest)
            || binding.daemon_id != ack.service_generation
            || binding.activation_id != activation.as_uuid().as_bytes()
            || status.node_execution_id != execution.as_uuid().as_bytes()
            || binding.execution_generation
                != identity.execution_generation.ok_or_else(refused)?.get()
            || i64::try_from(ack.generation).ok() != Some(binding.policy_revision)
        {
            return Err(refused());
        }
        let cutoff = ArmExecutionCutoffRequest {
            target: Some(target(&status)?),
            stop_by: permit.stop_by,
            withdraw_at: permit.withdraw_at,
            allow_vm_fence: true,
        };
        // A lost arm response or a dropped stream must not strand a live
        // execution behind an arbitrary number of recovery pages.
        let withdrawal = SystemTime::try_from(binding.withdraw_by.ok_or_else(refused)?)
            .map_err(|_| refused())?;
        let delay = withdrawal
            .duration_since(SystemTime::now())
            .map_err(|_| refused())?;
        if delay > Duration::from_secs(300) {
            return Err(refused());
        }
        let settled = self.shutdown_token.child_token();
        self.schedule_withdrawal(
            authority.clone(),
            status.clone(),
            tokio::time::Instant::now() + delay,
            settled.clone(),
        );
        let armed = self
            .node_manager
            .lazy()
            .arm_execution_cutoff(cutoff.clone())
            .await?
            .into_inner();
        let by =
            SystemTime::try_from(permit.start_by.ok_or_else(refused)?).map_err(|_| refused())?;
        if !armed.armed
            || armed.stopped_at.is_some()
            || armed.withdrawn_at.is_some()
            || armed.target != cutoff.target
            || armed.stop_by != cutoff.stop_by
            || armed.withdraw_at != cutoff.withdraw_at
            || fence.token.is_cancelled()
            || SystemTime::now() >= by
        {
            return Err(refused());
        }
        self.confined_execution(id, Some(execution))?;
        // A timed-out send remains spent. Only reconciliation may observe it.
        let remaining = by
            .duration_since(SystemTime::now())
            .map_err(|_| refused())?;
        let handoff = tokio::time::timeout(
            remaining,
            client.start_dispatch(spaced_ops::StartRequest {
                confinement: Some(spaced_ops::LaunchConfinement {
                    expected: Some(ack),
                    limits: None,
                    dispatch: Some(spaced_ops::DispatchStart {
                        target: Some(Target::Binding(binding.clone())),
                        start_by: permit.start_by,
                    }),
                }),
                ..Default::default()
            }),
        );
        let stream = tokio::select! {
            biased;
            _ = fence.token.cancelled() => return Err(refused()),
            result = handoff => result.map_err(|_| Status::deadline_exceeded("dispatch start timed out"))??,
        };
        let owner = self.clone();
        let stream = stream.then(move |item| {
            use spaced_ops::process_event::Event;
            let observed = match item.as_ref().ok().and_then(|e| e.event.as_ref()) {
                Some(Event::Started(_)) => Some(Evidence::Started),
                Some(Event::Exit(_)) => Some(Evidence::Exited),
                _ => None,
            };
            let settled = settled.clone();
            let observation =
                observed.map(|fact| (authority.clone(), status.clone(), owner.clone(), fact));
            async move {
                if let Some((mut client, mut status, owner, fact)) = observation {
                    // Commit the observation first. A disconnected waiter or
                    // stalled enforcer leaves replayable work in desired state.
                    let observe = async {
                        report(&mut client, &status, fact).await?;
                        if fact == Evidence::Exited {
                            status.outcome = Outcome::Exited as i32;
                            owner
                                .reconcile_dispatch(&mut client, &status, false)
                                .await?;
                            settled.cancel();
                        }
                        Ok::<_, Status>(())
                    };
                    if !matches!(
                        tokio::time::timeout(Duration::from_secs(4), observe).await,
                        Ok(Ok(()))
                    ) {
                        tracing::warn!("dispatch observation pending reconciliation");
                    }
                }
                item
            }
        });
        let presence =
            StreamPresence::resolve(self.clone(), sandbox.id, GuestActivityKind::Command);
        Ok(Response::new(fence_status_stream(
            forward_host_stream_with_presence(
                Box::pin(stream),
                process_event_to_spaced,
                None,
                Some(presence),
            ),
            fence,
        )))
    }

    fn schedule_withdrawal(
        &self,
        mut authority: cluster::AuthenticatedClusterApiClient,
        status: ProcessDispatchStatus,
        at: tokio::time::Instant,
        settled: tokio_util::sync::CancellationToken,
    ) {
        let owner = self.clone();
        self.task_tracker.spawn(async move {
            let settle = async {
                tokio::time::sleep_until(at).await;
                // Reserve the rest of the margin for the supervisor. The
                // normal pager owns retries after this bounded fast path.
                for _ in 0..3 {
                    if matches!(
                        tokio::time::timeout(
                            Duration::from_secs(4),
                            owner.reconcile_dispatch(&mut authority, &status, true)
                        )
                        .await,
                        Ok(Ok(()))
                    ) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                tracing::warn!("dispatch deadline settlement pending");
            };
            tokio::select! {
                _ = settled.cancelled() => {}
                _ = settle => {}
            }
        });
    }

    pub(in crate::service) async fn reconcile_dispatches(
        &self,
        cursors: &mut [DispatchCursor; 2],
        restoring: &mut bool,
    ) -> Result<(), Status> {
        let authority = cluster::connect_from_env().await.map_err(|_| refused())?;
        let rows = loop {
            let rows = recovery_page(cursors, *restoring, |cursor| {
                let mut authority = authority.clone();
                async move {
                    Ok(authority
                        .get_node_sandbox_desired_state(GetNodeSandboxDesiredStateRequest {
                            dispatch_cursor: Some(cursor),
                            ..Default::default()
                        })
                        .await?
                        .into_inner()
                        .pending_dispatches)
                }
            })
            .await?;
            if !*restoring {
                break rows;
            }
            // Restore timers before awaiting any per-sandbox RPC. A slow first
            // page must not consume the deadlines on subsequent pages.
            for status in rows {
                if !status.settled
                    && let Some(binding) = status.dispatch.as_ref()
                    && !binding.dispatch_id.is_empty()
                    && let Some(at) = binding
                        .withdraw_by
                        .and_then(|v| SystemTime::try_from(v).ok())
                {
                    let delay = at
                        .duration_since(SystemTime::now())
                        .unwrap_or_default()
                        .min(Duration::from_secs(300));
                    self.schedule_withdrawal(
                        authority.clone(),
                        status,
                        tokio::time::Instant::now() + delay,
                        self.shutdown_token.child_token(),
                    );
                }
            }
            *restoring = !cursors[0].after_operation_id.is_empty();
            if self.shutdown_token.is_cancelled() {
                return Ok(());
            }
        };
        futures_util::stream::iter(rows)
            .for_each_concurrent(CONCURRENCY, |status| {
                let mut client = authority.clone();
                async move {
                    match tokio::time::timeout(
                        ATTEMPT,
                        self.reconcile_dispatch(&mut client, &status, false),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            tracing::warn!(code = ?error.code(), "dispatch settlement pending")
                        }
                        Err(_) => tracing::warn!("dispatch settlement timed out"),
                    }
                }
            })
            .await;
        Ok(())
    }

    async fn reconcile_dispatch(
        &self,
        authority: &mut cluster::AuthenticatedClusterApiClient,
        status: &ProcessDispatchStatus,
        deadline_elapsed: bool,
    ) -> Result<(), Status> {
        if status.runtime() == Runtime::Unspecified {
            return Err(refused());
        }
        let binding = status.dispatch.as_ref().ok_or_else(refused)?;
        if binding.dispatch_id.is_empty() {
            return report(authority, status, Evidence::Unused).await;
        }
        let due =
            SystemTime::try_from(status.recover_by.ok_or_else(refused)?).map_err(|_| refused())?;
        let withdraw = SystemTime::try_from(binding.withdraw_by.ok_or_else(refused)?)
            .map_err(|_| refused())?;
        let target = target(status)?;
        let execution = target.execution_id.parse().map_err(|_| refused())?;
        let journal = async |current: &crate::db::SandboxRow| {
            let client = self.connect_spaced_host(current).await?;
            let observed_at = SystemTime::now();
            let records = client
                .list_processes(spaced_ops::ListProcessesRequest {
                    process_id: Some(binding.process_id.clone()),
                    dispatch_id: Some(binding.dispatch_id.clone()),
                    include_exited: true,
                })
                .await?;
            let record = records.iter().find(|r| r.process_id == binding.process_id);
            Ok::<_, Status>(observed_outcome(record, status.outcome(), observed_at, due))
        };
        // Cgroup removal can precede journal publication. The store keeps
        // this observation pending without occupying the execution slot.
        if status.settled
            && status.runtime() == Runtime::Drained
            && status.outcome() != Outcome::Exited
            && let Ok(current) = self.confined_execution(&status.sandbox_id, Some(execution))
        {
            if journal(&current).await? == Some(Evidence::Exited) {
                report(authority, status, Evidence::Exited).await?;
            }
            return Ok(());
        }
        // Closing the bound gate must not wait for the launcher to return.
        if status.settled {
            let proof = self
                .node_manager
                .lazy()
                .report_execution_withdrawal(ReportExecutionWithdrawalRequest {
                    target: Some(target.clone()),
                    settlement_committed: true,
                    ..Default::default()
                })
                .await?
                .into_inner();
            if proof.target.as_ref() != Some(&target) || proof.armed || proof.stopped_at.is_none() {
                return Err(refused());
            }
            return report(authority, status, Evidence::ReceiptReclaimed).await;
        }
        let proof = match self
            .node_manager
            .lazy()
            .inspect_execution_cutoff(target.clone())
            .await
        {
            Ok(reply) => {
                let proof = reply.into_inner();
                if proof.target.as_ref() != Some(&target) {
                    return Err(refused());
                }
                if proof.stopped_at.is_some() {
                    Some(Evidence::RuntimeStopped)
                } else if proof.withdrawn_at.is_some() && !proof.armed {
                    Some(Evidence::TreeDrained)
                } else {
                    None
                }
            }
            Err(error) if error.code() == tonic::Code::NotFound => None,
            Err(error) => return Err(error),
        };
        // Only live work needs inspection before deciding whether to withdraw.
        let observe = !deadline_elapsed
            && status.runtime() == Runtime::Open
            && !status.revoked
            && matches!(status.outcome(), Outcome::Unspecified | Outcome::Started)
            && SystemTime::now() < withdraw;
        if observe && proof.is_none() {
            let current = self.confined_execution(&status.sandbox_id, Some(execution))?;
            let Some(fact) = journal(&current).await? else {
                return Ok(());
            };
            report(authority, status, fact).await?;
            if fact == Evidence::Started {
                return Ok(());
            }
        }
        let evidence = if let Some(proof) = proof {
            proof
        } else {
            let sandbox = self.confined_execution(&status.sandbox_id, Some(execution))?;
            let closed = self
                .connect_spaced_host(&sandbox)
                .await?
                .close_dispatch(binding.clone())
                .await?;
            if !closed.admission_closed {
                return Err(refused());
            }
            if !closed.tree_drained {
                report(authority, status, Evidence::AdmissionClosed).await?;
                return Err(Status::unavailable("dispatch drainage pending"));
            }
            // Also close a never-armed operation. NotFound is not a receipt.
            let receipt = self
                .node_manager
                .lazy()
                .report_execution_withdrawal(ReportExecutionWithdrawalRequest {
                    target: Some(target.clone()),
                    admission_closed: true,
                    tree_drained: true,
                    settlement_committed: false,
                })
                .await?
                .into_inner();
            if receipt.target.as_ref() != Some(&target)
                || receipt.armed
                || receipt.withdrawn_at.is_none()
            {
                return Err(refused());
            }
            Evidence::TreeDrained
        };
        if evidence == Evidence::TreeDrained {
            report(authority, status, Evidence::AdmissionClosed).await?;
        }
        report(authority, status, evidence).await?;
        // Release occupancy first. One bounded look can catch an exit before
        // a long scan outlives the journal; missing evidence stays pending.
        if evidence == Evidence::TreeDrained
            && !status.revoked
            && status.outcome() != Outcome::Exited
            && let Ok(current) = self.confined_execution(&status.sandbox_id, Some(execution))
            && let Ok(Ok(Some(Evidence::Exited))) =
                tokio::time::timeout(Duration::from_secs(1), journal(&current)).await
        {
            report(authority, status, Evidence::Exited).await?;
        }
        Ok(())
    }
}
