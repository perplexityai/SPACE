//! One pinned metadata subscription per resident execution. Neither discovery
//! nor reconnect touches activity, readiness or wake APIs. Ordinary guests that
//! predate this contract retain their existing startup behavior.
use super::{RPC_BUDGET, internal, phase, request, uuid};
use crate::service::SandboxManagerService;
use crate::service::activation_support::notify_resume_clock_sync_best_effort;
use crate::service::cleanup_support::CleanupLockTryResult;
use crate::service::write_gate::DrainCompatible;
use crate::state::SandboxState;
use pplx_space_accounts::SandboxOwnerKind;
use pplx_space_spaced_guest_protocol::proto::update as wire;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tonic::Status;

impl SandboxManagerService {
    pub fn start_guest_configuration_observation(
        &self,
        shutdown: CancellationToken,
        tracker: &TaskTracker,
    ) {
        let service = self.clone();
        tracker.spawn(async move {
            let mut observers = std::collections::HashMap::<String, (String, CancellationToken)>::new();
            let tasks = TaskTracker::new();
            loop {
                let rows = service.db_conn().and_then(|db| crate::db::scan::all_sandboxes(&db, crate::db::scan::GuestHealthRows).map_err(internal));
                if let Ok(rows) = rows {
                    let running: std::collections::HashSet<_> = rows.into_iter().filter(|r| r.state.is_unowned(SandboxState::Started)).map(|r| r.id).collect();
                    observers.retain(|id, (_, token)| { if running.contains(id) && !token.is_cancelled() { true } else { token.cancel(); false } });
                    for id in running {
                        let Ok(row) = service.lookup_sandbox(&id) else { continue; };
                        let Some(execution) = row.node_execution_id else { continue; };
                        if row.pool_template.is_some() || matches!(row.user.kind(), SandboxOwnerKind::Builder | SandboxOwnerKind::TemplateManager) { continue; }
                        if observers.get(&id).is_some_and(|(old, _)| old == &execution.to_string()) { continue; }
                        if let Some((_, old)) = observers.remove(&id) { old.cancel(); }
                        let cancel = shutdown.child_token();
                        observers.insert(id.clone(), (execution.to_string(), cancel.clone()));
                        let service = service.clone();
                        tasks.spawn(async move {
                            tokio::select! {
                                _ = cancel.cancelled() => {},
                                _ = service.observe_guest_configuration(&id, execution) => {},
                            }
                            cancel.cancel();
                        });
                    }
                }
                tokio::select! { _ = shutdown.cancelled() => break, _ = tokio::time::sleep(Duration::from_secs(5)) => {} }
            }
            for (_, (_, token)) in observers { token.cancel(); }
            tasks.close(); tasks.wait().await;
        });
    }

    pub(super) async fn observe_guest_configuration(
        &self,
        id: &str,
        execution: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) {
        let mut delay = Duration::from_millis(100);
        loop {
            let row = match self.lookup_sandbox(id) {
                Ok(row) if row.node_execution_id == Some(execution) => row,
                _ => return,
            };
            if !row.state.is_unowned(SandboxState::Started) {
                return;
            }
            let client = match self.connect_spaced_host(&row).await {
                Err(error) if error.code() == tonic::Code::PermissionDenied => {
                    // Every PermissionDenied from connect_spaced_host (node-manager's
                    // refusal, a stored-proof, UDS-peer or socket-owner mismatch) is
                    // bound to this spaced-host launch, so it stands until a relaunch
                    // records a new pid.
                    tracing::info!(sandbox_id = id, %error, "guest configuration observation awaits a spaced-host relaunch");
                    if !self
                        .await_spaced_host_relaunch(id, execution, row.spaced_host_pid)
                        .await
                    {
                        return;
                    }
                    delay = Duration::from_millis(100);
                    continue;
                }
                client => client,
            };
            let result = async {
                let mut client = client?.guest_update();
                let subscription = tokio::time::timeout(RPC_BUDGET, client.subscribe(wire::StatusRequest {})).await
                    .map_err(|_| Status::deadline_exceeded("metadata subscription connect deadline"))?;
                let mut stream = match subscription {
                    Ok(stream) => stream.into_inner(),
                    Err(error) if error.code() == tonic::Code::FailedPrecondition => {
                        // PrepareSuspend may have succeeded just before the
                        // manager crashed or lost its reply. Only a resident,
                        // running execution outside a capture may reopen it.
                        let Some(_artifact) = self.write_gate.try_lock(id, DrainCompatible::GuestMaintenance) else { return Err(error); };
                        let current = self.lookup_sandbox(id)?;
                        if current.state.is_unowned(SandboxState::Started) && current.node_execution_id == Some(execution)
                            && let Err(error) = notify_resume_clock_sync_best_effort(id, pplx_space_spaced_host_client::proto::ResumeReason::SuspendResume).await {
                            tracing::warn!(sandbox_id = id, %error, "guest resume notification awaits observation retry");
                        }
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                };
                let mut resync = tokio::time::interval(Duration::from_secs(5));
                let mut replayed = None;
                loop {
                    let seen = tokio::select! {
                        value = stream.message() => value?.ok_or_else(|| Status::unavailable("metadata stream closed"))?,
                        _ = resync.tick() => client.get_status(request(wire::StatusRequest {})).await?.into_inner(),
                    };
                    let current = self.lookup_sandbox(id)?;
                    if !current.state.is_unowned(SandboxState::Started) || current.node_execution_id != Some(execution) { return Ok::<_, Status>(()); }
                    if !seen.customer_admission_held {
                        if replayed.as_ref() != Some(&seen.incarnation) {
                            self.replay_confinement(id, execution).await?;
                            replayed = Some(seen.incarnation);
                        }
                        continue;
                    }
                    if crate::db::read::active_guest_update(&*self.db_conn()?, id).map_err(internal)?.is_some() { continue; }
                    if !matches!(phase(&seen)?, wire::Phase::Stable | wire::Phase::Committed | wire::Phase::RolledBack | wire::Phase::Restarted | wire::Phase::Staged | wire::Phase::RecoveryRequired) { continue; }
                    let CleanupLockTryResult::Acquired(_cleanup) = self.try_cleanup_fence(id) else { continue; };
                    let Ok(_wake) = self.auto_lifecycle.wake_lock(id).try_lock_owned() else { continue; };
                    let Some(_artifact) = self.write_gate.try_lock(id, DrainCompatible::GuestMaintenance) else { continue; };
                    let current = self.lookup_sandbox(id)?;
                    if !current.state.is_unowned(SandboxState::Started) || current.node_execution_id != Some(execution) { return Ok(()); }
                    if crate::db::read::active_guest_update(&*self.db_conn()?, id).map_err(internal)?.is_some() { continue; }
                    // Stable identity across manager restarts lets the next
                    // observer recover an acknowledgement interrupted by one.
                    let owner = pplx_space_spaced_guest_protocol::update::HoldOwner::configuration(uuid(&execution.to_string())?);
                    client.hold(request(owner.clone())).await?;
                    client.configure(request(wire::ConfigureRequest { attempt: None, owner: Some(owner.clone()),
                        environment: current.process_env.into_iter().collect(), forward_ports: seen.forward_ports,
                        expected_boot_id: seen.boot_id, expected_incarnation: seen.incarnation.clone(), configuration_revision: 1 })).await?;
                    let current = self.lookup_sandbox(id)?;
                    if !current.state.is_unowned(SandboxState::Started) || current.node_execution_id != Some(execution) { return Ok(()); }
                    self.replay_confinement(id, execution).await?;
                    replayed = Some(seen.incarnation.clone());
                    client.release(request(wire::ReleaseRequest { owner: Some(owner), expected_incarnation: seen.incarnation, configuration_revision: 1 })).await?;
                }
            }.await;
            match result {
                Ok(()) => return,
                Err(error) if error.code() == tonic::Code::Unimplemented => {
                    // Capability cannot appear in a legacy execution without
                    // a template refresh. The outer owner cancels on lifecycle
                    // or execution changes; avoid polling unsupported guests.
                    self.shutdown_token.cancelled().await;
                    return;
                }
                Err(error) => {
                    tracing::debug!(sandbox_id = id, %error, "guest configuration observation reconnecting")
                }
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }

    /// Whether the execution is still resident and running once its
    /// spaced-host pid differs from `refused`.
    async fn await_spaced_host_relaunch(
        &self,
        id: &str,
        execution: pplx_space_sandbox_model::SandboxActivationAttemptId,
        refused: Option<u32>,
    ) -> bool {
        loop {
            tokio::select! {
                _ = self.shutdown_token.cancelled() => return false,
                _ = tokio::time::sleep(SPACED_HOST_RELAUNCH_POLL) => {}
            }
            match self.lookup_sandbox(id) {
                Ok(row)
                    if row.node_execution_id == Some(execution)
                        && row.state.is_unowned(SandboxState::Started) =>
                {
                    if row.spaced_host_pid != refused {
                        return true;
                    }
                }
                _ => return false,
            }
        }
    }
}

pub(super) const SPACED_HOST_RELAUNCH_POLL: Duration = Duration::from_secs(5);
