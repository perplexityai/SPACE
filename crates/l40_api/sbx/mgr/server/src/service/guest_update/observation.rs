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
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tonic::Status;

const STATUS_RESYNC: Duration = Duration::from_secs(5);
const STATUS_RESYNC_CAP: Duration = Duration::from_secs(60);

/// Schedules the status reads that back up a subscription. The stream sends
/// the current status first, so the first read waits a full period. While
/// reads fail, nothing they could report is actionable, so they slow down
/// until the stream or a read shows the guest again. A skipped configuration
/// waits for the next read, so a streamed status also brings a distant read
/// back to one period away.
struct Resync {
    period: Duration,
    at: Instant,
}

impl Resync {
    fn new(now: Instant) -> Self {
        Self {
            period: STATUS_RESYNC,
            at: now + STATUS_RESYNC,
        }
    }

    fn streamed(&mut self, now: Instant) {
        self.period = STATUS_RESYNC;
        self.at = self.at.min(now + STATUS_RESYNC);
    }

    fn read(&mut self, succeeded: bool, now: Instant) {
        self.period = if succeeded {
            STATUS_RESYNC
        } else {
            (self.period * 2).min(STATUS_RESYNC_CAP)
        };
        self.at = now + self.period;
    }
}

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
                let mut resync = Resync::new(Instant::now());
                let mut replayed = None;
                loop {
                    let seen = tokio::select! {
                        value = stream.message() => {
                            resync.streamed(Instant::now());
                            value?.ok_or_else(|| Status::unavailable("metadata stream closed"))?
                        },
                        _ = tokio::time::sleep_until(resync.at) => {
                            let status = client.get_status(request(wire::StatusRequest {})).await;
                            resync.read(status.is_ok(), Instant::now());
                            match status {
                                Ok(status) => status.into_inner(),
                                // spaced-host keeps the stream open while it
                                // reconnects to an unreachable guest and relays
                                // its first status, so the stream, not this
                                // backstop, owns recovery.
                                Err(error) if matches!(error.code(), tonic::Code::Unavailable | tonic::Code::DeadlineExceeded) => continue,
                                Err(error) => return Err(error),
                            }
                        },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_reads_slow_down_until_the_guest_shows_again() {
        let start = Instant::now();
        let mut resync = Resync::new(start);
        assert_eq!(
            resync.at,
            start + STATUS_RESYNC,
            "the stream's first status is fresh"
        );
        let s = Duration::from_secs;
        let mut deadlines = Vec::new();
        for (event, now) in [
            ("fail", 0),
            ("fail", 10),
            ("fail", 30),
            ("fail", 70),
            ("fail", 130),
            ("streamed", 136),
            ("fail", 141),
            ("streamed", 142),
            ("ok", 147),
            ("streamed", 148),
            ("fail", 152),
        ] {
            let now = start + s(now);
            match event {
                "streamed" => resync.streamed(now),
                read => resync.read(read == "ok", now),
            }
            deadlines.push(resync.at - start);
        }
        assert_eq!(
            deadlines,
            [
                s(10),
                s(30),
                s(70),
                s(130),
                s(190),
                // A streamed status brings the distant read forward and
                // keeps a nearer one.
                s(141),
                s(151),
                s(147),
                s(152),
                s(152),
                s(162),
            ]
        );
    }
}
