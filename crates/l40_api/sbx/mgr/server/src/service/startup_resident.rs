use super::cleanup_support::CleanupLockTryResult;
use super::recovery::{STARTUP_RECOVERY_CONCURRENCY, StartupRecoveryError};
use super::spaced_bridge::SpacedEndpointProofPolicy;
use super::*;
use crate::db::{SandboxRow, StartupRecoveryOutcome, StartupRecoveryRecord};
use crate::runtime_reconciliation::{VmStateObservation, observe_vm_state};
use futures_util::{StreamExt, stream};
use pplx_space_sandbox_model::SandboxQuarantineReasonCode;

const RESIDENT_SETUP_TIMEOUT: Duration = Duration::from_secs(11);
const ATTESTED_SETUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on replaying persisted guest config after a recovered resume; the
/// replay is best effort, as on a completed resume.
const GUEST_CONFIG_REPLAY_TIMEOUT: Duration = Duration::from_secs(10);
/// How long after entering `resuming` recovery waits for a resume whose
/// outcome it cannot yet establish. A resume node-manager stopped waiting for
/// can still thaw the VM later, and nothing reports when it does: until this
/// passes, a paused, unreadable or unstable VM, or guest setup that times out,
/// defers the row instead of settling it. Node-manager normally gives up on a
/// resume within its 30 s claim wait and 10 s runtime deadline; its wait for
/// the sandbox's VM gate before that deadline is unbounded, so this is a
/// margin, not a fence. Five minutes is several sweeps past the normal bound
/// and keeps the wait of callers retrying a resume bounded. Measured from the
/// row's durable `state_changed_at`, so a manager restart does not extend it.
const RESUME_OUTCOME_SETTLE_AFTER: Duration = Duration::from_secs(300);

impl SandboxManagerService {
    /// Each candidate takes at most three bounded runtime probes and eleven
    /// seconds of attested setup. Ambiguous evidence preserves the resident VM.
    pub(super) async fn recover_interrupted_resident_operations(
        &self,
    ) -> Result<Vec<StartupRecoveryRecord>, StartupRecoveryError> {
        let rows = {
            let db = self.startup_recovery_db()?;
            crate::db::scan::all_sandboxes(&db, crate::db::scan::SkipUndecodableRows)?
        };
        let failed = AtomicBool::new(false);
        stream::iter(rows.into_iter().filter(|row| {
            matches!(
                row.state.unowned(),
                Some(SandboxState::Paused | SandboxState::Resuming | SandboxState::Checkpointing)
            )
        }))
        .take_while(|_| std::future::ready(!failed.load(Ordering::Relaxed)))
        .map(|row| {
            let failed = &failed;
            async move {
                let prepare_row = row.clone();
                let result = self
                    .recover_resident_with_probe(
                        row,
                        Path::new(RUN_DIR),
                        |id| async move {
                            observe_vm_state(&id, "startup resident recovery", &self.node_manager)
                                .await
                        },
                        |target| self.prepare_startup_resident(&prepare_row, target),
                    )
                    .await;
                if result.is_err() {
                    failed.store(true, Ordering::Relaxed);
                }
                result
            }
        })
        .buffer_unordered(STARTUP_RECOVERY_CONCURRENCY)
        // A failed peer must not drop another peer's in-flight guest setup.
        // Stop admission on failure, then fail startup after admitted work finishes.
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect()
    }

    pub(super) async fn prepare_startup_resident(
        &self,
        row: &SandboxRow,
        target: SandboxState,
    ) -> Result<(), Status> {
        prepare_resident_peer(
            &row.id,
            row.state.lifecycle(),
            target,
            &row.process_env,
            self.connect_spaced_host_with_policy(row, SpacedEndpointProofPolicy::ValidateOnly),
        )
        .await
    }

    /// Discovery already bounds this batch. Cancellation stops admission, never
    /// drops an owned mutation; an error in one row must not cancel its peers.
    pub(super) async fn recover_periodic_resident_operations(
        &self,
        rows: Vec<SandboxRow>,
        shutdown: &CancellationToken,
    ) {
        stream::iter(rows.into_iter().map(|row| async move {
            if shutdown.is_cancelled() {
                return;
            }
            if row.state.is_unowned(SandboxState::Started) {
                // Both adapters use fenced execution identities. Do not run
                // process-exit recovery on development hosts without pidfds.
                if !cfg!(target_os = "linux") { return; }
                let sandbox_id = match row.id.parse() {
                    Ok(id) => id,
                    Err(error) => {
                        tracing::warn!(sandbox_id = %row.id, %error, "invalid runtime recovery identity");
                        return;
                    }
                };
                match self.admit_exited_runtime(row.clone()).await {
                    Ok(Some(admission)) => self.schedule_admitted_async_cleanup(
                        super::cleanup::AsyncCleanupRequest {
                            sandbox_id,
                            uuid8: row.uuid8,
                            keep_filesystem: true,
                            context: "runtime exit recovery",
                            completion: crate::db::CleanupCompletion::MarkStopped,
                            immediate_kill: true,
                            guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                            persist_intent: false,
                            cleanup_id: None,
                        }, admission).await,
                    Ok(None) => {},
                    Err(error) => tracing::warn!(sandbox_id = %row.id, error = %error.into_status(), "runtime exit recovery deferred; next inventory pass retries"),
                }
                return;
            }
            let prepare_row = row.clone();
            if let Err(error) = self
                .recover_resident_with_probe(
                    row,
                    Path::new(RUN_DIR),
                    |id| async move {
                        observe_vm_state(
                            &id,
                            "periodic resident recovery",
                            &self.node_manager,
                        )
                        .await
                    },
                    |target| self.prepare_startup_resident(&prepare_row, target),
                )
                .await
            {
                tracing::warn!(sandbox_id = %prepare_row.id, %error, "periodic resident recovery failed; will retry");
            }
        }))
        .buffer_unordered(STARTUP_RECOVERY_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    }

    pub(super) async fn recover_resident_with_probe<Probe, ProbeFuture, Prepare, PrepareFuture>(
        &self,
        row: SandboxRow,
        run_dir: &Path,
        probe: Probe,
        prepare_resume: Prepare,
    ) -> Result<StartupRecoveryRecord, StartupRecoveryError>
    where
        Probe: FnMut(SandboxId) -> ProbeFuture,
        ProbeFuture: std::future::Future<Output = VmStateObservation>,
        Prepare: FnOnce(SandboxState) -> PrepareFuture,
        PrepareFuture: std::future::Future<Output = Result<(), Status>>,
    {
        let reason_code = match row.state.unowned() {
            Some(SandboxState::Paused) => SandboxQuarantineReasonCode::RuntimeProbeInconsistent,
            Some(SandboxState::Resuming) => SandboxQuarantineReasonCode::ResidentResumeFailed,
            Some(SandboxState::Checkpointing) => {
                SandboxQuarantineReasonCode::CheckpointResumeFailed
            }
            _ => return Err(crate::db::Error::invalid_query().into()),
        };
        // Resume uses the wake lock; teardown/activation uses the cleanup
        // fence. Hold both through setup so a stale recovery cannot configure
        // the guest belonging to a replacement execution.
        let wake_lock = self.auto_lifecycle.wake_lock(&row.id);
        let Ok(_wake) = wake_lock.try_lock() else {
            return Ok(StartupRecoveryRecord {
                id: row.id,
                previous_state: row.state,
                outcome: StartupRecoveryOutcome::Deferred,
            });
        };
        let CleanupLockTryResult::Acquired(_cleanup) = self.try_cleanup_fence(&row.id) else {
            return Ok(StartupRecoveryRecord {
                id: row.id,
                previous_state: row.state,
                outcome: StartupRecoveryOutcome::Deferred,
            });
        };
        // Only an unowned resume is deferred: its request is the one this
        // manager can leave running on the node after giving up on it.
        let resume_outcome_pending = {
            let db = self.startup_recovery_db()?;
            if !crate::db::startup_resident_witness_current(&db, &row)? {
                return Ok(StartupRecoveryRecord {
                    id: row.id,
                    previous_state: row.state,
                    outcome: StartupRecoveryOutcome::Deferred,
                });
            }
            row.state.is_unowned(SandboxState::Resuming)
                && resume_outcome_may_be_pending(
                    crate::db::read::state_changed_at_witness(&db, &row.id)?.as_deref(),
                    jiff::Timestamp::now(),
                )
        };
        let deferred = |row: SandboxRow| StartupRecoveryRecord {
            id: row.id,
            previous_state: row.state,
            outcome: StartupRecoveryOutcome::Deferred,
        };
        let mut target = SandboxState::Quarantined;
        let mut detail = "startup recovery lacks a retained runtime identity".to_string();
        match row.id.parse::<SandboxId>() {
            Err(_) => {
                // Corrupt evidence belongs to this row, not the service. The
                // durable operator quarantine prevents endless startup retries.
                detail =
                    "startup recovery found an invalid sandbox ID; operator repair required".into();
            }
            Ok(id) if row.has_runtime_fields() => {
                use crate::runtime_reconciliation::observe_stable_resident_state;
                use pplx_space_node_runtime_core::vm_state::VmState;
                let observed = observe_stable_resident_state(id, probe).await;
                if resume_outcome_pending
                    && !matches!(
                        observed,
                        Ok(VmState::Running | VmState::NotStarted | VmState::Shutdown)
                    )
                {
                    return Ok(deferred(row));
                }
                match observed {
                    // A stable pause needs no replay. Failure to reach the node
                    // is not proof of lost memory while its PID witness exists.
                    Ok(VmState::Paused) if row.state.is_unowned(SandboxState::Paused) => {
                        return Ok(StartupRecoveryRecord {
                            id: row.id,
                            previous_state: row.state,
                            outcome: StartupRecoveryOutcome::Deferred,
                        });
                    }
                    Ok(VmState::Running) if row.state.is_unowned(SandboxState::Paused) => {
                        detail = "paused lifecycle contradicts the running resident VM".into();
                    }
                    Ok(VmState::Running) => target = SandboxState::Started,
                    Ok(VmState::Paused) if !row.state.is_unowned(SandboxState::Checkpointing) => {
                        target = SandboxState::Paused
                    }
                    Ok(VmState::Paused) => {
                        detail = "startup checkpoint pause has no durable lifecycle origin".into();
                    }
                    Ok(VmState::NotStarted | VmState::Shutdown) => {
                        detail = "runtime reported not started or shut down; resident memory is unavailable"
                            .into();
                    }
                    Err(error) if row.state.is_unowned(SandboxState::Paused) => {
                        if !matches!(
                            tokio::fs::try_exists(run_dir.join(&row.id).join("fc.pid")).await,
                            Ok(false)
                        ) {
                            return Ok(StartupRecoveryRecord {
                                id: row.id,
                                previous_state: row.state,
                                outcome: StartupRecoveryOutcome::Deferred,
                            });
                        }
                        detail = format!(
                            "paused runtime has no PID witness and cannot establish resident state: {error}"
                        );
                    }
                    Err(error) => detail = error.to_string(),
                }
            }
            Ok(_) => {}
        }
        if target != SandboxState::Quarantined {
            {
                let db = self.startup_recovery_db()?;
                if !crate::db::startup_resident_witness_current(&db, &row)? {
                    return Ok(StartupRecoveryRecord {
                        id: row.id,
                        previous_state: row.state,
                        outcome: StartupRecoveryOutcome::Deferred,
                    });
                }
            }
            // State observation alone does not attest runtime ownership or
            // prove required guest setup finished before the manager restarted.
            match tokio::time::timeout(RESIDENT_SETUP_TIMEOUT, prepare_resume(target)).await {
                Ok(Ok(()))
                    if target == SandboxState::Started
                        && row.state.is_unowned(SandboxState::Resuming) =>
                {
                    // As a completed resume replays it after guest setup:
                    // best effort, on its own budget, so a slow replay
                    // neither defers nor quarantines a ready guest.
                    let replay = crate::guest_config::apply_persisted_guest_config_if_present(
                        &self.db, &row.id,
                    );
                    if tokio::time::timeout(GUEST_CONFIG_REPLAY_TIMEOUT, replay)
                        .await
                        .is_err()
                    {
                        tracing::warn!(sandbox_id = %row.id, "recovered resume guest config replay timed out");
                    }
                }
                Ok(Ok(())) => {}
                // A host too slow to resume in time is often too slow for
                // guest setup too. Only a timeout or a temporarily unavailable
                // endpoint proof defers; a refusal, such as a failed endpoint
                // attestation (`PermissionDenied`), quarantines at once.
                Ok(Err(error))
                    if resume_outcome_pending
                        && matches!(
                            error.code(),
                            tonic::Code::DeadlineExceeded | tonic::Code::Unavailable
                        ) =>
                {
                    return Ok(deferred(row));
                }
                Err(_) if resume_outcome_pending => return Ok(deferred(row)),
                Ok(Err(error)) => {
                    target = SandboxState::Quarantined;
                    // Guest status messages are untrusted, even on an attested
                    // relay. Persist only the finite status code and category.
                    detail = format!("startup resident setup failed (status {:?})", error.code());
                }
                Err(_) => {
                    target = SandboxState::Quarantined;
                    detail = "startup resident setup timed out".into();
                }
            }
        }
        let changed = {
            let db = self.startup_recovery_db()?;
            let settlement = match target {
                SandboxState::Started => crate::db::StartupResidentSettlement::Started,
                SandboxState::Paused => crate::db::StartupResidentSettlement::Paused,
                _ => crate::db::StartupResidentSettlement::Quarantined {
                    reason_code,
                    message: &detail,
                },
            };
            crate::db::settle_startup_resident(&db, &row, settlement)?
        };
        if changed {
            self.watchdog.record_lifecycle_edge(&row.id).await;
            if target != SandboxState::Started {
                self.snapshot_scheduler.remove_sandbox(&row.id).await;
            } else if row.state.is_unowned(SandboxState::Resuming)
                && row.snapshots_enabled
                && row.pool_template.is_none()
            {
                // As a completed resume registers it.
                self.snapshot_scheduler
                    .add_sandbox(row.id.clone(), row.template.clone())
                    .await;
            }
            mark_sandbox_dirty(&self.db, &row.id);
        }
        Ok(StartupRecoveryRecord {
            id: row.id,
            previous_state: row.state,
            outcome: if changed {
                StartupRecoveryOutcome::State(target)
            } else {
                StartupRecoveryOutcome::Deferred
            },
        })
    }
}

/// Whether a row that entered `resuming` at `entered` (its stored
/// `state_changed_at`) did so less than [`RESUME_OUTCOME_SETTLE_AFTER`] before
/// `now`. A missing or undecodable entry time answers `false`, so the row
/// settles without deferral; so does one ahead of `now`, as after a backward
/// clock step, which proves nothing about elapsed time.
fn resume_outcome_may_be_pending(entered: Option<&str>, now: jiff::Timestamp) -> bool {
    let Some(entered) =
        entered.and_then(|raw| crate::db::timestamps::EpochSeconds::parse(raw).ok())
    else {
        return false;
    };
    let elapsed = now.as_second().saturating_sub(entered.get());
    (0..RESUME_OUTCOME_SETTLE_AFTER.as_secs().cast_signed()).contains(&elapsed)
}

trait ResidentRecoveryPeer {
    /// The guest is ready and compatible with this manager, as a resume
    /// checks before it publishes `started`.
    async fn require_ready(&mut self, timeout: Duration) -> Result<(), Status>;
    async fn configure(&mut self, env: &BTreeMap<String, String>) -> Result<(), Status>;
    async fn synchronize_clock(&mut self) -> Result<(), Status>;
}

impl ResidentRecoveryPeer for pplx_space_spaced_host_client::SpacedHostClient {
    async fn require_ready(&mut self, timeout: Duration) -> Result<(), Status> {
        let ready = self.wait_ready(timeout).await?;
        super::activation_support::validate_ready_guest_identity(
            ready.guest_version.as_ref(),
            || self.get_status(),
        )
        .await
    }

    async fn configure(&mut self, env: &BTreeMap<String, String>) -> Result<(), Status> {
        self.configure_process_env(env.clone().into_iter().collect())
            .await
    }

    async fn synchronize_clock(&mut self) -> Result<(), Status> {
        let response = self
            .notify_resume(pplx_space_spaced_host_client::proto::ResumeReason::SuspendResume)
            .await?;
        if response.clock_sync_status()
            == pplx_space_spaced_host_client::proto::ClockSyncStatus::Synced
        {
            Ok(())
        } else {
            Err(Status::failed_precondition(
                "guest clock synchronization did not succeed",
            ))
        }
    }
}

async fn prepare_resident_peer<P: ResidentRecoveryPeer>(
    sandbox_id: &str,
    source: SandboxState,
    target: SandboxState,
    env: &BTreeMap<String, String>,
    connect: impl std::future::Future<Output = Result<P, Status>>,
) -> Result<(), Status> {
    let mut peer = tokio::time::timeout(ATTESTED_SETUP_TIMEOUT, async {
        let mut peer = connect.await?;
        if source == SandboxState::Resuming && target == SandboxState::Started {
            peer.require_ready(ATTESTED_SETUP_TIMEOUT).await?;
            if !env.is_empty() {
                peer.configure(env).await?;
            }
        }
        Ok::<_, Status>(peer)
    })
    .await
    .map_err(|_| {
        Status::deadline_exceeded("startup endpoint attestation or environment setup timed out")
    })??;
    if target == SandboxState::Started {
        // Every recovered thaw, including a checkpoint, can have missed its
        // notification. Keep normal resume's observable, nonterminal clock
        // failure policy, and use the same authenticated connection.
        match tokio::time::timeout(RESUME_CLOCK_SYNC_TIMEOUT, peer.synchronize_clock()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(
                sandbox_id,
                status_code = ?error.code(),
                "startup resume clock synchronization failed"
            ),
            Err(_) => tracing::warn!(sandbox_id, "startup resume clock synchronization timed out"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
