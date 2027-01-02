use super::cleanup_support::CleanupLockTryResult;
use super::recovery::{STARTUP_RECOVERY_CONCURRENCY, StartupRecoveryError};
use super::spaced_bridge::SpacedEndpointProofPolicy;
use super::*;
use crate::db::{SandboxRow, StartupRecoveryOutcome, StartupRecoveryRecord};
use crate::runtime_reconciliation::{VmStateObservation, observe_vm_state};
use futures_util::{StreamExt, stream};
use pplx_space_sandbox_model::SandboxQuarantineReasonCode;

const RESIDENT_SETUP_TIMEOUT: Duration = Duration::from_secs(11);
/// Default-off switch gating periodic recovery of `resident_resume_failed`
/// quarantines in `sbx-mgr`.
pub(super) const RESIDENT_RESUME_QUARANTINE_RECOVERY_ENABLED_ENV: &str =
    "SPACE_SBXMGR_RESIDENT_RESUME_QUARANTINE_RECOVERY_ENABLED";

const ATTESTED_SETUP_TIMEOUT: Duration = Duration::from_secs(5);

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

    pub(super) async fn prepare_resident_resume_quarantine_recovery(
        &self,
        row: &SandboxRow,
    ) -> Result<(), Status> {
        let mut client = tokio::time::timeout(
            ATTESTED_SETUP_TIMEOUT,
            self.connect_spaced_host_with_policy(row, SpacedEndpointProofPolicy::ValidateOnly),
        )
        .await
        .map_err(|_| {
            Status::deadline_exceeded("resident resume quarantine attestation timed out")
        })??;

        // Require guest readiness and host/guest contract compatibility on the
        // attested sidecar before clearing quarantine, matching normal resume.
        super::activation_support::wait_ready_on_spaced_host_client(
            &client,
            ATTESTED_SETUP_TIMEOUT,
            "resident_resume_quarantine_recovery",
        )
        .await?;

        if !row.process_env.is_empty() {
            tokio::time::timeout(ATTESTED_SETUP_TIMEOUT, client.configure(&row.process_env))
                .await
                .map_err(|_| {
                    Status::deadline_exceeded(
                        "resident resume quarantine environment setup timed out",
                    )
                })??;
        }

        match tokio::time::timeout(RESUME_CLOCK_SYNC_TIMEOUT, client.synchronize_clock()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(
                sandbox_id = %row.id,
                status_code = ?error.code(),
                "resident resume quarantine clock synchronization failed"
            ),
            Err(_) => tracing::warn!(
                sandbox_id = %row.id,
                "resident resume quarantine clock synchronization timed out"
            ),
        }
        Ok(())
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
            if row.state.is_unowned(SandboxState::Quarantined) {
                if !self.resident_resume_quarantine_recovery_enabled {
                    return;
                }
                let prepare_row = row.clone();
                if let Err(error) = self
                    .recover_resident_resume_failed_quarantine_with_probe(
                        row,
                        |id| async move {
                            observe_vm_state(
                                &id,
                                "periodic resident resume quarantine recovery",
                                &self.node_manager,
                            )
                            .await
                        },
                        || self.prepare_resident_resume_quarantine_recovery(&prepare_row),
                    )
                    .await
                {
                    tracing::warn!(
                        sandbox_id = %prepare_row.id,
                        %error,
                        "periodic resident resume quarantine recovery failed; will retry"
                    );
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
                match observe_stable_resident_state(id, probe).await {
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
                Ok(Ok(())) => {}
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

    /// Reconcile a `resident_resume_failed` quarantine back to `Started` only
    /// when both stable `VmState::Running` and an attested resident endpoint
    /// confirm the same live execution under the wake and cleanup locks.
    ///
    /// Any missing evidence, non-running VM state, stale witness, competing
    /// cleanup/restore, or unrelated quarantine refuses without mutating the
    /// row (no replacement, reset, or rollback).
    pub(super) async fn recover_resident_resume_failed_quarantine_with_probe<
        Probe,
        ProbeFuture,
        Prepare,
        PrepareFuture,
    >(
        &self,
        row: SandboxRow,
        probe: Probe,
        prepare_resume: Prepare,
    ) -> Result<StartupRecoveryRecord, StartupRecoveryError>
    where
        Probe: FnMut(SandboxId) -> ProbeFuture,
        ProbeFuture: std::future::Future<Output = VmStateObservation>,
        Prepare: FnOnce() -> PrepareFuture,
        PrepareFuture: std::future::Future<Output = Result<(), Status>>,
    {
        if !row.state.is_unowned(SandboxState::Quarantined) {
            return Err(crate::db::Error::invalid_query().into());
        }
        let deferred = |row: SandboxRow| {
            Ok(StartupRecoveryRecord {
                id: row.id,
                previous_state: row.state,
                outcome: StartupRecoveryOutcome::Deferred,
            })
        };
        let wake_lock = self.auto_lifecycle.wake_lock(&row.id);
        let Ok(_wake) = wake_lock.try_lock() else {
            return deferred(row);
        };
        let CleanupLockTryResult::Acquired(_cleanup) = self.try_cleanup_fence(&row.id) else {
            return deferred(row);
        };
        if !row.has_runtime_fields()
            || row.pool_template.is_some()
            || row.space_api_route_identity.execution_generation.is_none()
        {
            return deferred(row);
        }
        let Ok(id) = row.id.parse::<SandboxId>() else {
            return deferred(row);
        };
        {
            let db = self.startup_recovery_db()?;
            if !crate::db::startup_resident_witness_current(&db, &row)? {
                return deferred(row);
            }
            if !crate::db::read::sandbox_view(&db, &row.id)
                .quarantine()
                .is_resident_resume_failed()?
            {
                return deferred(row);
            }
        }
        use crate::runtime_reconciliation::observe_stable_resident_state;
        use pplx_space_node_runtime_core::vm_state::VmState;
        if !matches!(
            observe_stable_resident_state(id, probe).await,
            Ok(VmState::Running)
        ) {
            return deferred(row);
        }
        {
            let db = self.startup_recovery_db()?;
            if !crate::db::startup_resident_witness_current(&db, &row)? {
                return deferred(row);
            }
        }
        match tokio::time::timeout(RESIDENT_SETUP_TIMEOUT, prepare_resume()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::debug!(
                    sandbox_id = %row.id,
                    status_code = ?error.code(),
                    "refusing resident-resume-failed quarantine recovery: attested guest setup failed"
                );
                return deferred(row);
            }
            Err(_) => {
                tracing::debug!(
                    sandbox_id = %row.id,
                    "refusing resident-resume-failed quarantine recovery: attested guest setup timed out"
                );
                return deferred(row);
            }
        }
        let recovered = {
            let db = self.startup_recovery_db()?;
            crate::db::recover_resident_resume_failed_quarantine(&db, &row)?
        };
        if recovered {
            self.watchdog.record_lifecycle_edge(&row.id).await;
            if row.snapshots_enabled && row.pool_template.is_none() {
                self.snapshot_scheduler
                    .add_sandbox(row.id.clone(), row.template.clone())
                    .await;
            }
            mark_sandbox_dirty(&self.db, &row.id);
            tracing::info!(
                sandbox_id = %row.id,
                "recovered resident-resume-failed quarantine from attested running runtime"
            );
        }
        Ok(StartupRecoveryRecord {
            id: row.id,
            previous_state: row.state,
            outcome: if recovered {
                StartupRecoveryOutcome::State(SandboxState::Started)
            } else {
                StartupRecoveryOutcome::Deferred
            },
        })
    }
}

trait ResidentRecoveryPeer {
    async fn configure(&mut self, env: &BTreeMap<String, String>) -> Result<(), Status>;
    async fn synchronize_clock(&mut self) -> Result<(), Status>;
}

impl ResidentRecoveryPeer for pplx_space_spaced_host_client::SpacedHostClient {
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
        if source == SandboxState::Resuming && target == SandboxState::Started && !env.is_empty() {
            peer.configure(env).await?;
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
