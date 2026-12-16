//! Inline restore-time memory drop under an already-claimed restore lease.
//!
//! When a restore arrives for a sandbox whose recorded environment has retired
//! its checkpoint memory before a campaign reached the row, the restore runs
//! the same server-side rootfs copy and disk-snapshot registration under the
//! restore lease it already owns, then atomically re-pins the sandbox to the
//! disk artifact and parks it back in `suspended`.

use std::sync::{Arc, Mutex};

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::fork_source_lifecycle::{
    active_fork_source_operation_exists, lock_fork_source_lifecycle,
};
use pplx_space_sandbox_store::memory_drop::MemoryDropCandidate;
use pplx_space_sandbox_store::memory_drop::restore::{
    RestoreDropRefusal, commit_for_restore, lock_candidate_for_restore, refusal_for_restore,
    renew_for_restore,
};
use pplx_space_snapshot_store::orphan_locations::StagedLocation;
use uuid::Uuid;

use crate::controllers::ControllerError;

use super::{
    CommitDisk, CommitOutcome, Copied, CopyPlan, EarlierDisk, MemoryDrop, MemoryDropIneligible,
    MemoryDropOutcome, MemoryDropped, Sealed, db_error, finish_repin, prepare_commit_disk,
    refresh_staged_on_renew, write_disk,
};

impl MemoryDrop {
    /// Drop a `restoring` sandbox's checkpoint memory inline under
    /// `restore_lease_token`, committing the disk pin, clearing the restore
    /// lease and parking the row back in `suspended`.
    ///
    /// When `retiring_environment` is supplied, the commit transaction locks
    /// the policy row `FOR KEY SHARE`, that environment's
    /// `runtime_environment_states` row `FOR SHARE`, and the certified upgrade
    /// edges under a shared advisory lock, aborting the re-pin if the
    /// environment was unretired or allowed (`503`) or if the cluster default
    /// lost its certified upgrade edge from `retiring_environment` (`412`).
    pub async fn drop_for_restore(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
        retiring_environment: Option<EnvironmentReference>,
    ) -> Result<MemoryDropOutcome, ControllerError> {
        let candidate = match self
            .read_for_restore(db, sandbox_id, restore_lease_token)
            .await?
        {
            Sealed::Candidate(candidate) => candidate,
            Sealed::Outcome(outcome) => return Ok(outcome),
        };
        let plan = match self.plan_checked_copy(sandbox_id, &candidate, "restore-time memory drop")
        {
            Ok(plan) => plan,
            Err(ineligible) => return Ok(MemoryDropOutcome::NotEligible(ineligible)),
        };
        let disk = match self.earlier_disk(db, &plan).await? {
            EarlierDisk::None => {
                match self
                    .copy_disk_for_restore(db, sandbox_id, restore_lease_token, &candidate, &plan)
                    .await?
                {
                    Copied::Written { rootfs_size, stage } => {
                        CommitDisk::Copied { rootfs_size, stage }
                    }
                    Copied::Outcome(outcome) => return Ok(outcome),
                }
            }
            EarlierDisk::Ready => CommitDisk::Reused,
            EarlierDisk::Retiring => {
                return Err(ControllerError::service_unavailable(
                    "an earlier drop's disk for this snapshot is still being deleted; retry",
                ));
            }
        };
        let copied_stage = disk.copied_stage();

        match self
            .commit_restore_drop(
                db,
                sandbox_id,
                restore_lease_token,
                retiring_environment,
                &candidate,
                &plan,
                disk,
            )
            .await?
        {
            RestoreCommitOutcome::Inner(CommitOutcome::Committed {
                retained_snapshot_id,
            }) => Ok(MemoryDropOutcome::Dropped(MemoryDropped {
                disk_snapshot_id: plan.disk_snapshot_id,
                disk_artifact_id: plan.disk_artifact_id,
                retained_snapshot_id,
                retained_artifact_id: candidate.pinned_artifact_id,
            })),
            RestoreCommitOutcome::Inner(CommitOutcome::ForkActive) => Ok(
                MemoryDropOutcome::NotEligible(MemoryDropIneligible::ForkActive),
            ),
            RestoreCommitOutcome::Inner(CommitOutcome::Refused(refusal)) => Ok(
                MemoryDropOutcome::NotEligible(MemoryDropIneligible::Row(refusal)),
            ),
            RestoreCommitOutcome::Inner(CommitOutcome::DiskRetiring) => {
                Err(ControllerError::service_unavailable(
                    "an earlier drop's disk for this snapshot is still being deleted; retry",
                ))
            }
            RestoreCommitOutcome::PolicyUnretired => Err(ControllerError::service_unavailable(
                "the environment's checkpoint memory was unretired while its disk was being written; retry",
            )),
            RestoreCommitOutcome::UncertifiedDefault { from, to } => {
                Err(ControllerError::precondition_failed(format!(
                    "cannot restore sandbox {sandbox_id} from environment {from}: checkpoint \
                     memory is retired and no upgrade to the cluster default {to} is certified; \
                     unretire with PUT /admin/api/v1/runtime-environments/{from}/memory \
                     (action: \"unretire\", moving the environment to deprecated first if blocked) \
                     or drop/delete the sandbox"
                )))
            }
            RestoreCommitOutcome::Inner(CommitOutcome::Lost) => {
                if copied_stage.is_some() {
                    self.release_lost_prefix(db, sandbox_id, &candidate, &plan, copied_stage)
                        .await?;
                }
                Err(ControllerError::service_unavailable(
                    "the sandbox changed while its disk was being written; retry",
                ))
            }
        }
    }

    async fn copy_disk_for_restore(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
        candidate: &MemoryDropCandidate,
        plan: &CopyPlan,
    ) -> Result<Copied, ControllerError> {
        // Verify lease ownership and extend `restore_lease_expires_at` up front
        // before starting S3 I/O, since `renewing` sleeps one renewal interval
        // before its first tick and an aged redrive claim could otherwise lapse
        // mid-copy.
        if !renew_for_restore(db, sandbox_id, restore_lease_token, self.seal.ttl)
            .await
            .map_err(|error| db_error("renew the restore-time memory drop lease", &error))?
        {
            return Err(ControllerError::service_unavailable(
                "the restore lost its lease before its disk copy started; retry",
            ));
        }
        let disk_snapshot_id = plan.disk_snapshot_id;
        let staged_slot: Arc<Mutex<Option<StagedLocation>>> = Arc::new(Mutex::new(None));
        let staged_for_renew = Arc::clone(&staged_slot);
        let written = self
            .renewing(
                write_disk(
                    Arc::clone(&self.objects),
                    db.clone(),
                    sandbox_id,
                    candidate.clone(),
                    plan.clone(),
                    Arc::clone(&staged_slot),
                ),
                move |ttl| {
                    let staged = Arc::clone(&staged_for_renew);
                    let db = db.clone();
                    async move {
                        let renewed = renew_for_restore(&db, sandbox_id, restore_lease_token, ttl)
                            .await
                            .map_err(|error| {
                                db_error("renew the restore-time memory drop lease", &error)
                            })?;
                        if !renewed {
                            return Ok(false);
                        }
                        refresh_staged_on_renew(&db, disk_snapshot_id, &staged).await
                    }
                },
            )
            .await?;
        match written {
            Some(Ok(Ok(rootfs_size))) => {
                let stage = staged_slot
                    .lock()
                    .expect("staged slot")
                    .expect("write_disk stages destination before copying");
                Ok(Copied::Written {
                    rootfs_size: Some(rootfs_size),
                    stage,
                })
            }
            Some(Ok(Err(why))) => Ok(Copied::Outcome(MemoryDropOutcome::NotEligible(
                MemoryDropIneligible::Metadata(why),
            ))),
            Some(Err(error)) => {
                tracing::warn!(
                    %sandbox_id,
                    snapshot_id = %candidate.full_snapshot_id,
                    %error,
                    "restore-time memory drop failed: writing the disk artifact failed"
                );
                Err(ControllerError::service_unavailable(format!(
                    "writing the disk artifact failed; retry: {error}"
                )))
            }
            None => {
                let stage = *staged_slot.lock().expect("staged slot");
                self.release_lost_prefix(db, sandbox_id, candidate, plan, stage)
                    .await?;
                Err(ControllerError::service_unavailable(
                    "the restore lost its lease or staged disk prefix while its disk was being written; retry",
                ))
            }
        }
    }

    async fn read_for_restore(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
    ) -> Result<Sealed, ControllerError> {
        let mut tx = db
            .begin()
            .await
            .map_err(|error| db_error("begin the restore-time memory drop check", &error))?;
        lock_fork_source_lifecycle(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
        if active_fork_source_operation_exists(&mut tx, sandbox_id)
            .await
            .map_err(|error| db_error("check for an active fork", &error))?
        {
            return Ok(Sealed::Outcome(MemoryDropOutcome::NotEligible(
                MemoryDropIneligible::ForkActive,
            )));
        }
        let candidate = lock_candidate_for_restore(&mut tx, sandbox_id, restore_lease_token)
            .await
            .map_err(|error| db_error("read the restore-time memory drop candidate", &error))?;
        let Some(candidate) = candidate else {
            drop(tx);
            return match refusal_for_restore(db, sandbox_id, restore_lease_token)
                .await
                .map_err(|error| db_error("read the restore-time memory drop refusal", &error))?
            {
                Some(RestoreDropRefusal::AlreadyDropped) => {
                    Ok(Sealed::Outcome(MemoryDropOutcome::AlreadyDropped))
                }
                Some(RestoreDropRefusal::LostLease) => Err(ControllerError::service_unavailable(
                    "the restore lost its lease before its memory drop started; retry",
                )),
                Some(RestoreDropRefusal::Refused(refusal)) => Ok(Sealed::Outcome(
                    MemoryDropOutcome::NotEligible(MemoryDropIneligible::Row(refusal)),
                )),
                None => Err(ControllerError::service_unavailable(
                    "the sandbox changed while its restore-time memory drop was being checked; retry",
                )),
            };
        };
        tx.commit()
            .await
            .map_err(|error| db_error("commit the restore-time memory drop check", &error))?;
        Ok(Sealed::Candidate(candidate))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "commit coordinates db, sandbox, lease token, retiring environment fence, candidate, plan, and disk state"
    )]
    pub(super) async fn commit_restore_drop(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
        retiring_environment: Option<EnvironmentReference>,
        candidate: &MemoryDropCandidate,
        plan: &CopyPlan,
        disk: CommitDisk,
    ) -> Result<RestoreCommitOutcome, ControllerError> {
        let mut tx = db
            .begin()
            .await
            .map_err(|error| db_error("begin the restore-time memory drop commit", &error))?;
        if let Some(environment) = retiring_environment
            && let Some(abort) = verify_retiring_environment_commit(&mut tx, environment).await?
        {
            // Keep any staged row un-orphaned while this attempt still holds
            // the restore lease on the same full pin: orphaning `plan.dest`
            // while `pin_held` is true would wedge retries (and org override
            // buckets outside `SPACE_SNAPSHOT_BUCKET`) on `EarlierDisk::Retiring`.
            // Always verify lease/pin ownership (including for `CommitDisk::Reused`)
            // so a stale attempt that lost its lease never surfaces a terminal 412.
            lock_fork_source_lifecycle(&mut tx, sandbox_id)
                .await
                .map_err(|error| db_error("lock the fork source lifecycle", &error))?;
            let still_owns_lease =
                lock_candidate_for_restore(&mut tx, sandbox_id, restore_lease_token)
                    .await
                    .map_err(|error| {
                        db_error("re-verify restore-time memory drop lease ownership", &error)
                    })?
                    .is_some_and(|current| {
                        current.pinned_artifact_id == candidate.pinned_artifact_id
                    });
            tx.rollback()
                .await
                .map_err(|error| db_error("roll back the aborted restore drop", &error))?;
            return Ok(if still_owns_lease {
                abort
            } else {
                RestoreCommitOutcome::Inner(CommitOutcome::Lost)
            });
        }
        if let Some(outcome) =
            prepare_commit_disk(&mut tx, sandbox_id, candidate, plan, disk).await?
        {
            tx.rollback()
                .await
                .map_err(|error| db_error("roll back the restore-time memory drop", &error))?;
            return Ok(RestoreCommitOutcome::Inner(outcome));
        }
        if !commit_for_restore(
            &mut tx,
            sandbox_id,
            restore_lease_token,
            candidate,
            plan.disk_artifact_id,
        )
        .await
        .map_err(|error| db_error("re-pin the restoring sandbox", &error))?
        {
            tx.rollback()
                .await
                .map_err(|error| db_error("roll back the lost restore-time memory drop", &error))?;
            return Ok(RestoreCommitOutcome::Inner(CommitOutcome::Lost));
        }
        finish_repin(tx, sandbox_id, candidate, "restore-time memory drop")
            .await
            .map(RestoreCommitOutcome::Inner)
    }
}

async fn verify_retiring_environment_commit(
    tx: &mut pplx_space_postgres_pool::Tx<'_>,
    environment: EnvironmentReference,
) -> Result<Option<RestoreCommitOutcome>, ControllerError> {
    use pplx_space_runtime_environment_policy_store::{
        GetPolicyError, RuntimeEnvironmentState, environment_is_memory_retired_for_share,
        get_key_share_locked,
    };
    let policy = match get_key_share_locked(&mut *tx).await {
        Ok(policy) => policy,
        Err(GetPolicyError::Database(error)) => {
            return Err(db_error("verify the runtime environment policy", &error));
        }
        Err(error) => {
            return Err(ControllerError::internal(format!(
                "the runtime environment policy could not be read: {error}"
            )));
        }
    };
    let retired = environment_is_memory_retired_for_share(&mut *tx, environment)
        .await
        .map_err(|error| db_error("verify the retiring environment's memory policy", &error))?;
    let still_retired = retired
        && policy.is_memory_retired(environment)
        && policy.policy.environments.get(&environment) != Some(&RuntimeEnvironmentState::Allowed);
    let Some(default_env) = policy.policy.default_environment.filter(|_| still_retired) else {
        return Ok(Some(RestoreCommitOutcome::PolicyUnretired));
    };
    pplx_space_runtime_environment_catalog_store::hold_certified_edges_shared(&mut *tx)
        .await
        .map_err(|error| db_error("lock certified runtime environment edges", &error))?;
    let certified = pplx_space_runtime_environment_catalog_store::upgrade_edges_certified(
        &mut *tx,
        &[(environment, default_env)],
    )
    .await
    .map_err(|error| db_error("verify certified upgrade edge for restore drop", &error))?;
    if certified.first().copied() != Some(true) {
        return Ok(Some(RestoreCommitOutcome::UncertifiedDefault {
            from: environment,
            to: default_env,
        }));
    }
    Ok(None)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RestoreCommitOutcome {
    /// Policy unretired the source environment before commit while the row
    /// stayed on the same full pin under our restore lease; any newly staged
    /// prefix remains un-orphaned so a later drop on the same pin can reuse it
    /// and `expire_abandoned_staged_locations` reaps it if the pin later moves.
    PolicyUnretired,
    /// Policy kept `from` memory-retired while `default_environment` moved to
    /// an uncertified target or the `from -> to` edge was withdrawn mid-copy.
    UncertifiedDefault {
        from: EnvironmentReference,
        to: EnvironmentReference,
    },
    Inner(CommitOutcome),
}

#[tonic::async_trait]
impl pplx_space_substrate::runtime_upgrade::RestoreMemoryDrop for MemoryDrop {
    async fn drop_for_restore(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
        retiring_environment: Option<EnvironmentReference>,
    ) -> Result<
        pplx_space_substrate::runtime_upgrade::RestoreMemoryDropOutcome,
        pplx_space_substrate::SubstrateError,
    > {
        use axum::http::StatusCode;
        use pplx_space_substrate::SubstrateError;
        use pplx_space_substrate::runtime_upgrade::RestoreMemoryDropOutcome;
        match self
            .drop_for_restore(db, sandbox_id, restore_lease_token, retiring_environment)
            .await
        {
            Ok(MemoryDropOutcome::Dropped(_)) => Ok(RestoreMemoryDropOutcome::Dropped),
            Ok(MemoryDropOutcome::AlreadyDropped) => Ok(RestoreMemoryDropOutcome::AlreadyDropped),
            Ok(MemoryDropOutcome::NotEligible(ineligible)) => {
                Ok(RestoreMemoryDropOutcome::NotEligible {
                    reason: ineligible.reason(),
                    retryable: ineligible.is_retryable_for_restore(),
                })
            }
            Err(error) if error.is_lock_contention() => Err(SubstrateError::LockContention {
                message: error.to_string(),
            }),
            Err(error) => Err(match error.status() {
                StatusCode::SERVICE_UNAVAILABLE => SubstrateError::Timeout {
                    message: error.to_string(),
                    phase: None,
                },
                StatusCode::PRECONDITION_FAILED => SubstrateError::FailedPrecondition {
                    message: error.to_string(),
                },
                StatusCode::CONFLICT => SubstrateError::Conflict {
                    message: error.to_string(),
                },
                StatusCode::NOT_FOUND => SubstrateError::NotFound {
                    message: error.to_string(),
                },
                _ => SubstrateError::Failed {
                    message: error.to_string(),
                },
            }),
        }
    }
}
