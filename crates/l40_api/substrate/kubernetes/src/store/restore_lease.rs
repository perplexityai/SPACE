//! User restore lease: beginning, observing, and releasing restore ownership,
//! rollback reverts, and preparing a sandbox for wake.

use super::restore_dispatch_fence::UnsentRestore;
use super::*;
use pplx_space_sandbox_store::restore_lease;

/// The retryable 503 a restore, wake or start of a `suspended` row gets once
/// its memory was dropped (`pplx_space_sandbox_store::memory_drop`). Its disk
/// artifact is durable, but no restore path boots a disk artifact into a
/// sandbox from `suspended` yet. Retryable, so a wake in flight completes once
/// a release that can is deployed. Unphased: no readiness wait ran.
pub(crate) fn memory_dropped_restore_pending() -> SubstrateError {
    SubstrateError::Timeout {
        message: "cannot restore suspended sandbox yet: its memory was dropped, its disk is \
                  durable, and restoring a disk-only suspended sandbox is not supported yet"
            .to_string(),
        phase: None,
    }
}

const MEMORY_DROP_IN_PROGRESS_MSG: &str =
    "cannot restore suspended sandbox yet: a memory drop of it is in progress";

/// A memory drop holds the row sealed while it copies the disk. Retryable:
/// the drop commits, gives up or its seal lapses within a minute.
pub(crate) fn memory_drop_in_progress() -> SubstrateError {
    SubstrateError::Timeout {
        message: MEMORY_DROP_IN_PROGRESS_MSG.to_string(),
        phase: None,
    }
}

pub(crate) fn is_memory_drop_in_progress(err: &SubstrateError) -> bool {
    matches!(
        err,
        SubstrateError::Timeout { message, phase: None } if message == MEMORY_DROP_IN_PROGRESS_MSG
    )
}

#[derive(Debug, Clone)]
pub(crate) struct RestoreOwnershipSnapshotView {
    pub(crate) lifecycle: SandboxLifecycle,
    pub(crate) marker: Option<String>,
    pub(crate) memory_dropped: bool,
    pub(crate) memory_drop_sealed: bool,
    pub(crate) ownership_remaining_secs: f64,
    pub(crate) execution_remaining_secs: f64,
}

impl K8sStore {
    /// Post-CAS-loss snapshot of the restore gate. Fresh execution work keeps
    /// ownership live after the original lease deadline so an already-issued
    /// Kubernetes or worker request cannot overlap a replacement owner.
    pub(crate) async fn fetch_restore_ownership_snapshot_view(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<RestoreOwnershipSnapshotView, SubstrateError> {
        let restore_lease::RestoreOwnershipSnapshot {
            lifecycle,
            evacuation_restore_target: marker,
            memory_dropped,
            memory_drop_sealed,
            lease_remaining_secs,
            execution_remaining_secs,
        } = restore_lease::restore_ownership_snapshot(
            &self.pool,
            sandbox_id,
            super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        )
        .await
        .db_context("failed to query sandbox restore ownership")?
        .ok_or_else(|| SubstrateError::NotFound {
            message: format!("sandbox {sandbox_id} not found"),
        })?;
        let lifecycle =
            lifecycle
                .parse::<SandboxLifecycle>()
                .map_err(|err| SubstrateError::Failed {
                    message: format!("failed to parse sandbox restore lifecycle: {err}"),
                })?;
        let ownership_remaining_secs = if lifecycle == SandboxLifecycle::Restoring {
            lease_remaining_secs.max(execution_remaining_secs)
        } else {
            lease_remaining_secs
        };
        Ok(RestoreOwnershipSnapshotView {
            lifecycle,
            marker,
            memory_dropped,
            memory_drop_sealed,
            ownership_remaining_secs,
            execution_remaining_secs,
        })
    }

    pub(crate) async fn fetch_restore_ownership_snapshot(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(SandboxLifecycle, Option<String>, f64), SubstrateError> {
        let snap = self
            .fetch_restore_ownership_snapshot_view(sandbox_id)
            .await?;
        Ok((snap.lifecycle, snap.marker, snap.ownership_remaining_secs))
    }

    /// Whether a user restore claim, checking the implicit-wake policy of
    /// `implicit_wake_activity` as that claim would, would take the row fresh
    /// from `suspended` right now; see
    /// [`restore_lease::user_restore_claimable_from_suspended`].
    pub(crate) async fn user_restore_claimable_from_suspended(
        &self,
        sandbox_id: SandboxId,
        implicit_wake_activity: Option<pplx_space_substrate::ExecutionActivityKind>,
    ) -> Result<bool, SubstrateError> {
        restore_lease::user_restore_claimable_from_suspended(
            &self.pool,
            sandbox_id,
            super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
            implicit_wake_activity.map(implicit_wake_policy_check),
        )
        .await
        .db_context("failed to read sandbox restore claimability")
    }

    pub(super) fn restore_ownership_collision(
        sandbox_id: SandboxId,
        ownership_remaining_secs: f64,
    ) -> SubstrateError {
        SubstrateError::restore_in_flight_with_lease(
            format!(
                "sandbox restore is already in flight for sandbox {sandbox_id}; \
                 retry the same sandbox after its current ownership window expires"
            ),
            Duration::from_secs_f64(ownership_remaining_secs),
        )
    }

    /// Observe the outcome of a user restore whose lease another request
    /// holds. One snapshot query so the lifecycle, lease, marker, and active
    /// execution routability are read consistently.
    pub(crate) async fn observe_user_restore(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<UserRestoreObservation, SubstrateError> {
        self.observe_user_restores(&[sandbox_id])
            .await?
            .remove(&sandbox_id)
            .ok_or_else(|| SubstrateError::NotFound {
                message: format!("sandbox {sandbox_id} not found"),
            })
    }

    /// Observe all locally-joined user restores in one database round trip.
    /// The API process owns one polling loop which supplies this complete set;
    /// request futures subscribe to its per-sandbox watch channels instead of
    /// issuing independent queries while a restore is in flight.
    pub(crate) async fn observe_user_restores(
        &self,
        sandbox_ids: &[SandboxId],
    ) -> Result<HashMap<SandboxId, UserRestoreObservation>, SubstrateError> {
        if sandbox_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let row = restore_lease::observe_user_restores(
            &self.pool,
            sandbox_ids,
            super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        )
        .await
        .db_context("failed to batch-observe user restores")?;

        row.into_iter()
            .map(
                |restore_lease::UserRestoreObservationRow {
                     sandbox_id,
                     lifecycle,
                     evacuation_restore_target: marker,
                     memory_dropped,
                     lease_remaining_secs,
                     execution_remaining_secs,
                     generation,
                     execution_state: state,
                     pod_name,
                     pod_ip,
                 }| {
                    let lifecycle = lifecycle.parse::<SandboxLifecycle>().map_err(|err| {
                        SubstrateError::Failed {
                            message: format!(
                                "failed to parse user restore lifecycle for {sandbox_id}: {err}"
                            ),
                        }
                    })?;
                    let ownership_remaining_secs = if lifecycle == SandboxLifecycle::Restoring {
                        lease_remaining_secs.max(execution_remaining_secs)
                    } else {
                        lease_remaining_secs
                    };
                    let observation = if lifecycle == SandboxLifecycle::Started {
                        match (generation, state, pod_name, pod_ip) {
                            (Some(generation), Some(state), Some(pod_name), Some(pod_ip))
                                if state.parse::<ActiveExecutionState>().map_err(|err| {
                                    SubstrateError::Failed {
                                        message: format!(
                                            "failed to parse user restore execution state for \
                                             {sandbox_id}: {err}"
                                        ),
                                    }
                                })? == ActiveExecutionState::Running =>
                            {
                                UserRestoreObservation::Routable {
                                    generation,
                                    pod_name,
                                    pod_ip,
                                }
                            }
                            _ => UserRestoreObservation::StartedUnroutable,
                        }
                    } else if memory_dropped {
                        UserRestoreObservation::MemoryDropped
                    } else if matches!(
                        lifecycle,
                        SandboxLifecycle::Suspended | SandboxLifecycle::Restoring
                    ) && marker.is_none()
                        && ownership_remaining_secs > 0.0
                    {
                        UserRestoreObservation::InFlight {
                            lease_remaining: Duration::from_secs_f64(ownership_remaining_secs),
                            memory_drop_sealed: lifecycle == SandboxLifecycle::Suspended,
                        }
                    } else {
                        UserRestoreObservation::Claimable
                    };
                    Ok((sandbox_id, observation))
                },
            )
            .collect()
    }

    /// Revert a failed fresh restore claim from `restoring` to `suspended`.
    ///
    /// The revert is the one writer that knows the restore was abandoned, so
    /// it records that on the execution the claim created: in the same
    /// transaction, that execution is retired as `replaced` and the row is
    /// unplaced. A pod the claim materialized then belongs to no active
    /// execution, so no later restore adopts it (a new claim allocates a newer
    /// generation, whose lingering-pod sweep deletes this one), and a backup
    /// its runtime captures registers against a retired generation. Left
    /// active instead, the execution keeps a same-generation pod adoptable on
    /// a `suspended` row that no reconciler revisits, and that row looks like
    /// one whose pod holds the only copy of the sandbox's state.
    ///
    /// The retirement needs the suspended-revert proof: restore selection on
    /// the reverted row must still choose a ready, durably stored pre-restore
    /// source, the state the sandbox had when it was suspended. The retired
    /// runtime served no user request: the access, runtime-client, ingress
    /// and data-plane route paths never dial a `restoring` sandbox's pod, but
    /// join its restore or fail retryably, once every routing replica runs
    /// them; until then retirement stays disabled. Without the proof, or when the
    /// active execution can't be shown
    /// to be this claim's (one that predates the claim was reused, not
    /// created by it), only the lifecycle reverts and the execution is left as
    /// it was.
    ///
    /// `restore_lease_token` binds the revert to the claim that owns the row:
    /// a rollback delayed past the lease TTL must not flip a retry that holds
    /// a newer token back to `suspended` (the lease-clear trigger would also
    /// drop that retry's lease). `None` is the tokenless evacuation claim.
    /// Either way the row must still be `restoring`; a row another writer
    /// moved on, including one a node converged to `started`, is left alone.
    ///
    /// `activation_attempt` is the attempt and generation this claim was
    /// assigned, if it got that far. The execution is retired only if it
    /// still carries them, because a redrive of the same `restoring` row
    /// reuses the execution under a new attempt. A claim with no attempt is
    /// identified by its lease token alone, so a tokenless one retires
    /// nothing: a delayed evacuation rollback can't tell its execution from a
    /// later evacuation redrive's.
    ///
    /// With `retirement` disabled, only the lifecycle reverts, whatever the
    /// proof says: the execution, placement and placement clock stay as the
    /// restore left them (see [`AbandonedRestoreRetirement`]).
    ///
    /// Whenever the execution stays active, a dispatch fence the claim still
    /// holds on it, proof that it sent no Wake, expires in the same
    /// transaction, so the next user claim takes the row over and adopts the
    /// execution instead of waiting out its execution-age window (see
    /// `pplx_space_sandbox_store::restore_dispatch_fence`).
    pub(crate) async fn revert_restore_claim_to_suspended(
        &self,
        sandbox_id: SandboxId,
        restore_lease_token: Option<Uuid>,
        activation_attempt: Option<(SandboxActivationAttemptId, i64)>,
        retirement: pplx_space_substrate::AbandonedRestoreRetirement,
    ) -> Result<RestoreClaimRevert, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start restore revert transaction")?;
        // Lock first, in its own statement: a later statement in this
        // transaction then reads the snapshots and executions as of after the
        // lock, so a writer that committed while this waited is seen.
        let locked = pplx_space_sandbox_store::restore_lease::lock_restore_claim(
            &mut tx,
            sandbox_id,
            restore_lease_token,
        )
        .await
        .db_context("failed to lock sandbox for restore revert")?;
        if !locked {
            tx.commit()
                .await
                .db_context("failed to commit restore revert transaction")?;
            return Ok(RestoreClaimRevert::NotReverted);
        }

        // Under the row lock no other claim can replace the execution, so the
        // claimed execution the evidence names is the one this claim created
        // (see `restore_revert_evidence`). When reverting to `suspended` would
        // forfeit the pre-claim source window to a post-claim snapshot, keep
        // `lifecycle = 'restoring'` with the lease cleared and evaluate
        // execution retirement against the `restoring` retry proof instead.
        let pplx_space_sandbox_store::restore_lease::RestoreRevertEvidence {
            claimed_generation,
            claimed_pod_name: claimed_pod,
            any_active_execution: any_active,
            source_proven,
            forfeits_window,
            forfeits_window_retaining_placement,
            retry_source_proven,
        } = pplx_space_sandbox_store::restore_lease::restore_revert_evidence(
            &mut tx,
            sandbox_id,
            restore_lease_token,
            activation_attempt,
        )
        .await
        .db_context("failed to read restore revert evidence")?;

        let retire =
            (source_proven || (forfeits_window && retry_source_proven)) && retirement.is_enabled();
        let outcome = match (claimed_generation.zip(claimed_pod), retire) {
            (Some((generation, pod_name)), true) => {
                if !self
                    .finish_active_execution_generation_in(
                        &mut tx, sandbox_id, generation, "replaced",
                    )
                    .await?
                {
                    // Not expected under the row lock; fail closed rather
                    // than revert a row whose execution this claim can't
                    // retire.
                    tx.rollback()
                        .await
                        .db_context("failed to roll back restore revert transaction")?;
                    return Ok(RestoreClaimRevert::NotReverted);
                }
                // `target_node_id` and the artifact marker name the wake
                // source and stay; the lifecycle triggers keep the marker on
                // `suspended`. `placement_changed_at` is cleared, as the
                // markerless restoring recovery
                // (`pplx_space_sandbox_store::pod_tracking`) does for its
                // rows: a
                // restore whose pod bound moved it past the proven
                // pre-restore source, and both the suspended selector and
                // `durably_restorable` take a markerless snapshot only when
                // it is newer than the last placement.
                restore_lease::revert_restore_claim_retiring_placement_preserving_window(
                    &mut tx,
                    sandbox_id,
                    forfeits_window,
                )
                .await
                .db_context("failed to revert sandbox lifecycle to suspended")?;
                RestoreClaimRevert::ExecutionRetired { pod_name }
            }
            (None, true) if !any_active => {
                // Proven, and no execution at all: the same placement-clock
                // clear as above. An execution the claim reused rather than
                // created keeps the clock, since nothing proves its pod
                // holds no state of its own.
                restore_lease::revert_restore_claim_clearing_placement_clock_preserving_window(
                    &mut tx,
                    sandbox_id,
                    forfeits_window,
                )
                .await
                .db_context("failed to revert sandbox lifecycle to suspended")?;
                RestoreClaimRevert::LifecycleOnly
            }
            (claimed, _) => {
                let rotated_token =
                    restore_lease::revert_restore_claim_lifecycle_preserving_window(
                        &mut tx,
                        sandbox_id,
                        forfeits_window_retaining_placement,
                    )
                    .await
                    .db_context("failed to revert sandbox lifecycle to suspended")?;
                // An execution left active holds the row behind the user
                // claim's execution-age guard for its whole window, although
                // this claim sent no Wake. Releasing the claim's fence on it
                // lets a re-drive take the row over instead; with no such
                // fence this matches nothing.
                if let Some(restore_lease_token) = restore_lease_token {
                    self.release_reverted_user_restore_fence_in(
                        &mut tx,
                        sandbox_id,
                        restore_lease_token,
                        rotated_token,
                    )
                    .await?;
                }
                if claimed.is_some() || any_active {
                    RestoreClaimRevert::ExecutionLeftActive
                } else {
                    RestoreClaimRevert::LifecycleOnly
                }
            }
        };
        tx.commit()
            .await
            .db_context("failed to commit restore revert transaction")?;
        Ok(outcome)
    }

    pub(crate) async fn begin_restore_lifecycle(
        &self,
        sandbox_id: SandboxId,
        require_evacuation_marker: bool,
    ) -> Result<RestoreClaim, SubstrateError> {
        self.begin_restore_lifecycle_for(sandbox_id, require_evacuation_marker, None, None)
            .await
    }

    /// The evacuation claim for a caller that has already fixed the lifecycle
    /// it restores to. Only a `Stopped` target may take the stopped arm: a
    /// caller holding a stale `Started`/`Paused` target from before the row
    /// became a stopped evacuation would otherwise claim it and restore it
    /// toward a lifecycle the user no longer has, and a failure would leave it
    /// `restoring`, since that claim is never rolled back.
    pub(crate) async fn begin_evacuation_restore_lifecycle(
        &self,
        sandbox_id: SandboxId,
        target: SandboxLifecycle,
    ) -> Result<RestoreClaim, SubstrateError> {
        self.begin_restore_lifecycle_for(sandbox_id, true, Some(target), None)
            .await
    }

    async fn begin_restore_lifecycle_for(
        &self,
        sandbox_id: SandboxId,
        require_evacuation_marker: bool,
        evacuation_target: Option<SandboxLifecycle>,
        policy_check: Option<restore_lease::ImplicitWakePolicyCheck>,
    ) -> Result<RestoreClaim, SubstrateError> {
        // `require_evacuation_marker` makes the restore claim atomic on the
        // node-drain `evacuation_restore_target` marker. The cluster-
        // controller's deferred cohort restore passes `true`: between listing
        // a restore-pending sandbox and this claim, a concurrent user restore
        // (allowed once the snapshot is portable) can clear the marker.
        // Folding the marker into the claim statement means the drain restore
        // loses the CAS in that race instead of restoring a sandbox the user
        // took over. The user restore path passes `false` — it must restore
        // regardless of the marker, and it is what clears it.
        //
        // Both claims accept an already-`restoring` row, but on different
        // conditions. The evacuation claim accepts a `restoring` row with the
        // marker still set — crash recovery after the controller dies between
        // this claim and finalize. The user claim accepts a markerless
        // `restoring` row only when no live restore lease exists: an expired
        // lease means a prior user attempt timed out and retry may re-drive,
        // while an unexpired lease means a restore is still active and must be
        // reported as retryable rather than driven twice. A `restoring` row
        // that still carries the marker is a drain restore in flight, and the
        // user path must NOT grab it. (A `suspended` row with a marker is still
        // a clean user takeover: the user wins `suspended → restoring`, clears
        // the marker, and the drain's marker-required claim then loses.)
        //
        // The evacuation claim also takes a released stopped evacuation:
        // marker `'stopped'` and no `active_node_id`, for a `Stopped` target
        // only ($5; see `begin_evacuation_restore_lifecycle`). A markerless
        // `stopped` sandbox is user-owned, and one still on its node would get
        // two homes. It claims to `restoring` like the suspend path; see
        // `RestoreClaim::FreshFromStopped`.
        let restore_claim = if require_evacuation_marker {
            restore_lease::claim_evacuation_restore_checked(
                &self.pool,
                sandbox_id,
                recovery_lease_ttl_secs(),
                super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
                evacuation_target,
            )
            .await
        } else {
            restore_lease::claim_user_restore_checked_with_policy(
                &self.pool,
                sandbox_id,
                recovery_lease_ttl_secs(),
                Uuid::now_v7(),
                super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
                evacuation_target,
                policy_check,
            )
            .await
        }
        .map_err(|error| restore_claim_error("failed to begin sandbox restore", error))?;
        // An owner that died before sending its Wake, or rolled its claim back
        // to `suspended` before it, leaves the guards above closed for their
        // whole window; its expired dispatch fence lets the user claim take
        // the restore over.
        let restore_claim = match restore_claim {
            None if !require_evacuation_marker => {
                self.take_over_unsent_user_restore(
                    sandbox_id,
                    UnsentRestore::RestoringOrReverted,
                    policy_check,
                )
                .await?
            }
            restore_claim => restore_claim,
        };

        let Some(restore_claim) = restore_claim else {
            // Single atomic snapshot of lifecycle, marker, disk pin, seal, and
            // ownership remainders.
            let RestoreOwnershipSnapshotView {
                lifecycle,
                marker,
                memory_dropped,
                memory_drop_sealed,
                ownership_remaining_secs,
                execution_remaining_secs,
            } = self
                .fetch_restore_ownership_snapshot_view(sandbox_id)
                .await?;
            // When the marker was required and the row is still in the
            // suspend/restore window without it, the CAS lost to a concurrent
            // user restore that cleared the marker — surface that distinctly so
            // the drain re-drive defers rather than recording a failure.
            if require_evacuation_marker
                && marker.is_none()
                && matches!(
                    lifecycle,
                    SandboxLifecycle::Suspended | SandboxLifecycle::Restoring
                )
            {
                return Err(SubstrateError::EvacuationClaimLost {
                    message: format!(
                        "evacuation restore claim lost for sandbox {sandbox_id}: \
                         evacuation_restore_target cleared (user restore took over)"
                    ),
                });
            }
            // Three of a `stopped` row's misses are deferrals, not restore
            // failures, and report `EvacuationClaimLost`: its marker is gone, it
            // carries the `'stopped'` marker but the caller's target isn't
            // `Stopped`, or the teardown hasn't released its node. A row with any
            // other marker falls through to `Conflict` below.
            if require_evacuation_marker && lifecycle == SandboxLifecycle::Stopped {
                let reason = match marker.as_deref() {
                    None => Some("evacuation_restore_target cleared while stopped"),
                    Some("stopped") => {
                        Some("its stopped evacuation is not claimable by this attempt")
                    }
                    Some(_) => None,
                };
                if let Some(reason) = reason {
                    return Err(SubstrateError::EvacuationClaimLost {
                        message: format!(
                            "evacuation restore claim unavailable for sandbox {sandbox_id}: \
                             {reason}"
                        ),
                    });
                }
            }
            if memory_dropped {
                return Err(memory_dropped_restore_pending());
            }
            if memory_drop_sealed {
                return Err(memory_drop_in_progress());
            }
            if !require_evacuation_marker
                && marker.is_none()
                && ownership_remaining_secs > 0.0
                && matches!(
                    lifecycle,
                    SandboxLifecycle::Suspended | SandboxLifecycle::Restoring
                )
            {
                return Err(Self::restore_ownership_collision(
                    sandbox_id,
                    ownership_remaining_secs,
                ));
            }
            // Without a live execution fence, a `suspended` row missed the CAS on a
            // clearing drop seal; with a live fence, keep `Conflict` for `ConflictRedrive`.
            if !require_evacuation_marker
                && lifecycle == SandboxLifecycle::Suspended
                && execution_remaining_secs <= 0.0
            {
                return Err(SubstrateError::restore_in_flight(format!(
                    "sandbox {sandbox_id} became claimable while checking its restore lease"
                )));
            }
            return Err(SubstrateError::Conflict {
                message: format!("sandbox cannot be restored while lifecycle is {lifecycle}"),
            });
        };

        match restore_claim.lifecycle.trim().to_ascii_lowercase().as_str() {
            "suspended" => Ok(RestoreClaim::FreshFromSuspended {
                restore_lease_token: restore_claim.restore_lease_token,
            }),
            "stopped" => Ok(RestoreClaim::FreshFromStopped),
            "restoring" => Ok(RestoreClaim::RedroveRestoring {
                restore_lease_token: restore_claim.restore_lease_token,
            }),
            lifecycle => Err(SubstrateError::Failed {
                message: format!("restore claim returned unexpected lifecycle {lifecycle}"),
            }),
        }
    }

    pub(crate) async fn claim_markerless_restoring_restore_lease(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RestoreClaim>, SubstrateError> {
        self.claim_markerless_restoring_restore_lease_with_policy(sandbox_id, None)
            .await
    }

    pub(crate) async fn claim_markerless_restoring_restore_lease_with_policy(
        &self,
        sandbox_id: SandboxId,
        policy_check: Option<restore_lease::ImplicitWakePolicyCheck>,
    ) -> Result<Option<RestoreClaim>, SubstrateError> {
        let restore_claim = restore_lease::claim_markerless_restoring_lease_with_policy(
            &self.pool,
            sandbox_id,
            recovery_lease_ttl_secs(),
            Uuid::now_v7(),
            super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
            policy_check,
        )
        .await
        .map_err(|error| {
            restore_claim_error("failed to claim restoring sandbox restore lease", error)
        })?;
        let restore_claim = match restore_claim {
            None => {
                self.take_over_unsent_user_restore(
                    sandbox_id,
                    UnsentRestore::Restoring,
                    policy_check,
                )
                .await?
            }
            restore_claim => restore_claim,
        };

        if let Some(restore_claim) = restore_claim {
            return match restore_claim.lifecycle.trim().to_ascii_lowercase().as_str() {
                "restoring" => Ok(Some(RestoreClaim::RedroveRestoring {
                    restore_lease_token: restore_claim.restore_lease_token,
                })),
                lifecycle => Err(SubstrateError::Failed {
                    message: format!(
                        "restore lease claim returned unexpected lifecycle {lifecycle}"
                    ),
                }),
            };
        }

        let (lifecycle, marker, ownership_remaining_secs) =
            self.fetch_restore_ownership_snapshot(sandbox_id).await?;

        if lifecycle == SandboxLifecycle::Restoring
            && marker.is_none()
            && ownership_remaining_secs > 0.0
        {
            return Err(Self::restore_ownership_collision(
                sandbox_id,
                ownership_remaining_secs,
            ));
        }

        if lifecycle == SandboxLifecycle::Restoring && marker.is_some() {
            return Ok(None);
        }

        Err(SubstrateError::Conflict {
            message: format!(
                "sandbox {sandbox_id} changed lifecycle while claiming its restore lease"
            ),
        })
    }

    /// Commit `restoring -> started` for the restore this caller owns, once
    /// its wake has succeeded. Returns whether the row moved.
    ///
    /// This is the cancelled-wake redrive's fenced completion CAS
    /// (`pplx_space_sandbox_store::wake::complete_redriven_wake`): the row
    /// must still be `restoring` with a routable active execution behind it.
    /// Where the redrive waits for the lease to expire, so that no live
    /// attempt is overridden, this requires the lease to be the caller's own:
    /// the owner is that live attempt. A row a rollback, the sweeper, a
    /// suspend or a delete has moved on matches nothing (leaving `restoring`
    /// also clears the token, through the `sandboxes_clear_restore_lease`
    /// trigger), and once it is `started` neither the API rollback nor the
    /// sweeper's revert (both `restoring`-guarded) can move it back.
    ///
    /// Without this, a Kubernetes restore driven from an access path, which
    /// runs no lifecycle-controller completion, stays `restoring` until the
    /// node's published state converges it, and a user request may not dial
    /// it until then.
    pub(crate) async fn complete_owned_user_restore(
        &self,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
    ) -> Result<bool, SubstrateError> {
        restore_lease::complete_owned_user_restore(&self.pool, sandbox_id, restore_lease_token)
            .await
            .db_context("failed to complete owned sandbox restore")
    }

    pub(crate) async fn is_memory_dropped_disk_pin(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::memory_drop::pinned_to_disk(&self.pool, sandbox_id)
            .await
            .db_context("failed to check whether sandbox restore source is pinned to a disk")
    }

    pub(crate) async fn park_unplaced_restore_as_suspended(
        &self,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start transaction to park unplaced restore as suspended")?;
        let parked =
            pplx_space_sandbox_store::memory_drop::restore::park_unplaced_restore_as_suspended(
                &mut tx,
                sandbox_id,
                restore_lease_token,
            )
            .await
            .db_context("failed to park unplaced restore as suspended")?;
        tx.commit()
            .await
            .db_context("failed to commit transaction to park unplaced restore as suspended")?;
        Ok(parked)
    }

    pub(crate) async fn release_user_restore_lease(
        &self,
        sandbox_id: SandboxId,
        restore_lease_token: Uuid,
    ) -> Result<(), SubstrateError> {
        // Expire ownership so a clean pre-work failure can retry immediately,
        // but retain the paired token and attempt clock at NOW(). The transient
        // sweeper requires a full quiet window after that clock before changing
        // `restoring`, while the next retry atomically replaces the stale pair.
        restore_lease::release_user_restore_lease(&self.pool, sandbox_id, restore_lease_token)
            .await
            .db_context("failed to release sandbox restore lease")
    }

    #[cfg(test)]
    pub(crate) async fn prepare_wake_sandbox(
        &self,
        sandbox: &Sandbox,
        sandbox_id: SandboxId,
        preclaimed_restore_claim: Option<RestoreClaim>,
    ) -> Result<PreparedWakeSandbox, SubstrateError> {
        self.prepare_wake_sandbox_with_policy(sandbox, sandbox_id, preclaimed_restore_claim, None)
            .await
    }

    pub(crate) async fn prepare_wake_sandbox_with_policy(
        &self,
        sandbox: &Sandbox,
        sandbox_id: SandboxId,
        preclaimed_restore_claim: Option<RestoreClaim>,
        implicit_wake_activity: Option<pplx_space_substrate::ExecutionActivityKind>,
    ) -> Result<PreparedWakeSandbox, SubstrateError> {
        let policy_check = implicit_wake_activity.map(implicit_wake_policy_check);
        if super::super::is_suspended_lifecycle(&sandbox.lifecycle) {
            // Reached only by the user wake entry (the evacuation restore
            // already flipped the row to `restoring` before this point), so
            // the marker is not required for this claim.
            let restore_claim = match preclaimed_restore_claim {
                Some(restore_claim) => restore_claim,
                None => {
                    self.begin_restore_lifecycle_for(sandbox_id, false, None, policy_check)
                        .await?
                }
            };
            return Ok(PreparedWakeSandbox {
                sandbox: self.require_sandbox(sandbox_id).await?,
                restore_started: true,
                restore_claim: Some(restore_claim),
                from_restore_lifecycle: true,
            });
        }

        if sandbox.lifecycle.trim().eq_ignore_ascii_case("restoring") {
            // Markerless user restores must acquire the lease before a retry
            // can re-drive. A suspended evacuation's marker keeps the
            // preexisting bounded takeover behavior, with the marker owner
            // still in control; a stopped re-placement's refuses the wake.
            let (restore_claim, acquired_locally) = match preclaimed_restore_claim {
                Some(restore_claim) => (Some(restore_claim), false),
                None => {
                    let restore_claim = self
                        .claim_markerless_restoring_restore_lease_with_policy(
                            sandbox_id,
                            policy_check,
                        )
                        .await?;
                    if restore_claim.is_none() {
                        self.refuse_user_wake_of_stopped_re_placement(sandbox_id)
                            .await?;
                    }
                    (restore_claim, true)
                }
            };
            let sandbox = match self.require_sandbox(sandbox_id).await {
                Ok(sandbox) => sandbox,
                Err(error) => {
                    if acquired_locally
                        && let Some(RestoreClaim::RedroveRestoring {
                            restore_lease_token: Some(token),
                        }) = restore_claim
                        && let Err(release_error) =
                            self.release_user_restore_lease(sandbox_id, token).await
                    {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            error = %release_error,
                            "failed to release restoring lease after sandbox reload failure"
                        );
                    }
                    return Err(error);
                }
            };
            return Ok(PreparedWakeSandbox {
                sandbox,
                restore_started: false,
                restore_claim,
                from_restore_lifecycle: true,
            });
        }

        Ok(PreparedWakeSandbox {
            sandbox: sandbox.clone(),
            restore_started: false,
            restore_claim: None,
            from_restore_lifecycle: false,
        })
    }

    /// Refuse a user start or wake of a `restoring` row that a stopped
    /// evacuation's re-placement owns, with the retryable 503
    /// [`stopped_evacuation_pending`](super::stopped_evacuation_pending) that
    /// `stopped_restore_plan` gives the same sandbox before the claim.
    ///
    /// Such a row has no plan a user wake can follow (see
    /// `stopped_restore_plan`'s "A stopped evacuation in flight is refused").
    /// The suspend-restore plan it would otherwise get can resolve its source
    /// node from the newest execution that named one, which can be the drained
    /// node, cordoned and on its way out, and with no storage URI the pod is
    /// pre-bound there. The row stays `restoring` with the marker until the
    /// drain settles it, including the whole backoff after a failed attempt.
    ///
    /// Only the `'stopped'` marker refuses. A `restoring` row with another
    /// marker is a suspended evacuation, whose snapshot a user wake can
    /// restore from, and it keeps its takeover path. The marker comes from the
    /// row, not the caller's `Sandbox`, which may predate the missed claim.
    async fn refuse_user_wake_of_stopped_re_placement(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        let (_, marker, _) = self.fetch_restore_ownership_snapshot(sandbox_id).await?;
        if marker.as_deref() == Some("stopped") {
            return Err(super::stopped_evacuation_pending());
        }
        Ok(())
    }
}

/// The policy check a claim runs for an implicit wake of `activity`.
fn implicit_wake_policy_check(
    activity: pplx_space_substrate::ExecutionActivityKind,
) -> restore_lease::ImplicitWakePolicyCheck {
    match activity {
        pplx_space_substrate::ExecutionActivityKind::Access => {
            restore_lease::ImplicitWakePolicyCheck::Access
        }
        pplx_space_substrate::ExecutionActivityKind::Command => {
            restore_lease::ImplicitWakePolicyCheck::Command
        }
    }
}
