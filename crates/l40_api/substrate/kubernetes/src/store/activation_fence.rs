//! Activation attempt fence: assigning, completing, releasing, and abandoning
//! activation attempts, route identity publication, and fence reconciliation.

use super::*;
use pplx_space_sandbox_store::k8s_executions::activation_fence;
use rand::RngExt;
use tokio::time::Instant;

/// The wait before try `tries + 1` of the post-acknowledgement route
/// publication: 50 ms, then 100 ms, each with up to half again of jitter so
/// the writers that collided don't collide again in step.
fn acknowledged_route_publish_backoff(tries: u32) -> Duration {
    let base = Duration::from_millis(50).saturating_mul(1 << (tries - 1).min(4));
    base + base.mul_f64(rand::rng().random_range(0.0..0.5))
}

impl K8sStore {
    pub(crate) async fn begin_activation_execution_row(
        &self,
        sandbox_id: SandboxId,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
        target_state: SandboxTransitionTargetState,
    ) -> Result<SandboxExecutionRow, SubstrateError> {
        let sandbox_uuid = sandbox_id;
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start activation execution transaction")?;
        if !Self::lock_sandbox_not_deleting_in(&mut tx, sandbox_uuid).await? {
            return Err(SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            });
        }
        let claim = self
            .ensure_active_execution_claim_in(
                &mut tx,
                sandbox_id,
                Some((activation_attempt_id, target_state)),
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit activation execution transaction")?;
        record_route_identity_decision(&claim, false);
        Ok(claim.row)
    }

    pub(crate) async fn assign_activation_attempt(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
        target_state: SandboxTransitionTargetState,
    ) -> Result<pplx_space_sandbox_model::SandboxActivationAttemptId, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start activation-attempt transaction")?;
        if !Self::lock_sandbox_not_deleting_in(&mut tx, sandbox_id).await? {
            return Err(SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            });
        }
        let row = self
            .active_execution_row(&mut tx, sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::Conflict {
                message: "execution changed before activation attempt assignment".to_string(),
            })?;
        let route_publication = classify_activation_route_publication(&row, false)?;
        let activation_attempt_id = Self::assign_activation_attempt_in(
            &mut tx,
            sandbox_id,
            generation,
            activation_attempt_id,
            target_state,
            route_publication,
        )
        .await?;
        tx.commit()
            .await
            .db_context("failed to commit activation-attempt transaction")?;
        match route_publication {
            ActivationRoutePublication::InitializeFirst => {
                crate::metrics::sandbox::api::route_identity_decision(
                    RouteIdentityDecisionReason::FirstIdentityInitialized,
                );
            }
            ActivationRoutePublication::AdoptLegacyResident => {
                crate::metrics::sandbox::api::route_identity_decision(
                    RouteIdentityDecisionReason::ExistingExecutionTransition,
                );
            }
            ActivationRoutePublication::PreserveExisting => {}
        }
        Ok(activation_attempt_id)
    }

    /// Publish the route selected by a legacy resident Wake only after the
    /// manager returned the exact typed acknowledgement. This upgrades rows
    /// created before `route_activation_id` existed without recreating the
    /// unsafe publish-before-adopt ordering.
    ///
    /// The node has already activated the sandbox when this runs, so a lost
    /// lock race is retried here, up to `ACKNOWLEDGED_ROUTE_PUBLISH_TRIES`
    /// tries in all, with no try started once its backoff would reach
    /// `deadline` (one that starts before it can still wait out its lock
    /// bound past it), rather than handed back for a client retry that
    /// would send the Wake again. Both statements are
    /// single guarded statements, so trying the pair again is safe: a publish
    /// that already landed matches no row, and the check then finds it. Once
    /// the tries run out, the error is the retryable
    /// [`SubstrateError::LockContention`]; a client retry joins this attempt,
    /// whose lease outlives the request, and sends the same Wake, which the
    /// node acknowledges again without activating anything.
    pub(crate) async fn publish_legacy_route_identity_after_ack(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: SandboxActivationAttemptId,
        expected_pod_uid: &str,
        deadline: Instant,
    ) -> Result<(), SubstrateError> {
        let mut tries = 1;
        let published = loop {
            match self
                .try_publish_legacy_route_identity_after_ack(
                    sandbox_id,
                    generation,
                    activation_attempt_id,
                    expected_pod_uid,
                )
                .await
            {
                // `db_context` makes `LockContention` of exactly the errors
                // `DbError::is_lock_contention` accepts (40001, 40P01,
                // 55P03), and of nothing else.
                Err(SubstrateError::LockContention { message })
                    if tries < super::super::ACKNOWLEDGED_ROUTE_PUBLISH_TRIES =>
                {
                    let backoff = acknowledged_route_publish_backoff(tries);
                    // A try the backoff would start at or after the
                    // deadline is not made.
                    if deadline.saturating_duration_since(Instant::now()) <= backoff {
                        break Err(SubstrateError::LockContention { message });
                    }
                    tokio::time::sleep(backoff).await;
                    tries += 1;
                }
                outcome => break outcome,
            }
        }?;
        if published {
            Ok(())
        } else {
            Err(SubstrateError::Conflict {
                message: "execution changed before acknowledged legacy route publication"
                    .to_string(),
            })
        }
    }

    /// One try of [`Self::publish_legacy_route_identity_after_ack`]: whether
    /// the execution's route is now `activation_attempt_id`, published by
    /// this call or already.
    async fn try_publish_legacy_route_identity_after_ack(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: SandboxActivationAttemptId,
        expected_pod_uid: &str,
    ) -> Result<bool, SubstrateError> {
        let published = activation_fence::publish_acknowledged_legacy_route(
            &self.pool,
            sandbox_id,
            generation,
            activation_attempt_id,
            expected_pod_uid,
        )
        .await
        .db_context("failed to publish acknowledged legacy route identity")?;
        if published == Some(activation_attempt_id.as_uuid()) {
            return Ok(true);
        }
        let current = self
            .acknowledged_route_activation_id(sandbox_id, generation, expected_pod_uid)
            .await?;
        Ok(current == Some(activation_attempt_id.as_uuid()))
    }

    /// The route activation the active execution of `generation` tracking
    /// `pod_uid` has published, read to tell whether an acknowledged route
    /// publication that changed nothing had already landed.
    pub(crate) async fn acknowledged_route_activation_id(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: &str,
    ) -> Result<Option<Uuid>, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::active_route_activation_id(
            &self.pool, sandbox_id, generation, pod_uid,
        )
        .await
        .db_context("failed to verify acknowledged legacy route identity")
    }

    /// Use one database clock to distinguish the execution retired by STOP
    /// from a replacement that booted before its START published completion.
    pub(crate) async fn execution_predates_current_stop(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::predates_current_stop(
            &self.pool, sandbox_id, generation,
        )
        .await
        .db_context("failed to identify execution retired by stop")
    }

    pub(crate) async fn complete_activation_attempt(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) -> Result<bool, SubstrateError> {
        let changed = activation_fence::complete_attempt(
            &self.pool,
            sandbox_id,
            generation,
            activation_attempt_id,
        )
        .await
        .db_context("failed to complete activation attempt")?;
        Ok(changed == 1)
    }

    pub(crate) async fn release_activation_attempt_best_effort(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) {
        if let Err(error) = self
            .complete_activation_attempt(sandbox_id, generation, activation_attempt_id)
            .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                generation,
                %activation_attempt_id,
                %error,
                "deferred activation-attempt release to completion receipt or lease expiry"
            );
        }
    }

    /// Release ownership when this caller proves either that no Wake was
    /// dispatched, that its activation reached command readiness, or, for a
    /// stopped re-placement, that the node confirmed the stopped row it
    /// materialized (nothing is activated, so no receipt will). A completed
    /// activation may already have been stopped again; its exact lease can be
    /// released without changing the newer lifecycle or published route identity.
    /// Potentially dispatched, unfinished work must retain its lease.
    pub(crate) async fn release_finished_activation_attempt_best_effort(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: SandboxActivationAttemptId,
    ) {
        if let Err(error) = activation_fence::release_finished_attempt(
            &self.pool,
            sandbox_id,
            generation,
            activation_attempt_id,
        )
        .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                generation,
                %activation_attempt_id,
                %error,
                "failed to release finished activation; lease expiry will allow recovery"
            );
        }
    }

    /// Give up an activation attempt whose Wake was never dispatched, after
    /// the activation failed.
    ///
    /// Clears the attempt like [`Self::release_finished_activation_attempt_best_effort`],
    /// so the next activation claims the execution at once rather than
    /// joining work nobody is doing, but keeps `activation_attempt_expires_at`
    /// as the time ownership ended: now, or the lease's own expiry if that
    /// already passed. The row may still be in the lifecycle its owner was
    /// moving it out of, say a start that adopted a crashed create's
    /// `creating` row and failed. Nothing else moves such a row on, and the
    /// transient-lifecycle sweeper reads that clock to tell an owner that
    /// gave up from one that may still be running; with the expiry cleared
    /// too, it would leave such a row alone for good while its VM is alive.
    /// The kept expiry stays until the next attempt overwrites it; nothing
    /// but the sweeper reads it without an attempt.
    pub(crate) async fn give_up_activation_attempt_best_effort(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: SandboxActivationAttemptId,
    ) {
        if let Err(error) = activation_fence::give_up_attempt(
            &self.pool,
            sandbox_id,
            generation,
            activation_attempt_id,
        )
        .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                generation,
                %activation_attempt_id,
                %error,
                "failed to give up unfinished activation; lease expiry will allow recovery"
            );
        }
    }

    pub(crate) async fn abandon_activation_attempt_superseded_by_suspend(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) -> Result<bool, SubstrateError> {
        let changed = activation_fence::abandon_attempt_superseded_by_suspend(
            &self.pool,
            sandbox_id,
            generation,
            activation_attempt_id,
        )
        .await
        .db_context("failed to abandon suspend-superseded activation attempt")?;
        Ok(changed == 1)
    }

    pub(crate) async fn abandon_activation_attempt_superseded_by_suspend_best_effort(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) {
        if let Err(error) = self
            .abandon_activation_attempt_superseded_by_suspend(
                sandbox_id,
                generation,
                activation_attempt_id,
            )
            .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                generation,
                %activation_attempt_id,
                %error,
                "failed to abandon suspend-superseded activation attempt"
            );
        }
    }

    pub(super) async fn assign_activation_attempt_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: i64,
        requested_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
        target_state: SandboxTransitionTargetState,
        route_publication: ActivationRoutePublication,
    ) -> Result<pplx_space_sandbox_model::SandboxActivationAttemptId, SubstrateError> {
        let current_attempt = activation_fence::lock_attempt_owner(conn, sandbox_id, generation)
            .await
            .db_context("failed to inspect activation attempt owner")?;
        let Some(activation_fence::AttemptOwner {
            activation_attempt_id: current_attempt_id,
            activation_attempt_target_state: current_target,
            lease_remaining_secs,
            route_activation_id: route_owner,
            runtime_upgrade_operation_id: _,
            runtime_upgrade_target_environment_ref: _,
        }) = current_attempt
        else {
            return Err(SubstrateError::Conflict {
                message: "execution changed before activation attempt assignment".to_string(),
            });
        };
        if let Some(owner_attempt_id) = current_attempt_id
            && lease_remaining_secs > 0.0
        {
            return Err(SubstrateError::ActivationInFlight {
                message: format!(
                    "another activation attempt owns this execution for {}",
                    current_target.as_deref().unwrap_or("an unknown target")
                ),
                lease_remaining: Duration::from_secs_f64(lease_remaining_secs),
                same_target: current_target.as_deref() == Some(target_state.as_str()),
                owner_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
                    owner_attempt_id,
                ),
            });
        }
        if route_publication == ActivationRoutePublication::PreserveExisting
            && route_owner.is_none()
        {
            crate::metrics::sandbox::api::route_identity_decision(
                RouteIdentityDecisionReason::RotationRequiredUnclassified,
            );
            return Err(SubstrateError::Conflict {
                message: "resident execution has no published route identity; refusing activation assignment"
                    .to_string(),
            });
        }

        // A resident route may precede an expired operation owner. Respect
        // both IDs so a delayed request cannot move the current lease backward.
        let allocation_floor = route_owner.into_iter().chain(current_attempt_id).max();
        let activation_attempt_id = match allocation_floor {
            Some(route_owner) => {
                let route_owner =
                    pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(route_owner);
                if requested_attempt_id > route_owner {
                    requested_attempt_id
                } else {
                    pplx_space_sandbox_model::SandboxActivationAttemptId::new_after(route_owner)
                        .ok_or_else(|| SubstrateError::Failed {
                            message: "activation attempt identity space exhausted".to_string(),
                        })?
                }
            }
            None => requested_attempt_id,
        };
        let (assigned, _) = match route_publication {
            ActivationRoutePublication::PreserveExisting => {
                activation_fence::claim_attempt_with_published_route(
                    &mut *conn,
                    sandbox_id,
                    generation,
                    activation_attempt_id,
                    target_state.as_str(),
                    super::super::ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
                )
                .await
            }
            ActivationRoutePublication::InitializeFirst => {
                activation_fence::claim_attempt_initializing_route(
                    &mut *conn,
                    sandbox_id,
                    generation,
                    activation_attempt_id,
                    target_state.as_str(),
                    super::super::ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
                )
                .await
            }
            ActivationRoutePublication::AdoptLegacyResident => {
                activation_fence::claim_attempt_adopting_legacy_route(
                    &mut *conn,
                    sandbox_id,
                    generation,
                    activation_attempt_id,
                    target_state.as_str(),
                    super::super::ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
                )
                .await
            }
        }
        // Classified like every other statement in this file; `db_context`
        // renders the same `"{what}: {err}"` message the hand-rolled mapper did.
        .db_context("failed to assign activation attempt")?
        .ok_or_else(|| SubstrateError::Conflict {
            message: match route_publication {
                ActivationRoutePublication::PreserveExisting => {
                    "execution changed or has no published route before activation assignment"
                }
                ActivationRoutePublication::InitializeFirst => {
                    "execution changed before first route initialization"
                }
                ActivationRoutePublication::AdoptLegacyResident => {
                    "legacy resident execution changed before route adoption"
                }
            }
            .to_string(),
        })?;
        Ok(pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(assigned))
    }

    /// CAS-clear the `command_ready_pending` marker once an access has confirmed
    /// the guest command API is up. Returns whether this call **claimed** the
    /// row — i.e. cleared a marker that was still set on a `started` sandbox.
    ///
    /// The `lifecycle = 'started'` guard makes this lose to the command-ready
    /// reaper: if the reaper flipped the row to `failed` (and its trigger
    /// cleared the marker) between the access's readiness probe and this clear,
    /// the CAS claims nothing and the caller learns the pod is being torn down
    /// rather than handing back a doomed client. Conversely, if the access
    /// clears the marker first, the reaper's own `started + marker` CAS claims
    /// nothing and backs off. A `false` return is either that lost race or a
    /// benign already-cleared-by-another-access — the caller re-reads lifecycle
    /// to tell them apart.
    pub(crate) async fn clear_command_ready_pending(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::wake::clear_command_ready_pending(&self.pool, sandbox_id)
            .await
            .db_context("failed to clear command_ready_pending")
    }

    pub(crate) async fn reconcile_activation_fence(
        &self,
        sandbox_id: SandboxId,
        requested_attempt_id: SandboxActivationAttemptId,
        joined_attempt_id: Option<SandboxActivationAttemptId>,
        target_state: SandboxTransitionTargetState,
    ) -> Result<ReconciledActivationFence, SubstrateError> {
        let execution = self
            .active_execution_status(sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "sandbox has no active Kubernetes execution".to_string(),
            })?;
        let ownership = match (joined_attempt_id, execution.activation_attempt_id) {
            (Some(expected), Some(current)) if expected == current => {
                ActivationFenceOwnership::Joined(current)
            }
            (Some(_), Some(_)) => {
                return Err(SubstrateError::Unavailable {
                    message: "activation owner changed while joining; retry".to_string(),
                });
            }
            (None, Some(current)) if current == requested_attempt_id => {
                ActivationFenceOwnership::Owned(current)
            }
            (None, Some(_)) => {
                return Err(SubstrateError::Unavailable {
                    message: "activation owner changed before runtime work began; retry"
                        .to_string(),
                });
            }
            (_, None)
                if super::super::normalize_lifecycle(&execution.lifecycle)
                    == target_state.as_str()
                    && execution.state == ActiveExecutionState::Running
                    && execution.pod_ip.is_some() =>
            {
                ActivationFenceOwnership::Completed
            }
            (_, None) => {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "activation attempt disappeared before reaching {target_state}; retry"
                    ),
                });
            }
        };
        if execution.route_activation_id.is_some()
            && execution.activation_attempt_id != execution.route_activation_id
        {
            let reason = if super::super::normalize_lifecycle(&execution.lifecycle)
                == target_state.as_str()
                && execution.state == ActiveExecutionState::Running
                && execution.pod_ip.is_some()
            {
                RouteIdentityDecisionReason::ResidentTargetIdentityReused
            } else {
                RouteIdentityDecisionReason::ExistingExecutionTransition
            };
            crate::metrics::sandbox::api::route_identity_decision(reason);
        }
        Ok(ReconciledActivationFence {
            execution,
            ownership,
        })
    }
}
