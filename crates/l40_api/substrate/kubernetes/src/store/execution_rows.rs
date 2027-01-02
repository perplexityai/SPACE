//! `sandbox_k8s_executions` rows: claiming, locking, finishing, and reading the
//! active execution of a sandbox, plus abandoning unmaterialized create claims.

use super::*;
use pplx_space_node_model::NodeDrain;

type SubRes<T> = Result<T, SubstrateError>;
type RedriveOwner = (Option<Uuid>, Option<SandboxActivationAttemptId>);
type AdoptHead = (SandboxId, i64, SandboxLifecycle);
type AdoptIn<'a> = (AdoptHead, RedriveOwner, Option<&'a str>);
type AdoptOut = Option<(time::OffsetDateTime, Option<Option<String>>)>;
type AbandonAt = ((SandboxId, i64), RedriveOwner, Option<time::OffsetDateTime>);

impl K8sStore {
    pub(crate) fn execution_pod_name(sandbox_id: SandboxId, generation: i64) -> String {
        format!(
            "space-sbx-{}-g{}",
            sandbox_id.as_uuid().simple(),
            generation
        )
    }

    /// Record generation 1 of a freshly inserted sandbox as already retired,
    /// so its first execution is allocated generation 2.
    ///
    /// For a cold create under an ID a warm-pool slot reserved: the slot's
    /// pod was built as this ID's generation 1 (`space-sbx-<id>-g1`) and may
    /// still exist while the pool collects it. Generation allocation is
    /// `MAX(generation) + 1` everywhere (create, wake, restore, recovery), so
    /// one retired row moves this execution and every later one past that
    /// pod's name, route identity, and readiness identity. The row is
    /// inactive, so nothing routes to it. A no-op when the sandbox already
    /// has execution rows.
    pub(crate) async fn retire_pool_reserved_generation(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        let pod_name = Self::execution_pod_name(sandbox_id, 1);
        pplx_space_sandbox_store::k8s_executions::claim::retire_pool_reserved_generation(
            &self.pool,
            sandbox_id,
            &pod_name,
            &self.namespace,
        )
        .await
        .db_context("failed to retire the pool-reserved execution generation")?;
        Ok(())
    }

    pub(super) async fn active_execution_row(
        &self,
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<Option<SandboxExecutionRow>, SubstrateError> {
        let what = "failed to query active Kubernetes execution row";
        pplx_space_sandbox_store::k8s_executions::active_execution(
            &mut *conn,
            sandbox_id,
            super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        )
        .await
        .db_context(what)?
        .map(SandboxExecutionRow::try_from)
        .transpose()
        .map_err(|error| error.failed(what))
    }

    pub(super) async fn insert_active_execution_claim_in(
        &self,
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<SandboxExecutionClaim, SubstrateError> {
        let sandbox_uuid = sandbox_id;
        // The minted generation is correct only under the caller's sandbox
        // row lock with the insert below run next in this transaction; see
        // `pplx_space_sandbox_store::k8s_executions::claim::mint_generation`.
        let generation = pplx_space_sandbox_store::k8s_executions::claim::mint_generation(
            &mut *conn,
            sandbox_uuid,
        )
        .await
        .db_context("failed to allocate Kubernetes execution generation")?;
        let pod_name = Self::execution_pod_name(sandbox_uuid, generation);

        let what = "failed to insert Kubernetes execution row";
        let row = pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
            &mut *conn,
            sandbox_uuid,
            generation,
            &pod_name,
            &self.namespace,
        )
        .await
        .db_context(what)?
        .map(SandboxExecutionRow::try_from)
        .transpose()
        .map_err(|error| error.failed(what))?;

        let created = row.is_some();
        let row = match row {
            Some(row) => row,
            None => self
                .active_execution_row(conn, sandbox_uuid)
                .await?
                .ok_or_else(|| SubstrateError::Failed {
                    message: "failed to create active Kubernetes execution row".to_string(),
                })?,
        };

        Ok(SandboxExecutionClaim {
            row,
            created,
            route_publication: None,
        })
    }

    /// Apply the pod metadata update to the (caller-locked) active execution
    /// row. Callers must have taken the row lock first
    /// (`lock_tracked_pod_in`) — the guarded UPDATE alone cannot
    /// distinguish "row already current" from "row retired underneath".
    ///
    /// Stamps `pod_materialized_at` when the row records a pod UID, or held
    /// one before this write replaces or clears it, and never clears a stamp:
    /// the record that a pod ran must outlive the UID. An otherwise unchanged
    /// row is still written when it carries a UID and no stamp, so a row from
    /// before the record gains one; that write leaves `state` and
    /// `updated_at` as they were.
    pub(super) async fn update_active_execution_pod_metadata(
        &self,
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
            conn, sandbox_id, generation, pod_uid, pod_ip,
        )
        .await
        .db_context("failed to persist pod metadata")
    }

    /// Lock the active execution row of `generation` and return its current
    /// state, or `None` when no such row exists. `FOR UPDATE` follows the
    /// update chain to the latest committed row version and re-evaluates the
    /// predicate, so a retirement that commits while we wait on the lock
    /// yields `None` here — unlike a plain read, whose statement-start
    /// snapshot could still show the pre-retirement active version.
    pub(super) async fn lock_active_execution_state_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let state = pplx_space_sandbox_store::k8s_executions::transition::lock_active_state(
            &mut *conn, sandbox_id, generation,
        )
        .await
        .db_context("failed to lock active Kubernetes execution row")?;
        state
            .map(|state| {
                state
                    .parse::<ActiveExecutionState>()
                    .map_err(|err| SubstrateError::Failed {
                        message: format!("failed to parse active execution state: {err}"),
                    })
            })
            .transpose()
    }

    pub(super) async fn update_active_execution_node_name(
        &self,
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
        node_name: &str,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::materialize::record_node_name(
            conn, sandbox_id, node_name,
        )
        .await
        .db_context("failed to persist sandbox pod node name")
    }

    pub(super) async fn finish_active_execution_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        state: &str,
    ) -> Result<(), SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::retire::finish_active(
            &mut *tx, sandbox_id, state,
        )
        .await
        .db_context("failed to finish active Kubernetes execution")?;
        self.invalidate_open_port_exposure_observations_in(tx, sandbox_id)
            .await?;
        Ok(())
    }

    /// An [`ExecutionIdentity`] as SQL binds — the fields the table has a
    /// column for.
    ///
    /// Both guards on this path — the tracking release and the UID backfill —
    /// take their predicate from here rather than each choosing columns, which
    /// is what stops them drifting apart from each other and from
    /// [`ExecutionIdentity::reconcile`]. `resource_version` has no column, so
    /// it is the one field the database cannot enforce; the live-pod half of
    /// the check covers that.
    pub(super) fn identity_binds(
        identity: &ExecutionIdentity,
    ) -> (
        Option<i64>,
        Option<SandboxActivationAttemptId>,
        Option<String>,
        Option<SandboxActivationAttemptId>,
    ) {
        (
            identity.generation,
            identity.activation_attempt_id,
            identity
                .recorded
                .pod_uid()
                .map(|uid| uid.as_str().to_string()),
            identity.recorded.route_activation_id(),
        )
    }

    /// [`Self::finish_active_execution_generation_in`] with the fenced
    /// execution's full identity in the predicate.
    ///
    /// A generation is not by itself a unique execution identity: activation
    /// retries and cross-node redrives reuse one, which is why the attempt-
    /// scoped variant exists at all. So a replacement that took the generation
    /// over after the fenced delete would satisfy a generation-only CAS and be
    /// marked inactive by a teardown that never saw it. Both guards use
    /// `IS NOT DISTINCT FROM` because NULL is a value the caller observed, not
    /// an absence of one — a completed execution's attempt is NULL, and an
    /// unmaterialized pod's UID is too, so treating either as "unconstrained"
    /// would fail open on exactly the states most likely to be replaced.
    pub(super) async fn finish_fenced_execution_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        identity: &ExecutionIdentity,
        state: &str,
    ) -> Result<bool, SubstrateError> {
        let (generation, activation_attempt_id, pod_uid, route_activation_id) =
            Self::identity_binds(identity);
        let finished = pplx_space_sandbox_store::k8s_executions::retire::finish_fenced(
            &mut *tx,
            sandbox_id,
            pplx_space_sandbox_store::k8s_executions::retire::ExecutionFence {
                generation,
                activation_attempt_id,
                pod_uid: pod_uid.as_deref(),
                route_activation_id,
            },
            state,
        )
        .await
        .db_context("failed to finish fenced Kubernetes execution")?;
        if finished {
            self.invalidate_open_port_exposure_observations_in(tx, sandbox_id)
                .await?;
        }
        Ok(finished)
    }

    pub(super) async fn finish_active_execution_generation_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: i64,
        state: &str,
    ) -> Result<bool, SubstrateError> {
        let finished = pplx_space_sandbox_store::k8s_executions::retire::finish_generation(
            &mut *tx, sandbox_id, generation, state,
        )
        .await
        .db_context("failed to finish active Kubernetes execution")?;
        if finished {
            self.invalidate_open_port_exposure_observations_in(tx, sandbox_id)
                .await?;
        }
        Ok(finished)
    }

    pub(super) async fn finish_active_execution_generation_attempt_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
        state: &str,
    ) -> Result<bool, SubstrateError> {
        let finished = pplx_space_sandbox_store::k8s_executions::retire::finish_generation_attempt(
            &mut *tx,
            sandbox_id,
            generation,
            activation_attempt_id,
            state,
        )
        .await
        .db_context("failed to finish activation-fenced Kubernetes execution")?;
        if finished {
            self.invalidate_open_port_exposure_observations_in(tx, sandbox_id)
                .await?;
        }
        Ok(finished)
    }

    async fn invalidate_open_port_exposure_observations_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        pplx_space_sandbox_store::port_exposures::invalidate_open_observations(
            &mut *tx, sandbox_id,
        )
        .await
        .db_context("failed to invalidate sandbox port exposure observations")?;
        Ok(())
    }

    pub(crate) async fn require_sandbox(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Sandbox, SubstrateError> {
        fetch_api_sandbox(&self.pool, sandbox_id)
            .await
            .db_context("failed to load sandbox row")?
            .ok_or_else(|| SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            })
    }

    /// Read only after publishing the execution claim under the sandbox row
    /// lock. A timeout accepted before that claim may have updated the policy
    /// since the activation caller loaded its original sandbox snapshot.
    pub(crate) async fn auto_lifecycle_policy_after_claim(
        &self,
        sandbox_id: SandboxId,
        source_generation: u64,
    ) -> Result<pplx_space_auto_lifecycle::AutoLifecyclePolicy, SubstrateError> {
        let (policy, required) =
            pplx_space_substrate::activation_snapshot(&self.pool, sandbox_id).await?;
        // Check the input revision, not the inherited pod's zero seed.
        if required.is_some_and(|generation| generation != source_generation) {
            return Err(SubstrateError::Unavailable {
                message: "pod network projection superseded".into(),
            });
        }
        Ok(policy)
    }

    pub(crate) async fn prior_state_exists(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::row_reads::prior_state_exists(&self.pool, sandbox_id)
            .await
            .db_context("failed to query sandbox prior state")
    }

    /// Tracked pod names for generations strictly older than `generation`.
    ///
    /// The unfenced teardown deletes *every* recorded pod name, which is how
    /// stale generations get collected — nothing else reliably does, since a
    /// retired sandbox leaves the failed-cleanup scan. A fenced teardown can't
    /// use that list wholesale: on a race it includes a successor's pod, which
    /// the caller never observed. Bounding it below the fenced generation
    /// keeps the collection and excludes the successor by construction.
    pub(crate) async fn tracked_execution_pod_names_before_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<Vec<String>, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::pod_names_before_generation(
            &self.pool, sandbox_id, generation,
        )
        .await
        .db_context("failed to query prior-generation Kubernetes execution pods")
    }

    /// Pod names on *inactive* execution rows.
    ///
    /// No successor can own one: a successor's pod is recorded on the active
    /// row. So this is the set a caller that observed no active execution may
    /// still collect — the orphan left when a create cleanup marked its row
    /// inactive and then failed its Kubernetes delete, which no other pass
    /// retries because they all select active rows.
    pub(crate) async fn inactive_execution_pod_names(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Vec<String>, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::inactive_pod_names(&self.pool, sandbox_id)
            .await
            .db_context("failed to query inactive Kubernetes execution pods")
    }

    /// Return every pod name recorded for the sandbox so sandbox deletion can
    /// issue idempotent deletes for stale generations as well as the active one.
    pub(crate) async fn tracked_execution_pod_names(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Vec<String>, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::pod_names(&self.pool, sandbox_id)
            .await
            .db_context("failed to query Kubernetes execution pods")
    }

    pub(super) async fn lock_sandbox_for_execution_mutation_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        // Multi-row execution mutations lock the sandbox before execution
        // rows so concurrent creation and cleanup cannot cycle.
        pplx_space_sandbox_store::row_locks::lock_id(conn, sandbox_id)
            .await
            .map(|row| row.is_some())
            .db_context("failed to lock sandbox row for Kubernetes execution")
    }

    pub(super) async fn lock_sandbox_not_deleting_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        let lifecycle = pplx_space_sandbox_store::row_locks::lock_lifecycle(conn, sandbox_id)
            .await
            .db_context("failed to lock sandbox row for Kubernetes execution")?;
        if lifecycle.as_deref() == Some(SandboxLifecycle::Deleting.as_str()) {
            return Err(SubstrateError::Conflict {
                message: format!("sandbox is deleting: {sandbox_id}"),
            });
        }
        Ok(lifecycle.is_some())
    }

    pub(super) async fn lock_sandbox_execution_lifecycle_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<Option<SandboxLifecycle>, SubstrateError> {
        let lifecycle: Option<String> =
            pplx_space_sandbox_store::row_locks::lock_lifecycle(conn, sandbox_id)
                .await
                .db_context("failed to lock sandbox for execution materialization")?;
        lifecycle
            .map(|lifecycle| {
                lifecycle
                    .parse::<SandboxLifecycle>()
                    .map_err(|err| SubstrateError::Failed {
                        message: format!("failed to parse sandbox execution lifecycle: {err}"),
                    })
            })
            .transpose()
    }

    /// The orphaned-seal detector: after a node refused an activation of
    /// `sandbox_id` as sealed, check that Postgres records a v2 drain, or one
    /// this build doesn't know, of the node the sandbox is active on (or
    /// targeted at). When it records neither, the node's seal is orphaned,
    /// which nothing heals on its own: warn, count it
    /// (`node_drain.v2.orphaned_seal_refusals`) and answer `true`. Only a
    /// sealed refusal runs this statement; a failure to read is logged and
    /// answers `false`, as a row naming no node does.
    pub(crate) async fn note_sealed_refusal(&self, sandbox_id: SandboxId, node_said: &str) -> bool {
        let row =
            pplx_space_sandbox_store::row_reads::home_node_drain(&self.pool, sandbox_id).await;
        Self::classify_sealed_refusal_row(sandbox_id, node_said, row)
    }

    /// Same as [`Self::note_sealed_refusal`], reading the expected active
    /// execution identity (`generation`, `pod_uid`) and the sandbox's home
    /// node drain state in one Postgres snapshot so placement moving between
    /// reads cannot classify a replacement node as having an orphaned seal.
    ///
    /// Returns `None` when the `(generation, pod_uid)` execution is no longer
    /// active (stale ownership), or `Some(orphaned)` when it is still active
    /// `Err` when the drain-state lookup fails.
    pub(crate) async fn note_sealed_refusal_for_execution(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        node_said: &str,
    ) -> Result<Option<bool>, SubstrateError> {
        let row = pplx_space_sandbox_store::row_reads::home_node_drain_for_active_execution(
            &self.pool, sandbox_id, generation, pod_uid,
        )
        .await
        .db_context("failed to look up home-node drain state after sealed refusal")?;
        Ok(row.map(|r| Self::classify_sealed_refusal_row(sandbox_id, node_said, Ok(Some(r)))))
    }

    fn classify_sealed_refusal_row(
        sandbox_id: SandboxId,
        node_said: &str,
        row: Result<
            Option<pplx_space_sandbox_store::row_reads::HomeNodeDrain>,
            pplx_space_postgres_pool::DbError,
        >,
    ) -> bool {
        match row {
            Ok(Some((Some(node_id), engine, phase, mode)))
                if matches!(
                    NodeDrain::from_columns(engine.as_deref(), phase.as_deref(), mode.as_deref()),
                    None | Some(NodeDrain::V1 { .. })
                ) =>
            {
                tracing::warn!(
                    %node_id,
                    %sandbox_id,
                    node_said,
                    "a node refused an activation as sealed, but no v2 drain of it is recorded: \
                     an orphaned seal; with drain v2 on, a :drain {{engine: v2}} then :undrain \
                     heals it, and otherwise the node-api's DrainNode {{generation, Cancel}} \
                     under the seal's generation"
                );
                crate::metrics::node_drain::v2_orphaned_seal_refusal(&node_id.to_string());
                true
            }
            Ok(_) => false,
            Err(error) => {
                tracing::debug!(
                    %sandbox_id,
                    %error,
                    "reading the drain of a node that refused an activation as sealed failed"
                );
                false
            }
        }
    }

    /// [`Self::lock_sandbox_execution_lifecycle_in`] for a claim that may
    /// boot the sandbox's VM somewhere: the same one statement, which also
    /// reads the drain of the node the sandbox is active on, from its shared
    /// columns ([`NodeDrain::from_columns`]). It locks only the sandbox row.
    pub(super) async fn lock_sandbox_for_claim_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<Option<(SandboxLifecycle, Option<NodeDrain>)>, SubstrateError> {
        let row = pplx_space_sandbox_store::row_locks::lock_lifecycle_with_active_node_drain(
            conn, sandbox_id,
        )
        .await
        .db_context("failed to lock sandbox for execution materialization")?;
        row.map(|(lifecycle, engine, phase, mode, _node_id)| {
            let lifecycle =
                lifecycle
                    .parse::<SandboxLifecycle>()
                    .map_err(|err| SubstrateError::Failed {
                        message: format!("failed to parse sandbox execution lifecycle: {err}"),
                    })?;
            Ok((
                lifecycle,
                NodeDrain::from_columns(engine.as_deref(), phase.as_deref(), mode.as_deref()),
            ))
        })
        .transpose()
    }

    /// [`Self::lock_sandbox_for_execution_mutation_in`] for a pod-tracking
    /// cleanup that may have to leave the row placed: the statement
    /// [`Self::lock_sandbox_for_claim_in`] runs, which takes the same
    /// `FOR UPDATE` lock of the sandbox row alone and also reads its stored
    /// lifecycle, unparsed, and the node it is active on with that node's
    /// drain. `None` when the row is absent.
    pub(super) async fn lock_sandbox_for_pod_teardown_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<Option<(String, Option<NodeId>, Option<NodeDrain>)>, SubstrateError> {
        let row = pplx_space_sandbox_store::row_locks::lock_lifecycle_with_active_node_drain(
            conn, sandbox_id,
        )
        .await
        .db_context("failed to lock sandbox row for Kubernetes execution")?;
        Ok(row.map(|(lifecycle, engine, phase, mode, node_id)| {
            (
                lifecycle,
                node_id,
                NodeDrain::from_columns(engine.as_deref(), phase.as_deref(), mode.as_deref()),
            )
        }))
    }

    pub(super) async fn lock_sandbox_for_execution_lifecycle_in(
        conn: &mut Tx<'_>,
        sandbox_id: SandboxId,
        expected_lifecycle: SandboxLifecycle,
    ) -> Result<(), SubstrateError> {
        let Some(lifecycle) = Self::lock_sandbox_execution_lifecycle_in(conn, sandbox_id).await?
        else {
            return Err(SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            });
        };
        if lifecycle == SandboxLifecycle::Suspending {
            return Err(SubstrateError::suspend_in_flight(sandbox_id));
        }
        if lifecycle != expected_lifecycle {
            return Err(SubstrateError::Conflict {
                message: format!(
                    "sandbox cannot materialize a {expected_lifecycle} execution while lifecycle is {lifecycle}"
                ),
            });
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn ensure_active_execution_claim(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<SandboxExecutionClaim, SubstrateError> {
        let sandbox_uuid = sandbox_id;
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start Kubernetes execution transaction")?;

        let sandbox_exists =
            Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_uuid).await?;

        if !sandbox_exists {
            return Err(SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            });
        }

        let claim = self
            .ensure_active_execution_claim_in(&mut tx, sandbox_id, None, None, None)
            .await?;

        tx.commit()
            .await
            .db_context("failed to commit Kubernetes execution transaction")?;

        Ok(claim)
    }

    /// The generation a claim for `sandbox_id` would mint now, or `None` when
    /// an active execution exists and a claim would reuse it. Read without a
    /// lock: a concurrent claim can mint first, so a caller treats it as a
    /// hint and keeps its post-claim checks.
    pub(crate) async fn unclaimed_execution_generation(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<i64>, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::unclaimed_generation(&self.pool, sandbox_id)
            .await
            .db_context("failed to read the next Kubernetes execution generation")
    }

    pub(crate) async fn ensure_active_execution_claim_for_lifecycle(
        &self,
        sandbox_id: SandboxId,
        expected_lifecycle: SandboxLifecycle,
        restore_lease_token: Option<Uuid>,
        activation_attempt: Option<(
            pplx_space_sandbox_model::SandboxActivationAttemptId,
            SandboxTransitionTargetState,
        )>,
        stopped_upgrade: Option<&StoppedUpgradeRecord>,
        owed_backup_enqueued: Option<Uuid>,
    ) -> Result<SandboxExecutionClaim, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start Kubernetes materialization transaction")?;

        let Some((lifecycle, drain)) = Self::lock_sandbox_for_claim_in(&mut tx, sandbox_id).await?
        else {
            return Err(SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            });
        };
        if lifecycle == SandboxLifecycle::Suspending {
            return Err(SubstrateError::suspend_in_flight(sandbox_id));
        }
        if lifecycle != expected_lifecycle {
            return Err(SubstrateError::Conflict {
                message: format!(
                    "sandbox cannot materialize a {expected_lifecycle} execution while lifecycle is {lifecycle}"
                ),
            });
        }
        refuse_started_recovery_under_v2_drain(sandbox_id, lifecycle, drain)?;
        if matches!(
            lifecycle,
            SandboxLifecycle::Suspended | SandboxLifecycle::Restoring
        ) && pplx_space_sandbox_store::memory_drop::pinned_to_disk(&mut tx, sandbox_id)
            .await
            .db_context("failed to check memory-drop disk pin before execution claim")?
        {
            return Err(super::restore_lease::memory_dropped_restore_pending());
        }
        if lifecycle == SandboxLifecycle::Suspended
            && pplx_space_sandbox_store::memory_drop::sealed(&mut tx, sandbox_id)
                .await
                .db_context("failed to check memory-drop seal before execution claim")?
        {
            return Err(super::restore_lease::memory_drop_in_progress());
        }
        if let Some(restore_lease_token) = restore_lease_token {
            let renewed = pplx_space_sandbox_store::wake::renew_restore_lease_for_execution_claim(
                &mut tx,
                sandbox_id,
                restore_lease_token,
                super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
            )
            .await
            .db_context("failed to renew restore materialization ownership")?;
            if !renewed {
                let lease_remaining_secs =
                    pplx_space_sandbox_store::row_reads::restore_lease_remaining_secs(
                        &mut tx, sandbox_id,
                    )
                    .await
                    .db_context("failed to query replacement restore lease")?;
                return Err(Self::restore_ownership_collision(
                    sandbox_id,
                    lease_remaining_secs,
                ));
            }
        }
        let claim = self
            .ensure_active_execution_claim_in(
                &mut tx,
                sandbox_id,
                activation_attempt,
                stopped_upgrade,
                owed_backup_enqueued,
            )
            .await?;
        if let Some(restore_lease_token) = restore_lease_token {
            self.fence_unsent_user_restore_in(&mut tx, sandbox_id, restore_lease_token)
                .await?;
        }

        tx.commit()
            .await
            .db_context("failed to commit Kubernetes materialization transaction")?;

        record_route_identity_decision(&claim, false);

        Ok(claim)
    }

    /// Claim the sandbox's active execution in `tx`, minting one if none is
    /// active, and assign it `activation_attempt`. `stopped_upgrade`, a
    /// stopped sandbox's runtime upgrade, is recorded on the claim in the
    /// same transaction ([`Self::record_stopped_runtime_upgrade_in`]), which
    /// needs an activation attempt. `owed_backup_enqueued` names the stopped
    /// upgrade whose owed disk backup the caller enqueued, which lets the
    /// assignment clear that upgrade's record
    /// ([`Self::assign_activation_attempt_in`]).
    pub(super) async fn ensure_active_execution_claim_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        activation_attempt: Option<(
            pplx_space_sandbox_model::SandboxActivationAttemptId,
            SandboxTransitionTargetState,
        )>,
        stopped_upgrade: Option<&StoppedUpgradeRecord>,
        owed_backup_enqueued: Option<Uuid>,
    ) -> Result<SandboxExecutionClaim, SubstrateError> {
        let sandbox_uuid = sandbox_id;
        let mut claim = match self.active_execution_row(&mut *tx, sandbox_uuid).await? {
            Some(row) => SandboxExecutionClaim {
                row,
                created: false,
                route_publication: None,
            },
            None => {
                self.insert_active_execution_claim_in(&mut *tx, sandbox_id)
                    .await?
            }
        };

        if let Some((activation_attempt_id, target_state)) = activation_attempt {
            let route_publication =
                classify_activation_route_publication(&claim.row, claim.created)?;
            let activation_attempt_id = Self::assign_activation_attempt_in(
                tx,
                sandbox_id,
                claim.row.generation,
                activation_attempt_id,
                target_state,
                route_publication,
                owed_backup_enqueued,
            )
            .await?;
            claim.row.activation_attempt_id = Some(activation_attempt_id);
            if route_publication == ActivationRoutePublication::InitializeFirst {
                claim.row.route_activation_id = Some(activation_attempt_id);
            }
            claim.route_publication = Some(route_publication);
        }
        if let Some(upgrade) = stopped_upgrade {
            let attempt_id = activation_attempt
                .and(claim.row.activation_attempt_id)
                .ok_or_else(|| SubstrateError::Failed {
                    message: format!(
                        "stopped sandbox {sandbox_id}'s runtime upgrade was claimed without an \
                         activation attempt"
                    ),
                })?;
            Self::record_stopped_runtime_upgrade_in(
                tx,
                sandbox_id,
                claim.row.generation,
                attempt_id,
                upgrade,
            )
            .await?;
        }
        if (activation_attempt.is_some() || stopped_upgrade.is_some())
            && let Some(tracked) = self
                .lock_tracked_pod_in(tx, sandbox_id, claim.row.generation)
                .await?
        {
            claim.row.updated_at = tracked.updated_at;
        }

        Ok(claim)
    }

    #[cfg(test)]
    pub(crate) async fn replace_active_execution_claim_if_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        state: &str,
        activation_attempt: Option<(SandboxActivationAttemptId, SandboxTransitionTargetState)>,
        stopped_upgrade: Option<&StoppedUpgradeRecord>,
    ) -> SubRes<Option<SandboxExecutionClaim>> {
        self.replace_claim_fenced(
            sandbox_id,
            generation,
            state,
            activation_attempt,
            stopped_upgrade,
            None,
        )
        .await
    }

    pub(crate) async fn replace_claim_fenced(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        state: &str,
        activation_attempt: Option<(SandboxActivationAttemptId, SandboxTransitionTargetState)>,
        stopped_upgrade: Option<&StoppedUpgradeRecord>,
        rev: Option<((Option<&str>, time::OffsetDateTime), RedriveOwner)>,
    ) -> Result<Option<SandboxExecutionClaim>, SubstrateError> {
        let sandbox_uuid = sandbox_id;
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start Kubernetes execution transaction")?;

        let sandbox_exists = Self::lock_sandbox_not_deleting_in(&mut tx, sandbox_uuid).await?;

        if !sandbox_exists {
            return Err(SubstrateError::NotFound {
                message: format!("sandbox not found: {sandbox_id}"),
            });
        }

        let Some(owner) =
            pplx_space_sandbox_store::k8s_executions::activation_fence::lock_attempt_owner(
                &mut tx,
                sandbox_uuid,
                generation,
            )
            .await
            .db_context("failed to lock Kubernetes execution before replacement")?
        else {
            tx.commit()
                .await
                .db_context("failed to commit Kubernetes execution transaction")?;
            return Ok(None);
        };
        let fenced_out = match stopped_upgrade {
            None => owner.runtime_upgrade_operation_id.is_some(),
            Some(record) => {
                activation_attempt.map(|(id, _)| id.as_uuid()) != owner.activation_attempt_id
                    || owner.runtime_upgrade_operation_id != Some(record.upgrade.operation_id)
            }
        };
        if fenced_out {
            tx.commit()
                .await
                .db_context("failed to commit Kubernetes execution transaction")?;
            return Ok(None);
        }
        let clear_revoked = |rv: Option<((Option<&str>, _), _)>| {
            if let Some(((Some(uid), _), _)) = rv {
                self.clear_revoked_pod(sandbox_id, generation, uid);
            }
        };
        let mut effective_attempt = None;
        if let Some(rv) = rev {
            let checked = self
                .check_rev_in(&mut tx, ((sandbox_uuid, generation), None), rv)
                .await?;
            let Ok(attempt) = checked else {
                tx.commit()
                    .await
                    .db_context("failed to commit Kubernetes execution transaction")?;
                clear_revoked(rev);
                return Ok(None);
            };
            effective_attempt = attempt;
        }

        let recovery_in_flight = pplx_space_sandbox_store::k8s_executions::active_in_state(
            &mut tx,
            sandbox_uuid,
            generation,
            ActiveExecutionState::Recovering.as_str(),
        )
        .await
        .db_context("failed to inspect replaced Kubernetes execution state")?
        .unwrap_or(false);

        let replaced = match effective_attempt {
            Some(attempt) => {
                self.finish_active_execution_generation_attempt_in(
                    &mut tx,
                    sandbox_uuid,
                    generation,
                    attempt,
                    state,
                )
                .await?
            }
            None => {
                self.finish_active_execution_generation_in(&mut tx, sandbox_uuid, generation, state)
                    .await?
            }
        };
        if !replaced {
            tx.commit()
                .await
                .db_context("failed to commit Kubernetes execution transaction")?;
            clear_revoked(rev);
            return Ok(None);
        }

        // A new generation carries no upgrade record, so its claim clears
        // none; `generation` was just verified active above.
        let replacement_upgrade = stopped_upgrade.map(|record| StoppedUpgradeRecord {
            retrying_generation: None,
            ..record.clone()
        });
        let mut claim = self
            .ensure_active_execution_claim_in(
                &mut tx,
                sandbox_id,
                activation_attempt,
                replacement_upgrade.as_ref(),
                None,
            )
            .await?;
        if recovery_in_flight {
            let updated_at =
                pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state(
                    &mut tx,
                    sandbox_uuid,
                    claim.row.generation,
                    ActiveExecutionState::Recovering.as_str(),
                    ActiveExecutionState::Creating.as_str(),
                )
                .await
                .db_context("failed to preserve recovery on replacement execution")?
                .ok_or_else(|| SubstrateError::Failed {
                    message: "failed to preserve recovery on replacement execution".to_string(),
                })?;
            claim.row.state = ActiveExecutionState::Recovering;
            claim.row.updated_at = updated_at;
        }
        tx.commit()
            .await
            .db_context("failed to commit Kubernetes execution transaction")?;
        clear_revoked(rev);

        record_route_identity_decision(&claim, true);

        Ok(Some(claim))
    }

    #[cfg(test)]
    pub(crate) async fn ensure_active_execution_row(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<SandboxExecutionRow, SubstrateError> {
        let claim = self.ensure_active_execution_claim(sandbox_id).await?;
        let row = claim.row;
        Ok(row)
    }

    #[cfg(test)]
    pub(crate) async fn finish_active_execution_if_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        state: &str,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start active execution transaction")?;
        let finished = self
            .finish_active_execution_generation_in(&mut tx, sandbox_id, generation, state)
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit active execution transaction")?;
        Ok(finished)
    }

    pub(crate) async fn abandon_created_unmaterialized_create_claim(
        &self,
        sandbox_id: SandboxId,
        claim: &SandboxExecutionClaim,
    ) -> Result<bool, SubstrateError> {
        if !claim.created {
            return Ok(false);
        }
        self.abandon_unmaterialized_create_claim(sandbox_id, claim)
            .await
    }

    /// Retire an unmaterialized `creating` claim regardless of whether this
    /// request created it. Used by the cross-node re-drive failure path: the
    /// pinned pod has already been deleted, so a pre-existing `creating` claim
    /// (`claim.created == false` on a retry) no longer has anything in flight,
    /// and leaving it would send every subsequent ensure call down the
    /// create-in-flight early return until the stale-create age expires. The
    /// UPDATE CASes on `creating + pod_uid IS NULL + pod_ip IS NULL`, so a row
    /// a concurrent attempt already materialized is never touched.
    pub(crate) async fn abandon_unmaterialized_create_claim(
        &self,
        sandbox_id: SandboxId,
        claim: &SandboxExecutionClaim,
    ) -> Result<bool, SubstrateError> {
        // The attempt is always fenced. The restore lease is intentionally
        // unfenced (`None`) here because these in-request handlers run while
        // their owner still holds it.
        self.abandon_unmaterialized_create_claim_by_generation(
            sandbox_id,
            claim.row.generation,
            None,
            claim.row.activation_attempt_id,
        )
        .await
    }

    /// [`Self::abandon_unmaterialized_create_claim`] keyed by generation
    /// directly — for the re-drive cancellation guard, which fires from a
    /// `Drop` impl and cannot borrow the claim.
    ///
    /// The activation-attempt identity fences retries that reuse a generation.
    /// `restore_lease_token` additionally ownership-fences restore takeover
    /// (with the same `None`-is-unguarded contract as
    /// [`Self::revert_restore_claim_to_suspended`]). A dropped leader
    /// can outlive its lease; once a follower adopts the still-`creating`
    /// generation, either changed fence makes the delayed retirement a no-op.
    ///
    /// The token is read after locking the sandbox row `FOR UPDATE`, following
    /// the sandbox -> execution lock order the rest of this store uses. The
    /// lease takeover in [`Self::begin_restore_lifecycle`] locks this same row
    /// `FOR UPDATE` before overwriting `restore_lease_token`, so taking the lock
    /// here serializes A's cleanup against B's takeover: either A reads the row
    /// first and retires its own still-`creating` generation, or A blocks until
    /// B commits, then reads B's token and no-ops. An unlocked read (the token
    /// as a subquery inside the retirement UPDATE) instead lets A retire B's
    /// adopted claim on a stale READ COMMITTED snapshot while B's own
    /// materialization races on a different row and affects zero rows.
    pub(crate) async fn abandon_unmaterialized_create_claim_by_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        restore_lease_token: Option<Uuid>,
        activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start Kubernetes create claim transaction")?;
        if !Self::locked_lease_owner_matches(&mut tx, sandbox_id, restore_lease_token).await? {
            tx.commit()
                .await
                .db_context("failed to commit Kubernetes create claim transaction")?;
            return Ok(false);
        }
        // A claim that records a stopped sandbox's runtime upgrade is the only
        // trace that the upgrade may owe a disk backup: a retry copied that
        // record onto this generation when it replaced the one the upgrade
        // ran under. Retiring it would drop the debt with no active execution
        // left to carry it, so it stays, record and all, with only its lease
        // ended: the next activation enqueues the owed backup before it claims
        // anything (`enqueue_backup_owed_by_stopped_upgrade`), and the
        // upgrade's own retry takes it over and creates its pod. The retire
        // below matches only a claim that records none.
        pplx_space_sandbox_store::k8s_executions::stopped_runtime_upgrade::end_recorded_create_claim_lease(
            &mut tx,
            sandbox_id,
            generation,
            activation_attempt_id,
        )
        .await
        .db_context("failed to end the lease of a recorded upgrade's create claim")?;
        let abandoned =
            pplx_space_sandbox_store::k8s_executions::retire::abandon_unmaterialized_create_claim(
                &mut tx,
                sandbox_id,
                generation,
                activation_attempt_id,
            )
            .await
            .db_context("failed to abandon Kubernetes create claim")?;
        if abandoned {
            self.invalidate_open_port_exposure_observations_in(&mut tx, sandbox_id)
                .await?;
        }
        tx.commit()
            .await
            .db_context("failed to commit Kubernetes create claim transaction")?;
        Ok(abandoned)
    }

    pub(in super::super) async fn abandon_claim_at(&self, args: AbandonAt) -> SubRes<bool> {
        use pplx_space_sandbox_store::k8s_executions::retire::abandon_unmaterialized_create_claim;
        let ((sandbox_id, generation), (restore_lease_token, activation_attempt_id), expected_ts) =
            args;
        let Some(expected_ts) = expected_ts else {
            return self
                .abandon_unmaterialized_create_claim_by_generation(
                    sandbox_id,
                    generation,
                    restore_lease_token,
                    activation_attempt_id,
                )
                .await;
        };
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start Kubernetes create claim transaction")?;
        let owns_lease =
            Self::locked_lease_owner_matches(&mut tx, sandbox_id, restore_lease_token).await?;
        let tracked = if owns_lease {
            self.lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
        } else {
            None
        };
        let abandoned = if tracked.is_some_and(|pod| pod.updated_at == expected_ts) {
            pplx_space_sandbox_store::k8s_executions::stopped_runtime_upgrade::end_recorded_create_claim_lease(
                &mut tx,
                sandbox_id,
                generation,
                activation_attempt_id,
            )
            .await
            .db_context("failed to end the lease of a recorded upgrade's create claim")?;
            abandon_unmaterialized_create_claim(
                &mut tx,
                sandbox_id,
                generation,
                activation_attempt_id,
            )
            .await
            .db_context("failed to abandon Kubernetes create claim")?
        } else {
            false
        };
        if abandoned {
            self.invalidate_open_port_exposure_observations_in(&mut tx, sandbox_id)
                .await?;
        }
        tx.commit()
            .await
            .db_context("failed to commit Kubernetes create claim transaction")?;
        Ok(abandoned)
    }

    /// Lock the sandbox row `FOR UPDATE` and report whether `restore_lease_token`
    /// still owns the restore lease. `None` is the unfenced in-request contract
    /// (owner alive, lease held) and always matches. Locking here — instead of
    /// reading the token in an unlocked subquery — serializes the re-drive
    /// cancellation cleanup against the `FOR UPDATE` lease takeover in
    /// [`Self::begin_restore_lifecycle`], following the sandbox -> execution
    /// lock order: a lapsed leader either wins the lock and cleans its own
    /// generation, or blocks until the follower commits and then reads the
    /// follower's token and no-ops.
    pub(super) async fn locked_lease_owner_matches(
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        restore_lease_token: Option<Uuid>,
    ) -> Result<bool, SubstrateError> {
        let current_token =
            pplx_space_sandbox_store::restore_lease::lock_restore_lease_token(&mut *tx, sandbox_id)
                .await
                .db_context("failed to lock sandbox for create claim cleanup")?
                .flatten();
        Ok(match restore_lease_token {
            Some(expected) => current_token == Some(expected),
            None => true,
        })
    }

    /// Reset an active generation's pod tracking back to unmaterialized
    /// (`creating`, null UID/IP) after the cross-node re-drive confirmed the
    /// previously created source-pinned pod is deleted. That pod's UID is
    /// persisted before the scheduler's verdict is known, so an `Unschedulable`
    /// pin leaves the row `created` with `pod_ip` NULL even though the pod is
    /// now gone. Left as-is, the re-drive cancellation guard's `creating`-scoped
    /// retirement can't match, so a client disconnect mid-re-drive would strand
    /// the cross-node successor as an orphan VM once the transient-lifecycle
    /// sweeper reverts the sandbox to a dormant lifecycle. Resetting to
    /// `creating` restores the invariant the guard and the re-drive failure
    /// handler both rely on.
    ///
    /// Attempt- and lease-fenced (same lease contract as
    /// [`Self::abandon_unmaterialized_create_claim_by_generation`]) and scoped
    /// to a not-yet-routable row (`pod_ip IS NULL`), so a successor another
    /// attempt already materialized to a running pod is never clobbered.
    pub(crate) async fn reset_active_execution_to_creating_at(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        restore_lease_token: Option<Uuid>,
        activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
        predecessor_uid: Option<&str>,
        claim_updated_at: Option<time::OffsetDateTime>,
    ) -> Result<Option<time::OffsetDateTime>, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start create claim reset transaction")?;
        let owns_lease =
            Self::locked_lease_owner_matches(&mut tx, sandbox_id, restore_lease_token).await?;
        let expected_uid = super::normalize_pod_uid(predecessor_uid);
        let locked_ok = if owns_lease && (expected_uid.is_some() || claim_updated_at.is_some()) {
            match self
                .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
            {
                Some(pod) => match super::normalize_pod_uid(pod.pod_uid.as_deref()) {
                    Some(cur) => match expected_uid {
                        Some(exp) => cur == exp,
                        None => claim_updated_at.is_none_or(|ts| pod.updated_at == ts),
                    },
                    None => claim_updated_at.is_none_or(|ts| pod.updated_at == ts),
                },
                None => false,
            }
        } else {
            owns_lease
        };
        if !locked_ok {
            tx.commit()
                .await
                .db_context("failed to commit create claim reset transaction")?;
            return Ok(None);
        }
        // Clearing the pod UID stamps `pod_materialized_at` first if the row
        // held one, so the record that a pod ran outlives the UID.
        let reset = pplx_space_sandbox_store::k8s_executions::claim::reset_to_creating(
            &mut tx,
            sandbox_id,
            generation,
            activation_attempt_id,
        )
        .await
        .db_context("failed to reset create claim to creating")?;
        let mut updated_at = None;
        if reset {
            updated_at = self
                .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
                .map(|pod| pod.updated_at);
        }
        tx.commit()
            .await
            .db_context("failed to commit create claim reset transaction")?;
        Ok(updated_at)
    }

    #[cfg(test)]
    pub(in super::super) async fn reset_active_execution_to_creating_if_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        restore_lease_token: Option<Uuid>,
        activation_attempt_id: Option<SandboxActivationAttemptId>,
    ) -> SubRes<bool> {
        Ok(self
            .reset_active_execution_to_creating_at(
                sandbox_id,
                generation,
                restore_lease_token,
                activation_attempt_id,
                None,
                None,
            )
            .await?
            .is_some())
    }

    pub(in super::super) async fn redrive_adopt(&self, args: AdoptIn<'_>) -> SubRes<AdoptOut> {
        use SandboxLifecycle as L;
        use {super::runtime_attribution::TrackedPod, ActiveExecutionState as S};
        let ((sandbox_id, generation, expected_lc), (lease_token, attempt_id), pod_uid) = args;
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start redrive adoption transaction")?;
        let cur_lc = Self::lock_sandbox_execution_lifecycle_in(&mut tx, sandbox_id).await?;
        let owns_lc = cur_lc == Some(expected_lc)
            && Self::locked_lease_owner_matches(&mut tx, sandbox_id, lease_token).await?;
        let allowed_lc = owns_lc
            || (cur_lc == Some(L::Started) && matches!(expected_lc, L::Starting | L::Restoring));
        let mut locked_pair = None;
        if allowed_lc
            && let Some(tracked) = self
                .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
        {
            let exec_row = self.active_execution_row(&mut tx, sandbox_id).await?;
            locked_pair = exec_row.map(|row| (row, tracked));
        }
        tx.commit()
            .await
            .db_context("failed to commit redrive adoption transaction")?;
        let uid = super::normalize_pod_uid(pod_uid);
        let live_state = |state: &S| !matches!(state, S::Suspended | S::RecoveryFailed);
        let same_uid =
            |t: &TrackedPod| uid.is_some() && super::normalize_pod_uid(t.pod_uid.as_deref()) == uid;
        let routable_ip = |state: S, ip| (!matches!(state, S::Creating | S::Created)).then_some(ip);
        let attempt_matches = |row: &SandboxExecutionRow, allow_routed: bool| {
            attempt_id.is_none_or(|att| {
                row.activation_attempt_id == Some(att)
                    || (allow_routed
                        && row.activation_attempt_id.is_none()
                        && row.route_activation_id == Some(att))
            })
        };
        let unmaterialized = |row: &SandboxExecutionRow, tracked: &TrackedPod| {
            owns_lc
                && attempt_matches(row, false)
                && super::normalize_pod_uid(tracked.pod_uid.as_deref()).is_none()
                && row.state == S::Creating
        };
        let not_revoked = !self.is_revoked_pod(sandbox_id, generation, uid);
        let locked_pair = locked_pair.filter(|(row, _)| {
            not_revoked && row.generation == generation && live_state(&row.state)
        });
        Ok(match locked_pair {
            Some((row, tracked)) if attempt_matches(&row, true) && same_uid(&tracked) => {
                Some((tracked.updated_at, routable_ip(row.state, tracked.pod_ip)))
            }
            Some((row, tracked)) if unmaterialized(&row, &tracked) => {
                Some((tracked.updated_at, None))
            }
            _ => None,
        })
    }

    pub(crate) async fn active_execution_is_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::active_is_generation(
            &self.pool, sandbox_id, generation,
        )
        .await
        .db_context("failed to check active Kubernetes execution generation")
    }

    async fn active_status_in(
        exec: impl pplx_space_postgres_pool::Executor<'_>,
        sandbox_id: SandboxId,
    ) -> Result<Option<ActiveExecutionStatusRow>, SubstrateError> {
        let what = "failed to query pod metadata";
        pplx_space_sandbox_store::k8s_executions::active_execution_status(
            exec,
            sandbox_id,
            super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        )
        .await
        .db_context(what)?
        .map(ActiveExecutionStatusRow::try_from)
        .transpose()
        .map_err(|error| error.failed(what))
    }

    pub(crate) async fn active_execution_status(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<ActiveExecutionStatusRow>, SubstrateError> {
        Self::active_status_in(&self.pool, sandbox_id).await
    }

    pub(crate) async fn active_execution_status_if_lease_owned(
        &self,
        sandbox_id: SandboxId,
        restore_lease_token: Option<Uuid>,
    ) -> Result<Option<ActiveExecutionStatusRow>, SubstrateError> {
        let Some(token) = restore_lease_token else {
            return Self::active_status_in(&self.pool, sandbox_id).await;
        };
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start lease-owned execution status transaction")?;
        let status = if Self::locked_lease_owner_matches(&mut tx, sandbox_id, Some(token)).await? {
            Self::active_status_in(&mut tx, sandbox_id).await?
        } else {
            None
        };
        tx.commit()
            .await
            .db_context("failed to commit lease-owned execution status transaction")?;
        Ok(status)
    }

    /// Lock and classify the active Kubernetes execution row in `tx` for `fence`.
    pub(crate) async fn lock_owned_create_rollback_execution_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        fence: pplx_space_sandbox_store::create::CreateRollbackFence,
        proof: crate::ReleasedAttemptProof,
    ) -> Result<crate::CreateRollbackTeardownLock, SubstrateError> {
        use crate::{
            CreateRollbackTeardownLock as Lock, ReleasedAttemptProbe, ReleasedAttemptProof as P,
        };
        use pplx_space_sandbox_store::{
            create::has_k8s_execution_after as has_after,
            k8s_executions::runtime_attribution::lock_tracked_pod,
        };
        let err_hist = "failed to inspect kubernetes execution history for create rollback";
        if let Some(g) = fence.execution_generation
            && has_after(&mut *tx, sandbox_id, g)
                .await
                .db_context(err_hist)?
        {
            return Ok(Lock::Disowned);
        }
        let mut active = Self::active_status_in(&mut *tx, sandbox_id).await?;
        let mut locked_ts = None;
        if let Some(row) = &active {
            let locked = lock_tracked_pod(&mut *tx, sandbox_id, row.generation)
                .await
                .db_context("failed to lock the tracked Kubernetes pod")?;
            if let Some(l) = locked {
                locked_ts = Some(l.updated_at);
                active = Self::active_status_in(&mut *tx, sandbox_id).await?;
            } else {
                if let Some(g) = fence.execution_generation
                    && has_after(&mut *tx, sandbox_id, g)
                        .await
                        .db_context(err_hist)?
                {
                    return Ok(Lock::Disowned);
                }
                active = None;
            }
        }
        let Some(row) = active else {
            return Ok(Lock::Owned(pplx_space_substrate::RetireFence::NoExecution));
        };
        let Ok(pod_name) = crate::PodName::parse(&row.pod_name) else {
            return Ok(Lock::Disowned);
        };
        if fence
            .execution_generation
            .is_some_and(|g| row.generation != g)
        {
            return Ok(Lock::Disowned);
        }
        let owned = match fence.activation_attempt_id {
            None => true,
            Some(exp) if row.route_activation_id.is_some_and(|r| r != exp) => false,
            Some(exp) if row.activation_attempt_id == Some(exp) => true,
            Some(exp)
                if row.activation_attempt_id.is_none() && row.route_activation_id == Some(exp) =>
            {
                match proof {
                    P::PriorClaim => true,
                    P::WorkerReceiptAt(ts) if locked_ts == Some(ts) => true,
                    P::Unconfirmed | P::WorkerReceiptAt(_) => {
                        let Some(ts) = locked_ts else {
                            return Ok(Lock::Disowned);
                        };
                        let p = ReleasedAttemptProbe::new(row, pod_name, exp, ts);
                        return Ok(Lock::ConfirmReleasedAttempt(Box::new(p)));
                    }
                }
            }
            Some(_) => false,
        };
        if !owned {
            return Ok(Lock::Disowned);
        }
        let mut pf =
            pplx_space_substrate::PodIdentityFence::new(pod_name).with_generation(row.generation);
        pf.pod_uid = row.pod_uid.clone();
        pf.activation_attempt_id = row.activation_attempt_id;
        pf.recorded = pplx_space_substrate::RecordedExecution::Read {
            pod_uid: row.pod_uid,
            route_activation_id: row.route_activation_id,
        };
        Ok(Lock::Owned(pplx_space_substrate::RetireFence::Pod(pf)))
    }
}

/// The recovery gate: a claim that would materialize a `started` sandbox's
/// execution anew, its VM cold-booted wherever the pod lands, is refused
/// while the node the row is active on is under a v2 drain, in any phase,
/// its cancel included, or a drain this build doesn't know. While that node
/// suspends the sandbox the row still reads `started`, and a call in that
/// window must never boot it elsewhere: the refusal is the drain's
/// retryable 503 ([`SubstrateError::NodeSealed`]), and the retried call
/// finds the sandbox suspended and restores it from its snapshot. A v1
/// drain's claim is not refused here; its own gates decide, as they did.
pub(super) fn refuse_started_recovery_under_v2_drain(
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
    drain: Option<NodeDrain>,
) -> Result<(), SubstrateError> {
    match drain {
        Some(drain)
            if lifecycle == SandboxLifecycle::Started
                && drain_may_be_suspending_resident(drain) =>
        {
            Err(SubstrateError::NodeSealed {
                orphaned: false,
                message: format!(
                    "sandbox {sandbox_id} is started on a node that is {drain} in a v2 drain, \
                     which may be suspending it; its runtime is not recovered elsewhere \
                     meanwhile; retry shortly"
                ),
            })
        }
        _ => Ok(()),
    }
}

/// Whether `drain`, of the node a resident row (`started` or `paused`) is
/// active on, may be suspending that sandbox on the node while the row still
/// reads its resident lifecycle: a v2 drain in any phase, its cancel
/// included, or a drain this build doesn't know. A v2 drain's node suspends
/// a paused VM even while it holds, and a started one once it evacuates or
/// through its idle auto-suspend. The recovery gate refuses a `started` row's
/// claim under it, and a missing or terminal pod's tracking cleanup keeps a
/// resident row placed under it, so the gate and the ready backup's
/// projection still see it.
pub(super) const fn drain_may_be_suspending_resident(drain: NodeDrain) -> bool {
    matches!(drain, NodeDrain::V2 { .. } | NodeDrain::Unknown)
}
