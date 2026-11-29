//! Pod metadata and node placement persisted onto the active execution row.

use super::*;
use pplx_space_accounts::ClientId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum ConditionalPodMetadataWrite {
    Written(ActiveExecutionState),
    Unchanged(ActiveExecutionState),
    Suspended,
    NoActiveGeneration,
    ObservedMetadataChanged,
}

impl ConditionalPodMetadataWrite {
    fn from_write(updated: bool, resulting_state: ActiveExecutionState) -> Self {
        if updated {
            Self::Written(resulting_state)
        } else if resulting_state == ActiveExecutionState::Suspended {
            Self::Suspended
        } else {
            Self::Unchanged(resulting_state)
        }
    }
}

fn same_pod_ip(lhs: Option<&str>, rhs: Option<&str>) -> bool {
    let normalize = |raw: Option<&str>| {
        raw.map(str::trim).filter(|s| !s.is_empty()).map(|s| {
            s.parse::<std::net::IpAddr>()
                .map_or_else(|_| s.to_string(), |ip| ip.to_string())
        })
    };
    normalize(lhs) == normalize(rhs)
}

impl K8sStore {
    /// Persist pod metadata onto the active execution row of `generation`.
    ///
    /// Returns the row's **resulting** state — read back under the same row
    /// lock the update ran under — or `None` when the write was a no-op
    /// because no active row of that generation existed (retired or replaced
    /// by another generation, including a retirement that committed while
    /// this call waited on the row lock). Callers that treat "metadata
    /// persisted" as evidence (e.g. the sweeper's execution hydration) must
    /// branch on the returned state instead of assuming the write landed:
    /// a `recovering` row keeps its state by design (the recovery flow owns
    /// the promote to `running`), so its result is `Some(Recovering)`, not a
    /// routable execution.
    ///
    /// `pod_client` is the observed pod's `space.pplx.net/client-id` label.
    /// When the write moves the row to a different pod, or the record lags a
    /// labeled pod's label, the sandbox's record is set to it in the same
    /// transaction (see `runtime_attribution`).
    pub(in crate::controllers::substrate::kubernetes) async fn persist_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let pod_uid = normalize_pod_uid(pod_uid);
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod metadata transaction")?;

        let Some(tracked) = self
            .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
            .await?
        else {
            return Ok(None);
        };
        if self.record_after(&tracked, pod_uid, pod_client).is_some() {
            // The record has to change, which needs the `sandboxes` row lock
            // taken before the execution row's: start over in that order,
            // releasing this row lock first.
            tx.rollback()
                .await
                .db_context("failed to release the pod metadata row lock")?;
            return self
                .persist_attributed_pod_metadata(
                    sandbox_id, generation, pod_uid, pod_ip, pod_client,
                )
                .await;
        }
        let (_, resulting_state) = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, pod_ip, pod_client,
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod metadata transaction")?;
        Ok(Some(resulting_state))
    }

    /// Guarded variant of [`Self::persist_pod_metadata`] for readiness watch IP
    /// publication: rejects when `generation` is no longer active or when a
    /// same-generation successor has already recorded a different non-blank
    /// `pod_uid`, while still allowing first-UID adoption from `NULL` (optionally
    /// fenced on `unrecorded_fence` against concurrent `reset_to_creating`
    /// mutations) and benign concurrent IP updates for the same `pod_uid`.
    #[allow(
        clippy::too_many_arguments,
        reason = "sandbox/generation target, UID/unrecorded-timestamp fences, and observed pod metadata form one atomic conditional write"
    )]
    pub(in crate::controllers::substrate::kubernetes) async fn persist_watched_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        target_pod_uid: Option<&str>,
        unrecorded_fence: Option<Option<time::OffsetDateTime>>,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<ConditionalPodMetadataWrite, SubstrateError> {
        let target_pod_uid = normalize_pod_uid(target_pod_uid);
        let pod_uid = normalize_pod_uid(pod_uid);
        let required_uid = target_pod_uid.or(pod_uid);
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod metadata transaction")?;

        let Some(tracked) = self
            .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
            .await?
        else {
            return Ok(ConditionalPodMetadataWrite::NoActiveGeneration);
        };
        let fence_matched = match normalize_pod_uid(tracked.pod_uid.as_deref()) {
            Some(tracked_uid) => required_uid.is_none_or(|expected| tracked_uid == expected),
            None => unrecorded_fence
                .is_none_or(|expected_ts| expected_ts.is_some_and(|ts| tracked.updated_at == ts)),
        };
        if !fence_matched {
            tx.rollback()
                .await
                .db_context("failed to release the pod metadata row lock")?;
            return Ok(ConditionalPodMetadataWrite::ObservedMetadataChanged);
        }
        if self.record_after(&tracked, pod_uid, pod_client).is_some() {
            tx.rollback()
                .await
                .db_context("failed to release the pod metadata row lock")?;
            return self
                .persist_attributed_watched_pod_metadata(
                    sandbox_id,
                    generation,
                    required_uid,
                    unrecorded_fence,
                    pod_uid,
                    pod_ip,
                    pod_client,
                )
                .await;
        }
        let (updated, resulting_state) = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, pod_ip, pod_client,
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod metadata transaction")?;
        Ok(ConditionalPodMetadataWrite::from_write(
            updated,
            resulting_state,
        ))
    }

    /// Conditional variant of [`Self::persist_pod_metadata`] for read-side pod
    /// resolution: writes only while the active execution row's `(pod_uid,
    /// pod_ip)` still matches `(expected_pod_uid, expected_pod_ip)` (`None`
    /// matching `NULL` or blank, preserving first adoption from `NULL` without
    /// overwriting a concurrent successor UID or a concurrent IP promotion).
    #[allow(
        clippy::too_many_arguments,
        reason = "the row key, expected pod identity/IP/timestamp, and observed metadata are distinct"
    )]
    pub(in crate::controllers::substrate::kubernetes) async fn persist_pod_metadata_if_observed_pod_uid(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_pod_ip: Option<&str>,
        expected_updated_at: Option<time::OffsetDateTime>,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<ConditionalPodMetadataWrite, SubstrateError> {
        let expected_pod_uid = normalize_pod_uid(expected_pod_uid);
        let expected_pod_ip = expected_pod_ip.map(str::trim).filter(|s| !s.is_empty());
        let pod_uid = normalize_pod_uid(pod_uid);
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod metadata transaction")?;

        let Some(tracked) = self
            .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
            .await?
        else {
            return Ok(ConditionalPodMetadataWrite::NoActiveGeneration);
        };
        if normalize_pod_uid(tracked.pod_uid.as_deref()) != expected_pod_uid
            || !same_pod_ip(tracked.pod_ip.as_deref(), expected_pod_ip)
            || expected_updated_at.is_some_and(|ts| tracked.updated_at != ts)
        {
            tx.rollback()
                .await
                .db_context("failed to release the pod metadata row lock")?;
            return Ok(ConditionalPodMetadataWrite::ObservedMetadataChanged);
        }
        if self.record_after(&tracked, pod_uid, pod_client).is_some() {
            tx.rollback()
                .await
                .db_context("failed to release the pod metadata row lock")?;
            return self
                .persist_attributed_pod_metadata_if_observed_pod_uid(
                    sandbox_id,
                    generation,
                    expected_pod_uid,
                    expected_pod_ip,
                    expected_updated_at,
                    pod_uid,
                    pod_ip,
                    pod_client,
                )
                .await;
        }
        let outcome = self
            .write_tracked_pod_if_pod_uid_in(
                &mut tx,
                sandbox_id,
                generation,
                &tracked,
                expected_pod_uid,
                expected_pod_ip,
                expected_updated_at,
                pod_uid,
                pod_ip,
                pod_client,
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod metadata transaction")?;
        Ok(outcome)
    }

    /// Record the address the pod's node reported for `pod_uid`, once the
    /// node confirmed it serves the execution there, for use before kubelet
    /// publishes `status.podIP`. Only a `created` row of `generation` that
    /// records `pod_uid` and no address takes it, and becomes `running`; a
    /// `running` row that already records it is kept. Every other row,
    /// including one a suspend or retire has moved on, is left as it is.
    /// Returns whether the row records the address.
    pub(in crate::controllers::substrate::kubernetes) async fn record_confirmed_pod_ip(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: &str,
        pod_ip: PodIp,
    ) -> Result<bool, SubstrateError> {
        let recorded = sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
             SET pod_ip = $1::INET,
                 state = 'running',
                 updated_at = CASE WHEN state = 'created' THEN NOW() ELSE updated_at END
             WHERE sandbox_id = $2
               AND generation = $3
               AND active
               AND NULLIF(BTRIM(pod_uid), '') = $4
               AND (
                   (state = 'created' AND pod_ip IS NULL)
                   OR (state = 'running' AND pod_ip = $1::INET)
               )
             RETURNING 1"
        ))
        .bind(pod_ip.to_string())
        .bind(sandbox_id)
        .bind(generation)
        .bind(pod_uid)
        .fetch_optional(&self.pool)
        .await
        .db_context("failed to record the confirmed pod IP")?;
        Ok(recorded.is_some())
    }

    /// [`Self::persist_pod_metadata`]'s path for a write that also changes the
    /// sandbox's record: `sandboxes` is locked first, then the execution row,
    /// and both are re-read before writing.
    async fn persist_attributed_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod attribution transaction")?;
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(None);
        }
        let Some(tracked) = self
            .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
            .await?
        else {
            tx.commit()
                .await
                .db_context("failed to commit pod attribution transaction")?;
            return Ok(None);
        };
        let (_, resulting_state) = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, pod_ip, pod_client,
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod attribution transaction")?;
        Ok(Some(resulting_state))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "sandbox/generation target, UID/unrecorded-timestamp fences, and attributed pod metadata belong to one transaction"
    )]
    async fn persist_attributed_watched_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        required_uid: Option<&str>,
        unrecorded_fence: Option<Option<time::OffsetDateTime>>,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<ConditionalPodMetadataWrite, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod attribution transaction")?;
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(ConditionalPodMetadataWrite::NoActiveGeneration);
        }
        let Some(tracked) = self
            .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
            .await?
        else {
            tx.commit()
                .await
                .db_context("failed to commit pod attribution transaction")?;
            return Ok(ConditionalPodMetadataWrite::NoActiveGeneration);
        };
        let fence_matched = match normalize_pod_uid(tracked.pod_uid.as_deref()) {
            Some(tracked_uid) => required_uid.is_none_or(|expected| tracked_uid == expected),
            None => unrecorded_fence
                .is_none_or(|expected_ts| expected_ts.is_some_and(|ts| tracked.updated_at == ts)),
        };
        if !fence_matched {
            tx.commit()
                .await
                .db_context("failed to commit pod attribution transaction")?;
            return Ok(ConditionalPodMetadataWrite::ObservedMetadataChanged);
        }
        let (updated, resulting_state) = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, pod_ip, pod_client,
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod attribution transaction")?;
        Ok(ConditionalPodMetadataWrite::from_write(
            updated,
            resulting_state,
        ))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the row key, expected pod identity/IP/timestamp, and observed metadata are distinct"
    )]
    async fn persist_attributed_pod_metadata_if_observed_pod_uid(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_pod_ip: Option<&str>,
        expected_updated_at: Option<time::OffsetDateTime>,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<ConditionalPodMetadataWrite, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod attribution transaction")?;
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(ConditionalPodMetadataWrite::NoActiveGeneration);
        }
        let Some(tracked) = self
            .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
            .await?
        else {
            tx.commit()
                .await
                .db_context("failed to commit pod attribution transaction")?;
            return Ok(ConditionalPodMetadataWrite::NoActiveGeneration);
        };
        if normalize_pod_uid(tracked.pod_uid.as_deref()) != expected_pod_uid
            || !same_pod_ip(tracked.pod_ip.as_deref(), expected_pod_ip)
            || expected_updated_at.is_some_and(|ts| tracked.updated_at != ts)
        {
            tx.commit()
                .await
                .db_context("failed to commit pod attribution transaction")?;
            return Ok(ConditionalPodMetadataWrite::ObservedMetadataChanged);
        }
        let outcome = self
            .write_tracked_pod_if_pod_uid_in(
                &mut tx,
                sandbox_id,
                generation,
                &tracked,
                expected_pod_uid,
                expected_pod_ip,
                expected_updated_at,
                pod_uid,
                pod_ip,
                pod_client,
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod attribution transaction")?;
        Ok(outcome)
    }

    /// Write the pod metadata onto the active execution row `tracked` was read
    /// from, set the sandbox's record when the write moves it to a different
    /// pod (see `runtime_attribution`), and return whether the row changed and
    /// its resulting state. The caller holds the execution-row lock, and the
    /// `sandboxes` row lock whenever the record has to change.
    #[allow(
        clippy::too_many_arguments,
        reason = "the transaction, row key, tracked pod and observed metadata are all distinct"
    )]
    async fn write_tracked_pod_in(
        &self,
        tx: &mut PgConnection,
        sandbox_id: SandboxId,
        generation: i64,
        tracked: &super::runtime_attribution::TrackedPod,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<(bool, ActiveExecutionState), SubstrateError> {
        let pod_ip = super::super::support::pod_ip_or_recorded(
            pod_ip,
            pod_uid,
            tracked.pod_uid.as_deref(),
            tracked.pod_ip.as_deref(),
        );
        let updated = self
            .update_active_execution_pod_metadata(tx, sandbox_id, generation, pod_uid, pod_ip)
            .await?;
        // Re-read the resulting state inside the transaction (sees our own
        // update; the row is still locked, so it cannot change underneath).
        let resulting_state = Self::lock_active_execution_state_in(tx, sandbox_id, generation)
            .await?
            .ok_or_else(|| SubstrateError::Failed {
                message: "locked active Kubernetes execution row disappeared mid-transaction"
                    .to_string(),
            })?;
        if resulting_state != ActiveExecutionState::Suspended
            && let Some(record) = self.record_after(tracked, pod_uid, pod_client)
        {
            Self::attribute_runtime_in(tx, sandbox_id, record.as_ref()).await?;
        }
        Ok((updated, resulting_state))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the transaction, row key, tracked pod, expected pod identity/IP/timestamp and observed metadata are all distinct"
    )]
    async fn write_tracked_pod_if_pod_uid_in(
        &self,
        tx: &mut PgConnection,
        sandbox_id: SandboxId,
        generation: i64,
        tracked: &super::runtime_attribution::TrackedPod,
        expected_pod_uid: Option<&str>,
        expected_pod_ip: Option<&str>,
        expected_updated_at: Option<time::OffsetDateTime>,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<ConditionalPodMetadataWrite, SubstrateError> {
        let pod_ip = super::super::support::pod_ip_or_recorded(
            pod_ip,
            pod_uid,
            tracked.pod_uid.as_deref(),
            tracked.pod_ip.as_deref(),
        );
        let updated = self
            .update_active_execution_pod_metadata_if_pod_uid(
                tx,
                sandbox_id,
                generation,
                expected_pod_uid,
                expected_pod_ip,
                expected_updated_at,
                pod_uid,
                pod_ip,
            )
            .await?;
        let resulting_state = Self::lock_active_execution_state_in(tx, sandbox_id, generation)
            .await?
            .ok_or_else(|| SubstrateError::Failed {
                message: "locked active Kubernetes execution row disappeared mid-transaction"
                    .to_string(),
            })?;
        // `record_pod_metadata_if_pod_uid` refuses `state = 'suspended'` rows;
        // keep runtime attribution coupled to an execution row that actually
        // tracks the non-suspended pod.
        if resulting_state != ActiveExecutionState::Suspended
            && let Some(record) = self.record_after(tracked, pod_uid, pod_client)
        {
            Self::attribute_runtime_in(tx, sandbox_id, record.as_ref()).await?;
        }
        Ok(ConditionalPodMetadataWrite::from_write(
            updated,
            resulting_state,
        ))
    }

    /// Refresh the dial address only while the complete selected route still
    /// owns the active execution. Unlike `persist_pod_metadata`, this must
    /// never adopt a different Pod UID: callers use the result immediately to
    /// send an authenticated node-api request.
    ///
    /// A `created` row becomes `running`, as it does in `persist_pod_metadata`
    /// once its pod has an IP. A start of a stopped sandbox learns its pod's
    /// IP only here, and suspend claims only a `running` execution. Every
    /// other state is kept.
    pub(in crate::controllers::substrate::kubernetes) async fn persist_selected_route_pod_ip(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_name: &str,
        route_activation_id: SandboxActivationAttemptId,
        pod_uid: &PodUid,
        pod_ip: PodIp,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::pod_placement::refresh_selected_route_pod_ip(
            &self.pool,
            sandbox_id,
            generation,
            pod_name,
            route_activation_id,
            pod_uid.as_str(),
            &pod_ip.to_string(),
        )
        .await
        .map_err(|err| SubstrateError::Failed {
            message: format!("failed to persist selected Kubernetes route pod IP: {err}"),
        })
    }

    pub(in crate::controllers::substrate::kubernetes) async fn claim_active_execution_pod_materialization(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_lifecycle: SandboxLifecycle,
        retain_activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod materialization transaction")?;

        Self::lock_sandbox_for_execution_lifecycle_in(&mut tx, sandbox_id, expected_lifecycle)
            .await?;

        // Clearing the pod UID stamps `pod_materialized_at` first if the row
        // held one, so the record that a pod ran outlives the UID.
        let claimed =
            pplx_space_sandbox_store::k8s_executions::pod_placement::claim_pod_materialization(
                &mut *tx,
                sandbox_id,
                generation,
                retain_activation_attempt_id,
            )
            .await
            .db_context("failed to claim pod materialization")?;

        tx.commit()
            .await
            .db_context("failed to commit pod materialization transaction")?;
        Ok(claimed)
    }

    pub(in crate::controllers::substrate::kubernetes) async fn persist_materialized_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_lifecycle: SandboxLifecycle,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let pod_uid = normalize_pod_uid(pod_uid);
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod materialization transaction")?;

        let lifecycle = Self::lock_sandbox_execution_lifecycle_in(&mut tx, sandbox_id).await?;
        let tracked = if lifecycle == Some(expected_lifecycle) {
            self.lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
        } else {
            None
        };
        let Some(tracked) = tracked else {
            tx.commit()
                .await
                .db_context("failed to commit pod materialization transaction")?;
            return Ok(None);
        };

        // The `sandboxes` row is already locked, so the record is written in
        // place.
        let (_, resulting_state) = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, pod_ip, pod_client,
            )
            .await?;

        tx.commit()
            .await
            .db_context("failed to commit pod materialization transaction")?;
        Ok(Some(resulting_state))
    }

    pub(in crate::controllers::substrate::kubernetes) async fn persist_pod_node_placement(
        &self,
        placement: PodNodePlacement<'_>,
    ) -> Result<(), SubstrateError> {
        let PodNodePlacement {
            sandbox_id,
            node_name,
            node_uid,
            node_id,
            role,
            address,
            instance_id,
        } = placement;
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod node placement transaction")?;

        self.upsert_k8s_node_role(
            &mut tx,
            K8sNodeRoleUpsert {
                node_name,
                node_uid,
                node_id,
                role,
                address,
                state: NodeStateWrite::InsertOnly(NodeLifecycleState::Registered),
                instance_id,
            },
        )
        .await?;

        let sandbox_exists =
            Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await?;
        if sandbox_exists {
            let active_execution = self
                .update_active_execution_node_name(&mut tx, sandbox_id, node_name)
                .await?;

            if active_execution {
                pplx_space_sandbox_store::wake::record_pod_node_placement(
                    &mut *tx, sandbox_id, node_id,
                )
                .await
                // Classified like every sibling in this transaction; the
                // post-side-effect demotion is applied to the whole function's
                // result below.
                .db_context("failed to persist sandbox Kubernetes placement")?;
            }
        }

        tx.commit()
            .await
            .db_context("failed to commit pod node placement transaction")?;
        Ok(())
    }

    /// [`Self::persist_pod_node_placement`], demoting the whole result when the
    /// calling operation's retry would not converge.
    ///
    /// This function only ever runs once the pod exists — recording its node
    /// placement is the point. Where the operation that reached here mints a
    /// fresh `SandboxId` on retry, *nothing* it does may answer retryable,
    /// including the transaction's own `begin` and `commit`. Wrapping the
    /// result once is what makes that true of all five statements inside;
    /// exempting only the `UPDATE` left `begin`, the role upsert, the row lock,
    /// and the `commit` telling the caller to retry a create whose pod is
    /// already live.
    ///
    /// The disposition is the caller's to state because it is a property of the
    /// operation, not of these statements: `start`/`wake`/`access` re-drive a
    /// sandbox the caller already names, so their retry converges on the same
    /// row and a bounded lock wait should stay a 503. Demoting those too would
    /// turn the bound this change exists to make safe back into a 500.
    pub(in crate::controllers::substrate::kubernetes) async fn persist_pod_node_placement_after_pod_exists(
        &self,
        placement: PodNodePlacement<'_>,
        retry: PlacementRetryDisposition,
    ) -> Result<(), SubstrateError> {
        let result = self.persist_pod_node_placement(placement).await;
        match retry {
            PlacementRetryDisposition::RetryDuplicatesExecution => {
                result.map_err(SubstrateError::demoted_after_side_effect)
            }
            PlacementRetryDisposition::RetryConverges => result,
        }
    }

    pub(in crate::controllers::substrate::kubernetes) async fn persist_pod_node_placement_if_generation_pod_uid_after_pod_exists(
        &self,
        placement: PodNodePlacement<'_>,
        generation: i64,
        expected_pod_uid: Option<&str>,
        retry: PlacementRetryDisposition,
    ) -> Result<bool, SubstrateError> {
        let result = self
            .persist_pod_node_placement_if_generation_pod_uid(
                placement,
                generation,
                expected_pod_uid,
                None,
                false,
            )
            .await
            .map(|matched| matched.is_some());
        match retry {
            PlacementRetryDisposition::RetryDuplicatesExecution => {
                result.map_err(SubstrateError::demoted_after_side_effect)
            }
            PlacementRetryDisposition::RetryConverges => result,
        }
    }

    pub(in crate::controllers::substrate::kubernetes) async fn persist_pod_node_placement_if_generation_compatible_pod_uid_after_pod_exists(
        &self,
        placement: PodNodePlacement<'_>,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_unrecorded_updated_at: Option<time::OffsetDateTime>,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<time::OffsetDateTime>, SubstrateError> {
        let result = self
            .persist_pod_node_placement_if_generation_pod_uid(
                placement,
                generation,
                expected_pod_uid,
                expected_unrecorded_updated_at,
                true,
            )
            .await;
        match retry {
            PlacementRetryDisposition::RetryDuplicatesExecution => {
                result.map_err(SubstrateError::demoted_after_side_effect)
            }
            PlacementRetryDisposition::RetryConverges => result,
        }
    }

    async fn persist_pod_node_placement_if_generation_pod_uid(
        &self,
        placement: PodNodePlacement<'_>,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_unrecorded_updated_at: Option<time::OffsetDateTime>,
        allow_unrecorded_pod_uid: bool,
    ) -> Result<Option<time::OffsetDateTime>, SubstrateError> {
        let PodNodePlacement {
            sandbox_id,
            node_name,
            node_uid,
            node_id,
            role,
            address,
            instance_id,
        } = placement;
        let expected_pod_uid = normalize_pod_uid(expected_pod_uid);
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod node placement transaction")?;

        self.upsert_k8s_node_role(
            &mut tx,
            K8sNodeRoleUpsert {
                node_name,
                node_uid,
                node_id,
                role,
                address,
                state: NodeStateWrite::InsertOnly(NodeLifecycleState::Registered),
                instance_id,
            },
        )
        .await?;

        let matched = if Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            let active_execution = if allow_unrecorded_pod_uid {
                self.update_active_execution_node_name_if_generation_compatible_pod_uid(
                    &mut tx,
                    sandbox_id,
                    generation,
                    expected_pod_uid,
                    expected_unrecorded_updated_at,
                    node_name,
                )
                .await?
            } else {
                let updated = self
                    .update_active_execution_node_name_if_generation_pod_uid(
                        &mut tx,
                        sandbox_id,
                        generation,
                        expected_pod_uid,
                        node_name,
                    )
                    .await?;
                updated.then_some(time::OffsetDateTime::UNIX_EPOCH)
            };
            if active_execution.is_some() {
                pplx_space_sandbox_store::wake::record_pod_node_placement(
                    &mut *tx, sandbox_id, node_id,
                )
                .await
                .db_context("failed to persist sandbox Kubernetes placement")?;
            }
            active_execution
        } else {
            None
        };

        tx.commit()
            .await
            .db_context("failed to commit pod node placement transaction")?;
        Ok(matched)
    }
}
