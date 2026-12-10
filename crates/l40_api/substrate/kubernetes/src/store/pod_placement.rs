//! Pod metadata and node placement persisted onto the active execution row.

use super::super::support::pod_ip_or_recorded;
use super::runtime_attribution::TrackedPod;
use super::*;
use pplx_space_accounts::ClientId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in super::super) struct ExpectedPodFence<'a>(
    pub Option<&'a str>,
    pub Option<time::OffsetDateTime>,
);
#[derive(Debug, Clone, Copy)]
pub(in super::super) struct ExpectedExecutionPod<'a>(
    pub i64,
    pub ExpectedPodFence<'a>,
    pub Option<&'a str>,
);
pub(in super::super) type FencedPodMetadata<'a> = (
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a ClientId>,
);
pub(in super::super) type FencedPodMetadataOutcome = Option<(ActiveExecutionState, Option<NodeId>)>;
type PodLocation<'a> = (
    Option<ExpectedPodFence<'a>>,
    Option<&'a str>,
    Option<&'a str>,
);
fn demote_for_retry_disposition<T>(
    result: Result<T, SubstrateError>,
    retry: PlacementRetryDisposition,
) -> Result<T, SubstrateError> {
    if matches!(retry, PlacementRetryDisposition::RetryDuplicatesExecution) {
        result.map_err(SubstrateError::demoted_after_side_effect)
    } else {
        result
    }
}
fn same_pod_ip(lhs: Option<&str>, rhs: Option<&str>) -> bool {
    let parse_ip = |s: &str| s.parse::<std::net::IpAddr>().ok();
    match (lhs, rhs) {
        (None, None) => true,
        (Some(a), Some(b)) => a == b || parse_ip(a).zip(parse_ip(b)).is_some_and(|(l, r)| l == r),
        _ => false,
    }
}
pub(crate) fn sandbox_allows_fenced_node_placement(lifecycle: &str) -> bool {
    use SandboxLifecycle::{Deleting, Failed, Quarantined, Stopping, Suspended, Suspending};
    use pplx_space_sandbox_store::StoredSandboxLifecycle as StoredLc;
    matches!(
        lifecycle.parse::<StoredLc>(),
        Ok(StoredLc::Live(l)) if !matches!(l, Stopping | Suspending | Suspended | Deleting | Quarantined | Failed)
    )
}
fn matches_expected_pod(
    tracked: &TrackedPod,
    expected: Option<ExpectedPodFence<'_>>,
    obs_raw: Option<&str>,
    obs_ip: Option<&str>,
) -> bool {
    let (cur_uid, obs_uid) = (
        normalize_pod_uid(tracked.pod_uid.as_deref()),
        normalize_pod_uid(obs_raw),
    );
    let tracked_ip = tracked.pod_ip.as_deref();
    let eff_ip = pod_ip_or_recorded(obs_ip, obs_uid, cur_uid, tracked_ip);
    let same_meta = obs_uid.is_some() && cur_uid == obs_uid && same_pod_ip(tracked_ip, eff_ip);
    expected.is_none_or(|fence| {
        let (exp_uid, ts_eq) = (
            normalize_pod_uid(fence.0),
            fence.1 == Some(tracked.updated_at),
        );
        match cur_uid {
            Some(cur) if obs_uid == Some(cur) => {
                let ip_ok = tracked_ip.is_none() || same_pod_ip(tracked_ip, eff_ip);
                let ts_ok = fence
                    .1
                    .map_or(ip_ok, |ts| ts == tracked.updated_at || same_meta);
                exp_uid.is_none_or(|eu| eu == cur) && ts_ok
            }
            Some(cur) => obs_uid.is_some() && exp_uid == Some(cur) && ts_eq,
            None => obs_uid.is_some() && exp_uid.is_none() && ts_eq,
        }
    })
}
impl K8sStore {
    /// Persist pod metadata onto the active execution row of `generation`.
    ///
    /// Returns the row's **resulting** state — read back under the same row
    /// lock the update ran under — or `None` when the write was a no-op
    /// because no active row of that generation existed (retired or replaced
    /// by another generation, including a retirement that committed while
    /// this call waited on the row lock) or the row refused the write (`recovering`
    /// stays `Some(Recovering)`, non-routable until recovery promotes it).
    ///
    /// `pod_client` is the observed pod's `space.pplx.net/client-id` label.
    /// When the write moves the row to a different pod, or the record lags a
    /// labeled pod's label, the sandbox's record is set to it in the same
    /// transaction (see `runtime_attribution`).
    #[cfg(test)]
    pub(crate) async fn persist_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        pod_ip: Option<&str>,
        pod_client: Option<&ClientId>,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let loc = (None, pod_ip, None);
        self.persist_pod_metadata_in(sandbox_id, generation, pod_uid, loc, pod_client)
            .await
    }
    pub(crate) async fn persist_fenced_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        (generation, fence): (i64, ExpectedPodFence<'_>),
        (raw_uid, pod_ip, pod_node_name, pc): FencedPodMetadata<'_>,
        (placement, retry): (Option<PodNodePlacement<'_>>, PlacementRetryDisposition),
    ) -> Result<FencedPodMetadataOutcome, SubstrateError> {
        let node_name = placement.as_ref().map(|p| p.node_name).or(pod_node_name);
        let (uid, nf) = (
            normalize_pod_uid(raw_uid),
            ExpectedPodFence(normalize_pod_uid(fence.0), fence.1),
        );
        let loc = (Some(nf), pod_ip, node_name);
        if placement.is_none() && node_name.is_none() && nf.0 == uid {
            let res = self
                .persist_pod_metadata_in(sandbox_id, generation, uid, loc, pc)
                .await;
            return Ok(demote_for_retry_disposition(res, retry)?.map(|state| (state, None)));
        }
        let lp = (loc, placement);
        let res = self
            .persist_attributed_pod_metadata(sandbox_id, generation, uid, lp, pc)
            .await;
        demote_for_retry_disposition(res, retry)
    }
    async fn persist_pod_metadata_in(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        location: PodLocation<'_>,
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
            let _ = tx.rollback().await;
            return Ok(None);
        };
        if !matches_expected_pod(&tracked, location.0, pod_uid, location.1) {
            let _ = tx.rollback().await;
            return Ok(None);
        }
        let adopts_fenced_uid = location.0.is_some()
            && normalize_pod_uid(tracked.pod_uid.as_deref()) != normalize_pod_uid(pod_uid);
        if adopts_fenced_uid || self.record_after(&tracked, pod_uid, pod_client).is_some() {
            // Adopting a pod UID under a fence or updating runtime attribution
            // needs the `sandboxes` row lock taken before the execution row's:
            // start over in that order, releasing this row lock first.
            tx.rollback()
                .await
                .db_context("failed to release the pod metadata row lock")?;
            return self
                .persist_attributed_pod_metadata(
                    sandbox_id,
                    generation,
                    pod_uid,
                    (location, None),
                    pod_client,
                )
                .await
                .map(|outcome| outcome.map(|(state, _)| state));
        }
        let resulting_state = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, location, pod_client,
            )
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod metadata transaction")?;
        Ok(resulting_state)
    }

    /// Record the address the pod's node reported for `pod_uid`, once the
    /// node confirmed it serves the execution there, for use before kubelet
    /// publishes `status.podIP`. Only a `created` row of `generation` that
    /// records `pod_uid` and no address takes it, and becomes `running`; a
    /// `running` row that already records it is kept. Every other row,
    /// including one a suspend or retire has moved on, is left as it is.
    /// Returns whether the row records the address.
    pub(crate) async fn record_confirmed_pod_ip(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: &str,
        pod_ip: PodIp,
    ) -> Result<bool, SubstrateError> {
        if self.is_revoked_pod(sandbox_id, generation, Some(pod_uid)) {
            return Ok(false);
        }
        pplx_space_sandbox_store::k8s_executions::pod_placement::record_confirmed_pod_ip(
            &self.pool,
            sandbox_id,
            generation,
            pod_uid,
            &pod_ip.to_string(),
        )
        .await
        .db_context("failed to record the confirmed pod IP")
    }

    /// [`Self::persist_fenced_pod_metadata`]'s path when changing sandbox attribution or
    /// worker placement (locks `nodes`, `sandboxes`, then the execution row).
    async fn persist_attributed_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        (mut location, mut placement): (PodLocation<'_>, Option<PodNodePlacement<'_>>),
        pod_client: Option<&ClientId>,
    ) -> Result<FencedPodMetadataOutcome, SubstrateError> {
        async fn rollback_attr(tx: Tx<'_>) -> Result<FencedPodMetadataOutcome, SubstrateError> {
            tx.rollback()
                .await
                .db_context("failed to roll back pod attribution transaction")?;
            Ok(None)
        }
        loop {
            let mut tx = self
                .pool
                .begin()
                .await
                .db_context("failed to start pod attribution transaction")?;
            if let Some(p) = &placement {
                let ups = K8sNodeRoleUpsert {
                    node_name: p.node_name,
                    node_uid: p.node_uid,
                    node_id: p.node_id,
                    role: p.role,
                    address: p.address,
                    state: NodeStateWrite::InsertOnly(NodeLifecycleState::Registered),
                    instance_id: p.instance_id,
                };
                self.upsert_k8s_node_role(&mut tx, ups).await?;
            }
            let allow_fenced_placement = if location.0.is_some() {
                let lc = pplx_space_sandbox_store::row_locks::lock_lifecycle(&mut tx, sandbox_id)
                    .await
                    .db_context("failed to read locked sandbox lifecycle")?;
                let Some(lc) = lc else {
                    return rollback_attr(tx).await;
                };
                sandbox_allows_fenced_node_placement(&lc)
            } else {
                if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
                    return rollback_attr(tx).await;
                }
                true
            };
            let Some(tracked) = self
                .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
            else {
                return rollback_attr(tx).await;
            };
            if !allow_fenced_placement {
                let uid_diff = location.0.is_some()
                    && normalize_pod_uid(tracked.pod_uid.as_deref()) != normalize_pod_uid(pod_uid);
                if uid_diff || !matches_expected_pod(&tracked, location.0, pod_uid, location.1) {
                    return rollback_attr(tx).await;
                }
                location.2 = None;
                if placement.take().is_some() {
                    let _ = rollback_attr(tx).await?;
                    continue;
                }
            }
            let st_opt = self
                .write_tracked_pod_in(
                    &mut tx, sandbox_id, generation, &tracked, pod_uid, location, pod_client,
                )
                .await?;
            let Some(resulting_state) = st_opt else {
                return rollback_attr(tx).await;
            };
            let mut placed_node = None;
            if let (Some(p), true) = (&placement, allow_fenced_placement) {
                pplx_space_sandbox_store::wake::record_pod_node_placement(
                    &mut tx, sandbox_id, p.node_id,
                )
                .await
                .db_context("failed to persist sandbox Kubernetes placement")?;
                placed_node = Some(p.node_id);
            }
            tx.commit()
                .await
                .db_context("failed to commit pod attribution transaction")?;
            return Ok(Some((resulting_state, placed_node)));
        }
    }

    /// Write the pod metadata onto the active execution row `tracked` was read
    /// from, set the sandbox's record when the write moves it to a different
    /// pod (see `runtime_attribution`), and return the row's resulting state —
    /// or `None` when the row refused the write (`suspended`, `recovery_failed`,
    /// or a mismatched pod fence). The caller holds the execution-row lock, and
    /// the `sandboxes` row lock whenever the record has to change.
    #[allow(
        clippy::too_many_arguments,
        reason = "the transaction, row key, tracked pod and observed metadata are all distinct"
    )]
    async fn write_tracked_pod_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: i64,
        tracked: &TrackedPod,
        pod_uid: Option<&str>,
        (expected_fence, pod_ip, node_name): PodLocation<'_>,
        pod_client: Option<&ClientId>,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        if !matches_expected_pod(tracked, expected_fence, pod_uid, pod_ip)
            || self.is_revoked_pod(sandbox_id, generation, pod_uid)
        {
            return Ok(None);
        }
        let pod_ip = pod_ip_or_recorded(
            pod_ip,
            pod_uid,
            tracked.pod_uid.as_deref(),
            tracked.pod_ip.as_deref(),
        );
        let updated = match expected_fence {
            Some(fence) => {
                pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata_on_node(
                    &mut *tx, sandbox_id, generation, fence.0, fence.1, pod_uid, pod_ip, node_name,
                )
                .await
                .db_context("failed to persist pod metadata")?
            }
            None => {
                self.update_active_execution_pod_metadata(
                    tx, sandbox_id, generation, pod_uid, pod_ip,
                )
                .await?
            }
        };
        // Re-read the resulting state inside the transaction (sees our own
        // update; the row is still locked, so it cannot change underneath).
        let resulting_state = Self::lock_active_execution_state_in(tx, sandbox_id, generation)
            .await?
            .ok_or_else(|| SubstrateError::Failed {
                message: "locked active Kubernetes execution row disappeared mid-transaction"
                    .to_string(),
            })?;
        let metadata_unchanged = (expected_fence.is_none() || normalize_pod_uid(pod_uid).is_some())
            && normalize_pod_uid(tracked.pod_uid.as_deref()) == normalize_pod_uid(pod_uid)
            && same_pod_ip(tracked.pod_ip.as_deref(), pod_ip);
        if matches!(
            resulting_state,
            ActiveExecutionState::Suspended | ActiveExecutionState::RecoveryFailed
        ) || (!updated && !metadata_unchanged)
        {
            return Ok(None);
        }
        if let Some(record) = self.record_after(tracked, pod_uid, pod_client) {
            Self::attribute_runtime_in(tx, sandbox_id, record.as_ref()).await?;
        }
        Ok(Some(resulting_state))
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
    pub(crate) async fn persist_selected_route_pod_ip(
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
        .db_context("failed to persist selected Kubernetes route pod IP")
    }

    pub(crate) async fn claim_active_execution_pod_materialization_owned(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_lifecycle: SandboxLifecycle,
        (restore_lease_token, activation_attempt_id): (
            Option<uuid::Uuid>,
            Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
        ),
    ) -> Result<Option<time::OffsetDateTime>, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod materialization transaction")?;

        Self::lock_sandbox_for_execution_lifecycle_in(&mut tx, sandbox_id, expected_lifecycle)
            .await?;
        if !Self::locked_lease_owner_matches(&mut tx, sandbox_id, restore_lease_token).await? {
            tx.commit()
                .await
                .db_context("failed to commit pod materialization transaction")?;
            return Ok(None);
        }

        // Clearing the pod UID stamps `pod_materialized_at` first if the row
        // held one, so the record that a pod ran outlives the UID.
        let claimed =
            pplx_space_sandbox_store::k8s_executions::pod_placement::claim_pod_materialization(
                &mut tx,
                sandbox_id,
                generation,
                activation_attempt_id,
            )
            .await
            .db_context("failed to claim pod materialization")?;
        let mut updated_at = None;
        if claimed {
            updated_at = self
                .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
                .map(|p| p.updated_at);
        }

        tx.commit()
            .await
            .db_context("failed to commit pod materialization transaction")?;
        Ok(updated_at)
    }

    #[cfg(test)]
    pub(crate) async fn claim_active_execution_pod_materialization_at(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_lifecycle: SandboxLifecycle,
    ) -> Result<Option<time::OffsetDateTime>, SubstrateError> {
        self.claim_active_execution_pod_materialization_owned(
            sandbox_id,
            generation,
            expected_lifecycle,
            (None, None),
        )
        .await
    }

    #[cfg(test)]
    pub(in super::super) async fn claim_active_execution_pod_materialization(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_lifecycle: SandboxLifecycle,
    ) -> Result<bool, SubstrateError> {
        Ok(self
            .claim_active_execution_pod_materialization_at(
                sandbox_id,
                generation,
                expected_lifecycle,
            )
            .await?
            .is_some())
    }

    pub(crate) async fn persist_materialized_pod_metadata_owned(
        &self,
        sandbox_id: SandboxId,
        (generation, claim_updated_at): (i64, time::OffsetDateTime),
        expected_lifecycle: SandboxLifecycle,
        (restore_lease_token, activation_attempt_id): (
            Option<uuid::Uuid>,
            Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
        ),
        (pod_uid, pod_ip, pod_client): (Option<&str>, Option<&str>, Option<&ClientId>),
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let pod_uid = normalize_pod_uid(pod_uid);
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod materialization transaction")?;

        let lifecycle = Self::lock_sandbox_execution_lifecycle_in(&mut tx, sandbox_id).await?;
        use SandboxLifecycle::{Restoring, Started, Starting};
        let own_lc = if lifecycle == Some(expected_lifecycle) {
            Self::locked_lease_owner_matches(&mut tx, sandbox_id, restore_lease_token).await?
        } else {
            false
        };
        let s_ok = !own_lc
            && lifecycle == Some(Started)
            && matches!(expected_lifecycle, Starting | Restoring);
        let tracked = if own_lc || s_ok {
            self.lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?
        } else {
            None
        };
        let exec_row = if tracked.is_some() && activation_attempt_id.is_some() {
            self.active_execution_row(&mut tx, sandbox_id)
                .await?
                .filter(|r| r.generation == generation)
        } else {
            None
        };
        let att_ok = match activation_attempt_id {
            None => true,
            Some(att) if own_lc => exec_row.as_ref().is_some_and(|r| {
                r.activation_attempt_id == Some(att)
                    || (r.activation_attempt_id.is_none() && r.route_activation_id == Some(att))
            }),
            Some(att) => exec_row.as_ref().is_some_and(|r| {
                r.activation_attempt_id.is_none_or(|cur| cur == att)
                    && r.route_activation_id.is_none_or(|cur| cur == att)
            }),
        };
        let cur_eq = |t: &TrackedPod| {
            pod_uid.is_some() && normalize_pod_uid(t.pod_uid.as_deref()) == pod_uid
        };
        let same_t = |t: &TrackedPod| {
            t.pod_ip
                .as_deref()
                .zip(pod_ip)
                .is_none_or(|(a, b)| same_pod_ip(Some(a), Some(b)))
        };
        let ok_t = |t: &TrackedPod| {
            att_ok && (!s_ok || (cur_eq(t) && (same_t(t) || t.updated_at == claim_updated_at)))
        };
        let Some(tracked) = tracked.filter(ok_t) else {
            tx.commit()
                .await
                .db_context("failed to commit pod materialization transaction")?;
            return Ok(None);
        };

        // The `sandboxes` row is already locked, so the record is written in
        // place.
        let cur = normalize_pod_uid(tracked.pod_uid.as_deref());
        let same = cur_eq(&tracked) && same_t(&tracked);
        let et = if same {
            tracked.updated_at
        } else {
            claim_updated_at
        };
        let loc = (
            Some(ExpectedPodFence(cur.filter(|_| same), Some(et))),
            pod_ip,
            None,
        );
        let resulting_state = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, loc, pod_client,
            )
            .await?;

        tx.commit()
            .await
            .db_context("failed to commit pod materialization transaction")?;
        Ok(resulting_state)
    }

    pub(crate) async fn persist_materialized_pod_metadata(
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
        let resulting_state = self
            .write_tracked_pod_in(
                &mut tx,
                sandbox_id,
                generation,
                &tracked,
                pod_uid,
                (None, pod_ip, None),
                pod_client,
            )
            .await?;

        tx.commit()
            .await
            .db_context("failed to commit pod materialization transaction")?;
        Ok(resulting_state)
    }

    #[cfg(test)]
    pub(crate) async fn persist_pod_node_placement(
        &self,
        placement: PodNodePlacement<'_>,
    ) -> Result<(), SubstrateError> {
        self.persist_pod_node_placement_in(placement, None, None)
            .await
            .map(drop)
    }

    async fn persist_pod_node_placement_in(
        &self,
        placement: PodNodePlacement<'_>,
        expected: Option<ExpectedExecutionPod<'_>>,
        pod_client: Option<&ClientId>,
    ) -> Result<bool, SubstrateError> {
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

        let mut placed = false;
        match expected {
            None => {
                if Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await?
                    && self
                        .update_active_execution_node_name(&mut tx, sandbox_id, node_name)
                        .await?
                {
                    pplx_space_sandbox_store::wake::record_pod_node_placement(
                        &mut tx, sandbox_id, node_id,
                    )
                    .await
                    .db_context("failed to persist sandbox Kubernetes placement")?;
                    placed = true;
                }
            }
            Some(expected) => {
                let can_place =
                    pplx_space_sandbox_store::row_locks::lock_lifecycle(&mut tx, sandbox_id)
                        .await
                        .db_context("failed to read locked sandbox lifecycle")?
                        .is_some_and(|lc| sandbox_allows_fenced_node_placement(&lc));
                if can_place {
                    let observed_uid = normalize_pod_uid(expected.2);
                    let exp_uid = normalize_pod_uid(expected.1.0);
                    let tracked = self
                        .lock_tracked_pod_in(&mut tx, sandbox_id, expected.0)
                        .await?;
                    let cur_uid = tracked
                        .as_ref()
                        .and_then(|t| normalize_pod_uid(t.pod_uid.as_deref()));
                    let fence_ok = !self.is_revoked_pod(sandbox_id, expected.0, observed_uid)
                        && match (&tracked, cur_uid, observed_uid) {
                            (Some(_), Some(cur), Some(obs)) => {
                                cur == obs && exp_uid.is_none_or(|eu| eu == cur)
                            }
                            (Some(t), None, Some(_)) => {
                                exp_uid.is_none()
                                    && t.pod_ip.is_none()
                                    && expected.1.1 == Some(t.updated_at)
                            }
                            _ => false,
                        };
                    if fence_ok {
                        let recorded = pplx_space_sandbox_store::k8s_executions::materialize::record_node_name_if_generation_compatible_pod_uid(
                            &mut tx,
                            sandbox_id,
                            expected.0,
                            observed_uid,
                            expected.1.1,
                            node_name,
                        )
                        .await
                        .db_context("failed to record Kubernetes pod node name")?;
                        if recorded.is_some() {
                            if cur_uid.is_none()
                                && let Some(tracked) = tracked.as_ref()
                                && let Some(record) =
                                    self.record_after(tracked, observed_uid, pod_client)
                            {
                                Self::attribute_runtime_in(&mut tx, sandbox_id, record.as_ref())
                                    .await?;
                            }
                            pplx_space_sandbox_store::wake::record_pod_node_placement(
                                &mut tx, sandbox_id, node_id,
                            )
                            .await
                            .db_context("failed to persist sandbox Kubernetes placement")?;
                            placed = true;
                        }
                    }
                }
            }
        }

        if !placed && expected.is_some() {
            tx.rollback()
                .await
                .db_context("failed to roll back pod node placement transaction")?;
            return Ok(false);
        }
        tx.commit()
            .await
            .db_context("failed to commit pod node placement transaction")?;
        Ok(placed)
    }

    /// [`Self::persist_pod_node_placement`], fenced when `expected` is `Some`
    /// and demoting the whole result when the calling operation's retry would
    /// not converge.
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
    pub(in super::super) async fn persist_fenced_pod_node_placement(
        &self,
        placement: PodNodePlacement<'_>,
        expected: Option<ExpectedExecutionPod<'_>>,
        pod_client: Option<&ClientId>,
        retry: PlacementRetryDisposition,
    ) -> Result<bool, SubstrateError> {
        demote_for_retry_disposition(
            self.persist_pod_node_placement_in(placement, expected, pod_client)
                .await,
            retry,
        )
    }
}
