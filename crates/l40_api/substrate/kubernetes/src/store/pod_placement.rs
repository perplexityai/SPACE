//! Pod metadata and node placement persisted onto the active execution row.

use super::super::support::pod_ip_or_recorded;
use super::runtime_attribution::TrackedPod;
use super::*;
use PlacementRetryDisposition as RetryDisp;
use pplx_space_accounts::ClientId;
type OptS<'a> = Option<&'a str>;
type Str2<'a> = (OptS<'a>, OptS<'a>);
type SubRes<T> = Result<T, SubstrateError>;
pub(in super::super) type ExpectedPodFence<'a> = (OptS<'a>, Option<time::OffsetDateTime>);
type Fence<'a> = ExpectedPodFence<'a>;
type PodLoc<'a> = (Option<Fence<'a>>, OptS<'a>, OptS<'a>);
pub(in super::super) type PodMeta<'a> = (OptS<'a>, OptS<'a>, OptS<'a>, Option<&'a ClientId>);
pub(in super::super) type PlaceOut = Option<(ActiveExecutionState, Option<NodeId>)>;
pub(in super::super) type PlaceArg<'a> = (Option<PodNodePlacement<'a>>, RetryDisp);
type MetaPlace<'a> = (SandboxId, (i64, Fence<'a>), PodMeta<'a>, PlaceArg<'a>);
type ExecPlace<'a> = (PodNodePlacement<'a>, Option<ExecExp<'a>>, RetryDisp);
type PlaceIn<'a> = (PodNodePlacement<'a>, Option<ExecExp<'a>>);
pub(in super::super) type ExecExp<'a> = (i64, Fence<'a>, OptS<'a>);
fn demote_if_dup<T>(r: SubRes<T>, d: RetryDisp) -> SubRes<T> {
    match d {
        RetryDisp::RetryDuplicatesExecution => r.map_err(SubstrateError::demoted_after_side_effect),
        RetryDisp::RetryConverges => r,
    }
}
fn matches_expected_pod(t: &TrackedPod, exp: Option<Fence<'_>>, (obs, oip): Str2<'_>) -> bool {
    let (cur, tip) = (normalize_pod_uid(t.pod_uid.as_deref()), t.pod_ip.as_deref());
    let same = cur == obs && tip == pod_ip_or_recorded(oip, obs, cur, tip);
    exp.is_none_or(|(e, ts)| match (cur, normalize_pod_uid(e)) {
        (Some(_), ne) => (cur == ne || cur == obs) && ts.is_none_or(|x| x == t.updated_at || same),
        (None, ne) => ne.is_none() && ts == Some(t.updated_at),
    })
}

impl K8sStore {
    /// Persist pod metadata onto the active execution row of `generation`.
    ///
    /// Returns the row's **resulting** state — read back under the same row
    /// lock the update ran under — or `None` when the write was a no-op
    /// because no active row of that generation existed (retired or replaced
    /// by another generation, including a retirement that committed while
    /// this call waited on the row lock) or the row refused the write. Callers that treat "metadata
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
    #[cfg(test)]
    pub(crate) async fn persist_pod_metadata(
        &self,
        id: SandboxId,
        g: i64,
        u: OptS<'_>,
        ip: OptS<'_>,
        c: Option<&ClientId>,
    ) -> SubRes<Option<ActiveExecutionState>> {
        self.persist_pod_meta_in(id, g, u, (None, ip, None), c)
            .await
    }
    pub(crate) async fn persist_pod_meta(&self, a: MetaPlace<'_>) -> SubRes<PlaceOut> {
        let (id, (g, exp), (pod_uid, pod_ip, pod_node_name, cli), (placement, retry)) = a;
        let node = placement.as_ref().map(|p| p.node_name).or(pod_node_name);
        let loc = (Some((normalize_pod_uid(exp.0), exp.1)), pod_ip, node);
        let Some(p) = placement else {
            let r = self.persist_pod_meta_in(id, g, pod_uid, loc, cli);
            return Ok(demote_if_dup(r.await, retry)?.map(|st| (st, None)));
        };
        let (nid, uid) = (p.node_id, normalize_pod_uid(pod_uid));
        let r = self.persist_attributed_pod_metadata(id, g, uid, (loc, Some(p)), cli);
        demote_if_dup(r.await.map(|o| o.map(|s| (s, Some(nid)))), retry)
    }
    async fn persist_pod_meta_in(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        loc: PodLoc<'_>,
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
        if !matches_expected_pod(&tracked, loc.0, (pod_uid, loc.1)) {
            return Ok(None);
        }
        if self.record_after(&tracked, pod_uid, pod_client).is_some() {
            // The record has to change, which needs the `sandboxes` row lock
            // taken before the execution row's: start over in that order,
            // releasing this row lock first.
            tx.rollback()
                .await
                .db_context("failed to release the pod metadata row lock")?;
            let (f, id, g) = (
                Self::persist_attributed_pod_metadata,
                sandbox_id,
                generation,
            );
            return f(self, id, g, pod_uid, (loc, None), pod_client).await;
        }
        let resulting_state = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, loc, pod_client,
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

    /// [`Self::persist_pod_metadata`]'s path for a write that also changes the
    /// sandbox's record: `sandboxes` is locked first, then the execution row,
    /// and both are re-read before writing.
    async fn persist_attributed_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: Option<&str>,
        (loc, placement): (PodLoc<'_>, Option<PodNodePlacement<'_>>),
        pod_client: Option<&ClientId>,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod attribution transaction")?;
        if let Some(p) = &placement {
            let u = K8sNodeRoleUpsert {
                node_name: p.node_name,
                node_uid: p.node_uid,
                node_id: p.node_id,
                role: p.role,
                address: p.address,
                state: NodeStateWrite::InsertOnly(NodeLifecycleState::Registered),
                instance_id: p.instance_id,
            };
            self.upsert_k8s_node_role(&mut tx, u).await?;
        }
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
        let Some(resulting_state) = self
            .write_tracked_pod_in(
                &mut tx, sandbox_id, generation, &tracked, pod_uid, loc, pod_client,
            )
            .await?
        else {
            return Ok(None);
        };
        if let Some(p) = &placement {
            use pplx_space_sandbox_store::wake::record_pod_node_placement as rec_place;
            let r = rec_place(&mut tx, sandbox_id, p.node_id).await;
            r.db_context("failed to persist sandbox Kubernetes placement")?;
        }
        tx.commit()
            .await
            .db_context("failed to commit pod attribution transaction")?;
        Ok(Some(resulting_state))
    }

    /// Write the pod metadata onto the active execution row `tracked` was read
    /// from, set the sandbox's record when the write moves it to a different
    /// pod (see `runtime_attribution`), and return the row's resulting state.
    /// The caller holds the execution-row lock, and the `sandboxes` row lock
    /// whenever the record has to change.
    #[allow(
        clippy::too_many_arguments,
        reason = "the transaction, row key, tracked pod and observed metadata are all distinct"
    )]
    async fn write_tracked_pod_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: i64,
        tracked: &super::runtime_attribution::TrackedPod,
        pod_uid: Option<&str>,
        (exp_pod, pod_ip, node): PodLoc<'_>,
        pod_client: Option<&ClientId>,
    ) -> Result<Option<ActiveExecutionState>, SubstrateError> {
        let bad = !matches_expected_pod(tracked, exp_pod, (pod_uid, pod_ip));
        if bad || self.is_revoked_pod(sandbox_id, generation, pod_uid) {
            return Ok(None);
        }
        let pod_ip = super::super::support::pod_ip_or_recorded(
            pod_ip,
            pod_uid,
            tracked.pod_uid.as_deref(),
            tracked.pod_ip.as_deref(),
        );
        use ActiveExecutionState::{Recovering, RecoveryFailed, Suspended};
        use pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata_on_node as rec;
        let (id, g, dc) = (sandbox_id, generation, "failed to persist pod metadata");
        let updated = match exp_pod {
            Some((e, ts)) => rec(&mut *tx, id, g, e, ts, pod_uid, pod_ip, node)
                .await
                .db_context(dc)?,
            None => {
                self.update_active_execution_pod_metadata(tx, id, g, pod_uid, pod_ip)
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
        let has_u = normalize_pod_uid(tracked.pod_uid.as_deref()).is_some();
        let r_noop = !updated && resulting_state == Recovering && pod_uid.is_none();
        let r_bad = r_noop && (has_u || tracked.pod_ip.is_some() && pod_ip.is_none());
        if matches!(resulting_state, Suspended | RecoveryFailed) || r_bad {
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
        id: SandboxId,
        g: i64,
        lc: SandboxLifecycle,
    ) -> SubRes<bool> {
        let r = self.claim_active_execution_pod_materialization_at(id, g, lc);
        Ok(r.await?.is_some())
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
        let same_t = |t: &TrackedPod| t.pod_ip.as_deref().zip(pod_ip).is_none_or(|(a, b)| a == b);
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
        let et = Option::unwrap_or(same.then_some(tracked.updated_at), claim_updated_at);
        let loc = (Some((cur.filter(|_| same), Some(et))), pod_ip, None);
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

    #[cfg(test)]
    pub(crate) async fn persist_materialized_pod_metadata(
        &self,
        id: SandboxId,
        (g, ts): (i64, time::OffsetDateTime),
        lc: SandboxLifecycle,
        u: Option<&str>,
        ip: Option<&str>,
        c: Option<&ClientId>,
    ) -> SubRes<Option<ActiveExecutionState>> {
        self.persist_materialized_pod_metadata_owned(id, (g, ts), lc, (None, None), (u, ip, c))
            .await
    }

    #[cfg(test)]
    pub(crate) async fn persist_pod_node_placement(
        &self,
        placement: PodNodePlacement<'_>,
    ) -> Result<(), SubstrateError> {
        self.persist_exec_place_in((placement, None))
            .await
            .map(drop)
    }
    async fn persist_exec_place_in(&self, (placement, exp): PlaceIn<'_>) -> SubRes<bool> {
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
        let mut ok = sandbox_exists;
        if let (true, Some((g, exp, obs))) = (ok, exp) {
            let obs = normalize_pod_uid(obs);
            let cur = self.lock_tracked_pod_in(&mut tx, sandbox_id, g).await?;
            let m = |t: &TrackedPod| matches_expected_pod(t, Some(exp), (obs, None));
            let u = |s: OptS<'_>| normalize_pod_uid(s).is_none_or(|c| Some(c) == obs);
            let nr = !self.is_revoked_pod(sandbox_id, g, obs);
            ok = cur.is_some_and(|t| nr && m(&t) && u(t.pod_uid.as_deref()));
        }
        let mut placed = false;
        if ok {
            let active_execution = self
                .update_active_execution_node_name(&mut tx, sandbox_id, node_name)
                .await?;

            if active_execution {
                pplx_space_sandbox_store::wake::record_pod_node_placement(
                    &mut tx, sandbox_id, node_id,
                )
                .await
                // Classified like every sibling in this transaction; the
                // post-side-effect demotion is applied to the whole function's
                // result below.
                .db_context("failed to persist sandbox Kubernetes placement")?;
                placed = true;
            }
        }

        tx.commit()
            .await
            .db_context("failed to commit pod node placement transaction")?;
        Ok(placed)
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
    #[cfg(test)]
    pub(crate) async fn persist_pod_node_placement_after_pod_exists(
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

    pub(in super::super) async fn persist_exec_place(&self, a: ExecPlace<'_>) -> SubRes<bool> {
        demote_if_dup(self.persist_exec_place_in((a.0, a.1)).await, a.2)
    }
}
