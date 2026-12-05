//! Pod tracking cleanup: forgetting or backfilling tracked pod identity and the
//! started-suspend recovery that runs after execution cleanup.

use super::*;
use pplx_space_accounts::NodeId;
use pplx_space_sandbox_store::k8s_executions::pod_tracking as k8s_execution_pod_tracking;
use pplx_space_sandbox_store::pod_tracking;
use tracing::Instrument;

type Ts = time::OffsetDateTime;
type SubRes<T> = Result<T, SubstrateError>;
enum CleanupGuard<'a> {
    Missing(&'a ActiveExecutionStatusRow, Option<&'a str>),
    Revoked((Option<&'a str>, Ts), Option<Uuid>),
}
type RevOwn = (Option<Uuid>, Option<SandboxActivationAttemptId>);
type PrepRev<'a> = ((SandboxId, i64), (Option<&'a str>, Ts), RevOwn);
type CleanRes = SubRes<PodTrackingCleanup>;
type SbxRow = SubRes<Option<pplx_space_sandbox_store::SandboxRecord>>;
const REVOKED_POD_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

pub(in super::super) fn is_non_terminal_lc(lc: &str) -> bool {
    use SandboxLifecycle as L;
    match lc.parse::<L>() {
        Ok(
            L::Created
            | L::Creating
            | L::Starting
            | L::Started
            | L::Restoring
            | L::Pausing
            | L::Paused
            | L::Resuming
            | L::Suspending
            | L::Suspended
            | L::Stopping
            | L::Stopped
            | L::Checkpointing,
        ) => true,
        Ok(L::Deleting | L::Quarantined | L::Failed) | Err(_) => false,
    }
}

fn is_lease_fenced_lc(lc: &str) -> bool {
    matches!(lc.parse(), Ok(SandboxLifecycle::Restoring))
}

impl K8sStore {
    pub(crate) async fn sandbox_row(&self, id: SandboxId) -> SbxRow {
        use pplx_space_sandbox_store::{SandboxStoreError::Database, get};
        let r = get(&self.pool, id).await.map_err(|Database(e)| e);
        r.db_context("read")
    }

    pub(crate) async fn forget_pod_tracking(
        &self,
        sandbox_id: SandboxId,
        placement_clock: PlacementClock,
    ) -> Result<(), SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod tracking cleanup transaction")?;

        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(());
        }

        self.finish_active_execution_in(&mut tx, sandbox_id, "forgotten")
            .await?;
        self.clear_pod_tracking_in(&mut tx, sandbox_id, placement_clock)
            .await?;
        self.recover_markerless_restoring_after_execution_cleanup_in(&mut tx, sandbox_id)
            .await?;
        let recovered_started = self
            .recover_started_after_suspend_cleanup_in(&mut tx, sandbox_id)
            .await?;

        tx.commit()
            .await
            .db_context("failed to commit pod tracking cleanup transaction")?;
        if recovered_started {
            tracing::info!(
                sandbox_id = %sandbox_id,
                ?placement_clock,
                "recovered started sandbox to suspended during pod tracking cleanup"
            );
            emit_started_suspend_recovery_event(
                sandbox_id,
                StartedSuspendRecoveryOperation::PodTrackingCleanup,
            );
        }
        Ok(())
    }

    pub(crate) async fn forget_pod_tracking_if_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        cause: PodTrackingCleanupCause,
    ) -> Result<bool, SubstrateError> {
        self.finish_execution_and_clear_pod_tracking_if_generation(
            sandbox_id,
            generation,
            None,
            None,
            "forgotten",
            StartedSuspendRecoveryOperation::TerminalPodCleanup,
            cause,
            PlacementClock::Bump,
        )
        .await
        .map(PodTrackingCleanup::retired)
    }

    pub(crate) async fn forget_missing_pod_tracking_if_unchanged(
        &self,
        sandbox_id: SandboxId,
        observed_row: &ActiveExecutionStatusRow,
        expected_pod_uid: Option<&str>,
    ) -> Result<PodTrackingCleanup, SubstrateError> {
        self.finish_execution_and_clear_pod_tracking_if_generation(
            sandbox_id,
            observed_row.generation,
            None,
            Some(CleanupGuard::Missing(observed_row, expected_pod_uid)),
            "forgotten",
            StartedSuspendRecoveryOperation::TerminalPodCleanup,
            PodTrackingCleanupCause::MissingPodObservation,
            PlacementClock::Bump,
        )
        .await
    }
    fn rev_map(&self) -> std::sync::MutexGuard<'_, super::RevMap> {
        use std::sync::PoisonError as P;
        self.revoked_pods.lock().unwrap_or_else(P::into_inner)
    }
    pub(in super::super) fn is_revoked_pod(&self, id: SandboxId, g: i64, u: Option<&str>) -> bool {
        normalize_pod_uid(u).is_some_and(|u| {
            let mut m = self.rev_map();
            m.retain(|_, v| v.2.elapsed() < REVOKED_POD_TTL);
            m.contains_key(&(id, g, u.to_owned()))
        })
    }
    pub(in super::super) fn clear_revoked_pod(&self, id: SandboxId, g: i64, u: &str) {
        if let Some(u) = normalize_pod_uid(Some(u)) {
            self.rev_map().remove(&(id, g, u.to_owned()));
        }
    }
    pub(in super::super) fn is_unadopted_revoked_pod(
        &self,
        (id, r): (SandboxId, &SandboxExecutionRow),
        uid: Option<&str>,
    ) -> bool {
        normalize_pod_uid(uid).is_some_and(|u| {
            if normalize_pod_uid(r.pod_uid.as_deref()) == Some(u) {
                self.clear_revoked_pod(id, r.generation, u);
                false
            } else {
                self.is_revoked_pod(id, r.generation, Some(u))
            }
        })
    }
    pub(in super::super) async fn revoked_pre(
        &self,
        a: PrepRev<'_>,
        commit_tx: tokio::sync::oneshot::Sender<Option<Ts>>,
    ) -> SubRes<Option<Ts>> {
        use ActiveExecutionState as S;
        use k8s_execution_pod_tracking::backfill_missing_pod_uid as bf;
        use pplx_space_sandbox_store::k8s_executions::pod_placement::claim_pod_materialization as cm;
        let finish_early = |res: Option<Ts>, tx: tokio::sync::oneshot::Sender<Option<Ts>>| {
            let _ = tx.send(res);
            Ok(res)
        };
        let (((id, g), (_, ts), (tok, att)), Some(u0)) = (a, normalize_pod_uid(a.1.0)) else {
            return finish_early(Some(a.1.1), commit_tx);
        };
        let key = (id, g, u0.to_owned());
        let m_eff = |v: &(Ts, Ts, std::time::Instant)| {
            (v.2.elapsed() < REVOKED_POD_TTL && v.0 == ts).then_some(v.1)
        };
        let eff_now = || self.rev_map().get(&key).and_then(m_eff).unwrap_or(ts);
        let mut tx = self.pool.begin().await.db_context("begin")?;
        let Some((lc, ..)) = Self::lock_sandbox_for_pod_teardown_in(&mut tx, id).await? else {
            return finish_early(Some(eff_now()), commit_tx);
        };
        let lease_ok =
            !is_lease_fenced_lc(&lc) || Self::locked_lease_owner_matches(&mut tx, id, tok).await?;
        let Some(p) = self.lock_tracked_pod_in(&mut tx, id, g).await? else {
            return finish_early(Some(eff_now()), commit_tx);
        };
        let eff = eff_now();
        let (cur_u, l_ok) = (
            normalize_pod_uid(p.pod_uid.as_deref()),
            is_non_terminal_lc(&lc),
        );
        let er = self.active_execution_row(&mut tx, id).await?;
        let er = er.filter(|r| r.generation == g);
        let ok_s = |r: &SandboxExecutionRow| !matches!(r.state, S::Suspended | S::RecoveryFailed);
        let live = l_ok && er.as_ref().is_some_and(ok_s);
        let ea = er.as_ref().and_then(|r| r.activation_attempt_id);
        let unrec = lease_ok && p.pod_ip.is_none() && (p.updated_at == ts || p.updated_at == eff);
        let att_ok = att.is_none_or(|x| ea == Some(x));
        if live && (cur_u == Some(u0) || (cur_u.is_none() && (!unrec || !att_ok))) {
            return finish_early(None, commit_tx);
        }
        let cr = matches!(&er, Some(r) if matches!(r.state, S::Creating | S::Recovering));
        let terminal_lc = matches!(
            lc.parse(),
            Ok(SandboxLifecycle::Deleting
                | SandboxLifecycle::Quarantined
                | SandboxLifecycle::Failed)
        );
        let mut out = eff;
        if cur_u.is_none() && cr && terminal_lc {
            let r_id = er.as_ref().and_then(|r| r.route_activation_id);
            bf(&mut tx, id, Some(g), ea, u0, r_id)
                .await
                .db_context("bf")?;
        } else if cur_u.is_none() && cr && unrec && att_ok && p.updated_at == ts {
            cm(&mut tx, id, g, ea).await.db_context("fence")?;
            out = self
                .lock_tracked_pod_in(&mut tx, id, g)
                .await?
                .map_or(ts, |q| q.updated_at);
        }
        let now = std::time::Instant::now();
        let prev = {
            let mut m = self.rev_map();
            m.retain(|_, v| v.2.elapsed() < REVOKED_POD_TTL);
            m.insert(key.clone(), (ts, out, now))
        };
        // Commit in a spawned task so caller cancellation cannot strand `rev_map`.
        let st_c = self.clone();
        let commit_task = tokio::spawn(
            async move {
                let res = tx.commit().await.db_context("commit");
                if res.is_err() {
                    let mut m = st_c.rev_map();
                    if m.get(&key).is_some_and(|v| *v == (ts, out, now)) {
                        match prev.filter(|p| p.2.elapsed() < REVOKED_POD_TTL) {
                            Some(p) => _ = m.insert(key, p),
                            None => _ = m.remove(&key),
                        }
                    }
                } else {
                    let _ = commit_tx.send(Some(out));
                }
                res
            }
            .instrument(tracing::Span::current()),
        );
        match commit_task.await {
            Ok(res) => res.map(|()| Some(out)),
            Err(e) => Err(SubstrateError::Failed {
                message: format!("fence commit aborted: {e}"),
            }),
        }
    }
    pub(in super::super) async fn can_delete_revoked_pod(
        &self,
        (id, g): (SandboxId, i64),
        u0: &str,
        ft: Ts,
        (tok, att): RevOwn,
    ) -> SubRes<bool> {
        use ActiveExecutionState as S;
        let Some(u0) = normalize_pod_uid(Some(u0)) else {
            return Ok(false);
        };
        let mut adopted = false;
        let mut tx = self.pool.begin().await.db_context("begin")?;
        let allow = match Self::lock_sandbox_for_pod_teardown_in(&mut tx, id).await? {
            Some((lc, ..)) if is_non_terminal_lc(&lc) => {
                let l_ok = !is_lease_fenced_lc(&lc)
                    || Self::locked_lease_owner_matches(&mut tx, id, tok).await?;
                let p = self.lock_tracked_pod_in(&mut tx, id, g).await?;
                let er = self
                    .active_execution_row(&mut tx, id)
                    .await?
                    .filter(|r| r.generation == g);
                match (p, er) {
                    (Some(p), Some(er))
                        if !matches!(er.state, S::Suspended | S::RecoveryFailed) =>
                    {
                        match normalize_pod_uid(p.pod_uid.as_deref()) {
                            Some(u) => {
                                adopted = u == u0;
                                !adopted
                            }
                            None => {
                                let a_ok = att.is_none_or(|x| er.activation_attempt_id == Some(x));
                                l_ok && a_ok && p.pod_ip.is_none() && p.updated_at == ft
                            }
                        }
                    }
                    _ => true,
                }
            }
            _ => true,
        };
        tx.commit().await.db_context("commit")?;
        if adopted {
            self.clear_revoked_pod(id, g, u0);
        }
        Ok(allow)
    }
    pub(in super::super) async fn revoked_step(&self, a: PrepRev<'_>) -> CleanRes {
        let (((id, g), (uid, ts), (tok, att)), b) = (a, PlacementClock::Bump);
        let gf = Some(CleanupGuard::Revoked((normalize_pod_uid(uid), ts), tok));
        let op = StartedSuspendRecoveryOperation::TerminalPodCleanup;
        let c = PodTrackingCleanupCause::ExplicitTeardown;
        let f = Self::finish_execution_and_clear_pod_tracking_if_generation;
        f(self, id, g, att, gf, "forgotten", op, c, b).await
    }
    pub(super) async fn check_rev_in(
        &self,
        tx: &mut Tx<'_>,
        ((id, g), lc): ((SandboxId, i64), Option<&str>),
        ((pod_uid, claim_ts), (tok, att)): ((Option<&str>, Ts), RevOwn),
    ) -> SubRes<Result<Option<SandboxActivationAttemptId>, PodTrackingCleanup>> {
        use {ActiveExecutionState as S, PodTrackingCleanup as C};
        let lc_s = match lc {
            Some(s) => s.to_owned(),
            None => match Self::lock_sandbox_for_pod_teardown_in(tx, id).await? {
                Some((s, ..)) => s,
                None => return Ok(Err(C::Unmatched)),
            },
        };
        let lease_ok =
            !is_lease_fenced_lc(&lc_s) || Self::locked_lease_owner_matches(tx, id, tok).await?;
        let lkp = self.lock_tracked_pod_in(tx, id, g);
        let Some(p) = lkp.await? else {
            return Ok(Err(C::Unmatched));
        };
        let er = self.active_execution_row(tx, id).await?;
        let live_er = er
            .filter(|r| r.generation == g)
            .is_some_and(|r| !matches!(r.state, S::Suspended | S::RecoveryFailed));
        let (live, uid) = (
            is_non_terminal_lc(&lc_s) && live_er,
            normalize_pod_uid(pod_uid),
        );
        let l_ok = !live || lease_ok;
        let unrec = p.pod_ip.is_none() && (!live || p.updated_at == claim_ts) && l_ok;
        let uid_ok =
            normalize_pod_uid(p.pod_uid.as_deref()).map_or(unrec, |u| l_ok && uid == Some(u));
        Ok(uid_ok
            .then(|| att.filter(|_| live))
            .ok_or(C::ExecutionChanged))
    }

    /// Retire the execution a `stopped` sandbox's stop left active, refusing if
    /// any active execution postdates that stop.
    ///
    /// On Kubernetes a stop leaves its execution row `active`: the stop sends
    /// the in-VM stop and rewrites the lifecycle, and nothing retires the row
    /// until the next `start` (`execution_predates_current_stop` is how that
    /// start recognizes it). So "no active execution" is not the shape
    /// of an ordinary stopped sandbox, and a teardown that requires it never
    /// runs. What the teardown has to exclude is narrower: an execution a
    /// `start` created after the stop, whose pod may be running the user's
    /// writes. That one usually reads as created after `lifecycle_changed_at`,
    /// or the row is no longer `stopped`. One that doesn't (a start that
    /// reused the pre-stop execution, or whose insert's transaction began
    /// before the stop committed) holds a live activation attempt, assigned
    /// in the same transaction, and that refuses instead (below).
    ///
    /// The stopped-evacuation marker is required too, and it's what refuses a
    /// whole start→stop cycle that lands between the drain's last read and
    /// here. That cycle leaves the row `stopped` again with an execution that
    /// predates the *new* stop, holding writes the published artifact doesn't
    /// have, so the stop boundary alone would retire it. But the start moved
    /// the lifecycle, and `sandboxes_clear_evacuation_restore_target` clears
    /// the marker on any lifecycle change to a value other than `suspending`,
    /// `suspended` or `restoring`, so the marker is gone and the teardown
    /// refuses.
    ///
    /// A live activation attempt on the active execution refuses too. A
    /// `start` doesn't always create an execution: one that finds no pod under
    /// the pre-stop execution's name reuses that execution and creates a pod
    /// under the same name, so the stop boundary still reads it as pre-stop
    /// and the row stays `stopped` with its marker until the start succeeds.
    /// What such a start does hold, from its claim until it finishes, is an
    /// activation attempt (`ensure_active_execution_claim_in`) whose lease
    /// outlives any node operation. An attempt with no expiry refuses as well,
    /// so a row this can't read is left alone; an expired one, left by a
    /// crashed owner, doesn't.
    ///
    /// The check and the retirement share one transaction under the
    /// execution-mutation lock execution creation also takes, so a start can't
    /// slip a new execution in between. `Ok(false)` changes nothing.
    pub(crate) async fn retire_executions_predating_current_stop(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start stopped execution retirement transaction")?;
        // No row to lock is no marker either, so it refuses like one whose
        // marker is gone.
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(false);
        }
        let refuse = pod_tracking::stopped_execution_retirement_refused(&mut tx, sandbox_id)
            .await
            .db_context("failed to check for an execution newer than the stop")?;
        if refuse {
            return Ok(false);
        }
        self.finish_active_execution_in(&mut tx, sandbox_id, SandboxLifecycle::Stopped.as_str())
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit stopped execution retirement")?;
        Ok(true)
    }

    /// Release `source_node_id`, the node of a `stopped` sandbox whose stopped
    /// evacuation the drain has torn down, under the sandbox row lock
    /// execution creation also takes. `Ok(false)`, changing nothing, unless
    /// the row is still `stopped`, carries the evacuation marker and a durable
    /// pinned disk artifact, has no active execution, and is still placed on
    /// `source_node_id` or already released; see
    /// [`pod_tracking::release_published_stopped_evacuation`].
    pub(crate) async fn release_stopped_evacuation_placement(
        &self,
        sandbox_id: SandboxId,
        source_node_id: NodeId,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start stopped evacuation release transaction")?;
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(false);
        }
        let released =
            pod_tracking::release_published_stopped_evacuation(&mut tx, sandbox_id, source_node_id)
                .await
                .db_context("failed to release stopped evacuation placement")?;
        tx.commit()
            .await
            .db_context("failed to commit stopped evacuation release")?;
        Ok(released)
    }

    /// Clear pod tracking for a sandbox that has **no** active execution,
    /// proving that inside the same locked transaction.
    ///
    /// A caller that observed no execution has no generation to CAS on, so
    /// this is what makes its teardown safe: an execution created between the
    /// caller's observation and here makes the write claim nothing, and the
    /// caller reports the supersession instead of clearing a row it never saw.
    /// The sandbox lock is the same one every multi-row execution mutation
    /// takes, so the check and the clear cannot straddle a concurrent create.
    pub(crate) async fn forget_pod_tracking_if_no_active_execution(
        &self,
        sandbox_id: SandboxId,
        placement_clock: PlacementClock,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod tracking cleanup transaction")?;

        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(true);
        }
        let active_exists = pplx_space_sandbox_store::k8s_executions::exists(&mut tx, sandbox_id)
            .await
            .map_err(|pplx_space_sandbox_store::SandboxStoreError::Database(error)| error)
            .db_context("failed to re-check execution absence")?;
        if active_exists {
            return Ok(false);
        }

        self.clear_pod_tracking_in(&mut tx, sandbox_id, placement_clock)
            .await?;
        self.recover_markerless_restoring_after_execution_cleanup_in(&mut tx, sandbox_id)
            .await?;
        tx.commit()
            .await
            .db_context("failed to commit pod tracking cleanup transaction")?;
        Ok(true)
    }

    /// Fill in a `pod_uid` that was never persisted, and nothing else.
    ///
    /// [`Self::persist_pod_metadata`] assigns rather than patches: it sets
    /// `pod_ip` to whatever it is handed and recomputes `state` from it, so
    /// calling it with a UID alone clears a live pod's IP and downgrades a
    /// `running` execution to `created`. This exists because the fence's
    /// backfill has exactly one field to contribute and must not touch a row
    /// the create path may have completed in the meantime — hence
    /// `pod_uid IS NULL`, which also makes it unable to overwrite a newer UID.
    /// The attempt guard is there for the same reason the release CAS has one:
    /// a replacement can reuse the generation with a NULL UID, and writing the
    /// old pod's identity onto it would be worse than writing nothing.
    ///
    /// A filled UID is a pod the row didn't track before, so the sandbox's
    /// record is set to `pod_client`, the pod's `space.pplx.net/client-id`
    /// label, in the same transaction (see `runtime_attribution`).
    #[cfg(test)]
    pub(crate) async fn backfill_missing_pod_uid(
        &self,
        sandbox_id: SandboxId,
        identity: &ExecutionIdentity,
        pod_uid: &str,
        pod_client: Option<&pplx_space_accounts::ClientId>,
    ) -> Result<bool, SubstrateError> {
        self.backfill_missing_pod_uid_at(sandbox_id, identity, pod_uid, pod_client, None)
            .await
    }

    pub(crate) async fn backfill_missing_pod_uid_at(
        &self,
        sandbox_id: SandboxId,
        identity: &ExecutionIdentity,
        pod_uid: &str,
        pod_client: Option<&pplx_space_accounts::ClientId>,
        exp_ts: Option<Ts>,
    ) -> Result<bool, SubstrateError> {
        let (Some(g), a, _, r) = Self::identity_binds(identity) else {
            return Ok(false);
        };
        if self.is_revoked_pod(sandbox_id, g, Some(pod_uid)) {
            return Ok(false);
        }
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod uid backfill transaction")?;
        // `sandboxes` before the execution row, the order multi-row
        // mutations take, since a fill also writes the record. With
        // attribution off the fill writes only the execution row and takes
        // no `sandboxes` lock.
        if self.attribution.is_enabled()
            && !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await?
        {
            return Ok(false);
        }
        let lkp = self.lock_tracked_pod_in(&mut tx, sandbox_id, g).await?;
        let Some(tracked) = lkp.filter(|_| !self.is_revoked_pod(sandbox_id, g, Some(pod_uid)))
        else {
            return Ok(false);
        };
        use k8s_execution_pod_tracking::backfill_missing_pod_uid_if_updated_at as bf;
        let f = bf(&mut tx, sandbox_id, (Some(g), a, pod_uid, r, exp_ts));
        let filled = f.await.db_context("bf")?;
        if filled
            && self.attribution.is_enabled()
            && let Some(sandbox) = tracked.sandbox.as_ref()
            // The row tracked no pod before this fill.
            && let Some(record) = super::attribution_update(
                &sandbox.lifecycle,
                None,
                Some(pod_uid),
                pod_client,
                sandbox.record.as_ref(),
            )
        {
            Self::attribute_runtime_in(&mut tx, sandbox_id, record.as_ref()).await?;
        }
        tx.commit()
            .await
            .db_context("failed to commit pod uid backfill")?;
        Ok(filled)
    }

    /// [`Self::forget_pod_tracking`] for a pod-identity-fenced teardown:
    /// generation-guarded, so a successor execution installed while the
    /// teardown was running keeps its tracking, and returning `false` instead
    /// of silently retiring it. Takes the `placement_clock` the caller's
    /// teardown mode requires — a retire must
    /// [`Preserve`](PlacementClock::Preserve) it (see that type's docs), which
    /// is the one thing [`Self::forget_pod_tracking_if_generation`] cannot
    /// express.
    pub(crate) async fn forget_fenced_pod_tracking(
        &self,
        sandbox_id: SandboxId,
        identity: &ExecutionIdentity,
        placement_clock: PlacementClock,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod tracking cleanup transaction")?;

        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(false);
        }
        if !self
            .finish_fenced_execution_in(&mut tx, sandbox_id, identity, "forgotten")
            .await?
        {
            return Ok(false);
        }
        self.clear_pod_tracking_in(&mut tx, sandbox_id, placement_clock)
            .await?;
        self.recover_markerless_restoring_after_execution_cleanup_in(&mut tx, sandbox_id)
            .await?;
        let recovered_started = self
            .recover_started_after_suspend_cleanup_in(&mut tx, sandbox_id)
            .await?;

        tx.commit()
            .await
            .db_context("failed to commit pod tracking cleanup transaction")?;
        if recovered_started {
            emit_started_suspend_recovery_event(
                sandbox_id,
                StartedSuspendRecoveryOperation::PodTrackingCleanup,
            );
        }
        Ok(true)
    }

    pub(crate) async fn converge_failed_recovery_after_pod_absence_if_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_pod_ip: Option<&str>,
        expected_k8s_node_name: Option<&str>,
    ) -> Result<FailedRecoveryPodAbsenceOutcome, SubstrateError> {
        let generation =
            ExecutionGeneration::new(generation).map_err(|error| SubstrateError::Failed {
                message: format!("invalid failed recovery generation: {error}"),
            })?;
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start failed recovery pod-absence transaction")?;
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(FailedRecoveryPodAbsenceOutcome::NotMatched);
        }

        // Clearing the pod UID stamps `pod_materialized_at` first if the row
        // held one, so the record that a pod ran outlives the UID.
        let cleared = k8s_execution_pod_tracking::clear_absent_recovery_pod(
            &mut tx,
            sandbox_id,
            generation,
            ActiveExecutionState::RecoveryFailed.as_str(),
            expected_pod_uid,
            expected_pod_ip,
            expected_k8s_node_name,
        )
        .await
        .db_context("failed to clear missing recovery pod metadata")?
        .is_some();
        if !cleared {
            tx.commit()
                .await
                .db_context("failed to commit unmatched pod-absence transaction")?;
            return Ok(FailedRecoveryPodAbsenceOutcome::NotMatched);
        }

        let recovered = self
            .recover_started_after_failed_recovery_in(&mut tx, sandbox_id, generation)
            .await?;
        if recovered
            && !self
                .finish_active_execution_generation_in(
                    &mut tx,
                    sandbox_id,
                    generation.get(),
                    ActiveExecutionState::RecoveryFailed.as_str(),
                )
                .await?
        {
            return Err(SubstrateError::Failed {
                message: "failed to retire pod-absent converged recovery execution".to_string(),
            });
        }

        tx.commit()
            .await
            .db_context("failed to commit failed recovery pod absence")?;
        if recovered {
            emit_started_suspend_recovery_event(
                sandbox_id,
                StartedSuspendRecoveryOperation::StartedRecoveryFailure,
            );
            Ok(FailedRecoveryPodAbsenceOutcome::ConvergedSuspended)
        } else {
            Ok(FailedRecoveryPodAbsenceOutcome::ClaimPreserved)
        }
    }

    pub(crate) async fn forget_pod_tracking_if_generation_and_attempt(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    ) -> Result<bool, SubstrateError> {
        self.finish_execution_and_clear_pod_tracking_if_generation(
            sandbox_id,
            generation,
            Some(activation_attempt_id),
            None,
            "forgotten",
            StartedSuspendRecoveryOperation::TerminalPodCleanup,
            PodTrackingCleanupCause::ExplicitTeardown,
            PlacementClock::Bump,
        )
        .await
        .map(PodTrackingCleanup::retired)
    }

    /// Whether the execution that names `pod_name` at `generation` is already
    /// retired (`active = FALSE`). A retired execution generation is final:
    /// every activation assignment requires `active`, generations are
    /// per-sandbox monotonic, and sandbox-manager refuses to start a retired
    /// generation's runtime. So a pod whose execution row reads retired
    /// belongs to no current or future runtime and is safe to delete under a
    /// UID precondition. Returns `false` when no such row exists, so a pod the
    /// store has no record of is never treated as retired.
    pub(crate) async fn execution_generation_retired(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_name: &str,
    ) -> Result<bool, SubstrateError> {
        pplx_space_sandbox_store::k8s_executions::generation_retired(
            &self.pool, sandbox_id, generation, pod_name,
        )
        .await
        .db_context("failed to read execution retirement")
    }

    pub(crate) async fn cleanup_replaced_pod_tracking_if_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<bool, SubstrateError> {
        self.finish_execution_and_clear_pod_tracking_if_generation(
            sandbox_id,
            generation,
            None,
            None,
            "replaced",
            StartedSuspendRecoveryOperation::StalePodReplacementCleanup,
            PodTrackingCleanupCause::ExplicitTeardown,
            PlacementClock::Bump,
        )
        .await
        .map(PodTrackingCleanup::retired)
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_execution_and_clear_pod_tracking_if_generation(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
        cleanup_guard: Option<CleanupGuard<'_>>,
        state: &str,
        recovery_operation: StartedSuspendRecoveryOperation,
        cause: PodTrackingCleanupCause,
        placement_clock: PlacementClock,
    ) -> Result<PodTrackingCleanup, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start pod tracking cleanup transaction")?;

        let Some((lifecycle, active_node_id, drain)) =
            Self::lock_sandbox_for_pod_teardown_in(&mut tx, sandbox_id).await?
        else {
            return Ok(PodTrackingCleanup::Unmatched);
        };

        let owner =
            if cause == PodTrackingCleanupCause::MissingPodObservation && state == "forgotten" {
                Self::suspend_or_v2_drain_owns_pod_teardown(&lifecycle, active_node_id.zip(drain))
            } else {
                None
            };
        match owner {
            None => {}
            Some(PodTeardownOwner::Suspend) => {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    generation,
                    "deferring generation-scoped pod tracking cleanup: suspend finalization owns \
                     this pod teardown"
                );
                return Ok(PodTrackingCleanup::Deferred(PodTeardownOwner::Suspend));
            }
            Some(owner @ PodTeardownOwner::NodeDrain(node_id)) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    node_id = %node_id,
                    generation,
                    lifecycle = %lifecycle,
                    drain = ?drain,
                    "sandbox pod is gone or terminal while its node's drain may be suspending \
                     it; keeping its execution active and the sandbox placed on the node until \
                     the drain's backup finalizes it or the node is undrained"
                );
                return Ok(PodTrackingCleanup::Deferred(owner));
            }
        }

        let (missing_pod_guard, activation_attempt_id) = match cleanup_guard {
            None => (None, activation_attempt_id),
            Some(CleanupGuard::Missing(obs, uid)) => (Some((obs, uid)), activation_attempt_id),
            Some(CleanupGuard::Revoked(rev, tok)) => {
                let kl = ((sandbox_id, generation), Some(lifecycle.as_str()));
                let chk = self.check_rev_in(&mut tx, kl, (rev, (tok, activation_attempt_id)));
                match chk.await? {
                    Ok(att) => (None, att),
                    Err(skip) => return Ok(skip),
                }
            }
        };
        if let Some((observed_row, expected_pod_uid)) = missing_pod_guard {
            // Lock the active execution row after `sandboxes` so missing-pod
            // retirement serializes behind any concurrent pod-tracking write
            // (`persist_pod_metadata`, `backfill_missing_pod_uid`) that holds
            // only the execution-row `FOR UPDATE` lock.
            let locked_pod = self
                .lock_tracked_pod_in(&mut tx, sandbox_id, generation)
                .await?;
            let what = "failed to query pod metadata for missing-pod cleanup";
            let current_row = pplx_space_sandbox_store::k8s_executions::active_execution_status(
                &mut tx,
                sandbox_id,
                super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
            )
            .await
            .db_context(what)?
            .map(ActiveExecutionStatusRow::try_from)
            .transpose()
            .map_err(|error| error.failed(what))?;
            let Some(current_row) = current_row else {
                return Ok(PodTrackingCleanup::Unmatched);
            };
            if super::super::is_suspended_lifecycle(&current_row.lifecycle) {
                return Ok(PodTrackingCleanup::Unmatched);
            }
            let Some(locked_pod) = locked_pod else {
                return Ok(PodTrackingCleanup::ExecutionChanged);
            };
            let in_flight_create =
                super::super::support::execution_pod_lookup_in_flight(current_row.state)
                    && !super::super::support::stale_restore_execution_create(
                        &current_row.lifecycle,
                        current_row.state,
                        current_row.create_age_expired,
                    );
            let same_ip =
                observed_row.pod_uid.is_none() && locked_pod.pod_ip == observed_row.pod_ip;
            let uid_matches = match locked_pod.pod_uid.as_deref() {
                Some(cur_uid) => Some(cur_uid) == expected_pod_uid,
                None => same_ip && locked_pod.updated_at == observed_row.updated_at,
            };
            if current_row.generation != observed_row.generation
                || current_row.pod_name != observed_row.pod_name
                || current_row.activation_attempt_id != observed_row.activation_attempt_id
                || current_row.route_activation_id != observed_row.route_activation_id
                || current_row.state != observed_row.state
                || in_flight_create
                || !uid_matches
            {
                return Ok(PodTrackingCleanup::ExecutionChanged);
            }
        }

        let finished = if let Some(activation_attempt_id) = activation_attempt_id {
            self.finish_active_execution_generation_attempt_in(
                &mut tx,
                sandbox_id,
                generation,
                activation_attempt_id,
                state,
            )
            .await?
        } else {
            self.finish_active_execution_generation_in(&mut tx, sandbox_id, generation, state)
                .await?
        };
        if !finished {
            tx.commit()
                .await
                .db_context("failed to commit pod tracking cleanup transaction")?;
            return Ok(PodTrackingCleanup::Unmatched);
        }

        // Create-cleanup abandonment is delete-shaped (a never-succeeded pod)
        // and passes `Bump`. A fenced retire passes `Preserve` for the reason
        // [`PlacementClock`] documents.
        self.clear_pod_tracking_in(&mut tx, sandbox_id, placement_clock)
            .await?;
        self.recover_markerless_restoring_after_execution_cleanup_in(&mut tx, sandbox_id)
            .await?;
        // Recovery relies on the active execution being retired in this same
        // transaction before the started-row check runs.
        let recovered_started = self
            .recover_started_after_suspend_cleanup_in(&mut tx, sandbox_id)
            .await?;

        tx.commit()
            .await
            .db_context("failed to commit pod tracking cleanup transaction")?;
        if recovered_started {
            tracing::info!(
                sandbox_id = %sandbox_id,
                "recovered started sandbox to suspended during generation-scoped pod tracking cleanup"
            );
            emit_started_suspend_recovery_event(sandbox_id, recovery_operation);
        }
        Ok(PodTrackingCleanup::Retired)
    }

    pub(super) async fn clear_pod_tracking_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        placement_clock: PlacementClock,
    ) -> Result<(), SubstrateError> {
        // A pool-claimed sandbox leaves its `claimed` slot row behind after
        // bind. Retiring it here with the execution keeps the stale-claimed
        // sweep's working set bounded by live capacity instead of delete
        // churn. No-op for non-pooled sandboxes and for `cleanup_pending`
        // slots (the failed-boot path still owns those).
        let slot_deleted =
            WarmPoolStore::delete_claimed_slot_for_retired_execution(&mut *tx, sandbox_id)
                .await
                .db_context("failed to delete claimed pool slot")?;
        if slot_deleted {
            tracing::info!(
                sandbox_id = %sandbox_id,
                path = "pod_tracking_clear",
                "deleted claimed pool slot inline with pod teardown"
            );
        }

        // The placement-clock bump is conditional: a recoverability-preserving
        // retire keeps `placement_changed_at` so the legacy snapshot-freshness
        // gate doesn't strand a markerless row's ready snapshot. See
        // [`PlacementClock`].
        let unplaced = match placement_clock {
            PlacementClock::Bump => {
                pod_tracking::unplace_after_pod_teardown(&mut *tx, sandbox_id).await
            }
            PlacementClock::Preserve => {
                pod_tracking::unplace_after_pod_teardown_preserving_placement_clock(
                    &mut *tx, sandbox_id,
                )
                .await
            }
        }
        .db_context("failed to mark sandbox unplaced")?;
        // The unplace refuses a `stopped` row, whose disk is on the node it
        // names; see `pod_tracking::unplace_after_pod_teardown`. Every caller
        // holds the row lock, so the row exists and that refusal is the only
        // way here. The drain's stopped evacuation releases the node itself,
        // with `release_stopped_evacuation_placement`.
        if !unplaced {
            tracing::debug!(
                sandbox_id = %sandbox_id,
                "kept the placement of a stopped sandbox after its pod teardown"
            );
        }
        Ok(())
    }

    pub(super) async fn recover_markerless_restoring_after_execution_cleanup_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        // Callers hold the sandbox row lock and retire the authoritative
        // execution earlier in this transaction. Execution creation takes the
        // same lock, so a successor cannot appear between this proof and commit.
        pod_tracking::recover_markerless_restoring_after_execution_cleanup(&mut *tx, sandbox_id)
            .await
            .db_context("failed to recover markerless restoring sandbox after execution cleanup")
    }

    pub(super) async fn recover_started_after_suspend_cleanup_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
    ) -> Result<bool, SubstrateError> {
        pod_tracking::recover_started_after_execution_retired(&mut *tx, sandbox_id)
            .await
            .db_context("failed to recover started sandbox with current suspend snapshot")
    }

    pub(super) async fn recover_started_after_failed_recovery_in(
        &self,
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        generation: ExecutionGeneration,
    ) -> Result<bool, SubstrateError> {
        pod_tracking::recover_started_after_failed_recovery(&mut *tx, sandbox_id, generation)
            .await
            .db_context("failed to recover started sandbox with current suspend snapshot")
    }
}
