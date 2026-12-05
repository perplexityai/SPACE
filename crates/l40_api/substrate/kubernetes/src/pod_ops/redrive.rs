//! Cross-node redrive of an unschedulable restore: scheduling-outcome waits,
//! the redrive claim and metric guards, and precondition rereads.

use super::*;

/// Result of a cross-node re-drive attempt on an `Unschedulable` source-pinned
/// restore pod.
pub(crate) enum RedriveOutcome {
    /// The pinned pod was confirmed unschedulable, torn down, and a source-less
    /// successor was created and persisted under the same generation.
    Redriven(Arc<SandboxPodView>),
    /// No successor from this attempt: the authoritative read found the pod
    /// bound after all (the caller's `Unschedulable` verdict was stale) or
    /// already replaced by a concurrent re-drive's successor (required pin
    /// absent), or a concurrent re-drive's successor POST won (this
    /// attempt's POST hit 409). The live pod drives the restore.
    /// `cross_node` distinguishes a retained cross-node successor / fallback
    /// bind from the original pinned pod binding on the source — the caller's
    /// placement metric must reflect what's running.
    PodRetained { cross_node: bool },
    /// Materialization ownership wasn't confirmed mid-flight: the claim reset
    /// or the successor's persist matched no row this attempt owns. Any
    /// successor this attempt created was discarded.
    OwnershipLost,
}

/// The `outcome` tag a finished re-drive attempt reports on
/// `sandbox.restore.redrive`.
fn redrive_metric_outcome(
    result: &Result<RedriveOutcome, SubstrateError>,
) -> crate::metrics::sandbox::restore::RedriveOutcome {
    use crate::metrics::sandbox::restore::RedriveOutcome as Metric;
    match result {
        Ok(RedriveOutcome::Redriven(_)) => Metric::Redriven,
        Ok(RedriveOutcome::PodRetained { .. }) => Metric::Retained,
        Ok(RedriveOutcome::OwnershipLost) => Metric::OwnershipLost,
        Err(_) => Metric::Failed,
    }
}

/// Emits exactly one `sandbox.restore.redrive` sample per re-drive attempt:
/// the recorded outcome when the attempt finishes, `dropped` when its future
/// is dropped (or unwinds) first.
struct RedriveMetricGuard {
    path: crate::metrics::sandbox::restore::RedrivePath,
    outcome: Option<crate::metrics::sandbox::restore::RedriveOutcome>,
}

impl Drop for RedriveMetricGuard {
    fn drop(&mut self) {
        crate::metrics::sandbox::restore::cross_node_redrive(
            self.path,
            self.outcome
                .unwrap_or(crate::metrics::sandbox::restore::RedriveOutcome::Dropped),
        );
    }
}

/// Classification of a pod re-read after its UID+resourceVersion preconditioned
/// re-drive delete was rejected with 409. A conflict only proves the RV moved;
/// this decides what actually changed so the re-drive can never retain a pod
/// that's gone (→ no successor) or bounce a still-impossible pod to the caller.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PreconditionReread {
    /// No pod at the name. A conflict does not imply a successor was created —
    /// a concurrent cleanup may have removed the pod. The re-drive must fall
    /// through to its successor POST (whose 409 handling resolves a concurrent
    /// creator), NOT retain a deleted pod.
    Absent,
    /// A live pod survives and drives the restore: bound (`cross_node` set by
    /// landing node vs the caller's source) or unpinned (a concurrent re-drive
    /// already installed a cross-node successor). Retain it.
    Retain { cross_node: bool },
    /// The same required-pinned pod is still unschedulable/undecided; only a
    /// status write bumped the RV. No concurrent winner is driving a successor,
    /// so retry the preconditioned delete with this fresh identity.
    RetryDelete {
        uid: String,
        resource_version: String,
    },
    /// A different required-pinned pod (e.g. a concurrent shortlist successor
    /// that has not yet bound) replaced the preconditioned predecessor. Defer
    /// rather than deleting or overwriting the successor's UID.
    ForeignPinned,
    /// Still required-pinned but the apiserver exposed no UID/RV to precondition
    /// on (not expected from a live GET). Defer rather than POST past a pod that
    /// may still exist.
    Indeterminate,
}

/// Whether a re-drive leaves `pod` in place: it has bound, or it lacks the
/// required pin because a concurrent re-drive already replaced it.
pub(super) fn redrive_retains(pod: &SandboxPodView) -> bool {
    matches!(
        scheduling_outcome_of(pod),
        Some(SchedulingOutcome::Scheduled { .. })
    ) || !pod.has_required_source_pin()
}

pub(super) fn classify_precondition_reread(
    now_live: Option<&SandboxPodView>,
    caller_source_node: Option<&str>,
    preconditioned_uid: &str,
) -> PreconditionReread {
    let Some(pod) = now_live else {
        return PreconditionReread::Absent;
    };
    match scheduling_outcome_of(pod) {
        // Bound: the pin landed after all. A shortlist pod keeps its required
        // pin whether it bound on the source or a fallback, so classify by the
        // landing node, not pin-presence.
        Some(SchedulingOutcome::Scheduled { node_name }) => PreconditionReread::Retain {
            cross_node: Some(node_name.as_str()) != caller_source_node,
        },
        // Not bound, pin gone: a concurrent re-drive's cross-node successor runs.
        _ if !pod.has_required_source_pin() => PreconditionReread::Retain { cross_node: true },
        // Not bound, still pinned: retry ONLY when it is the exact same pod UID.
        _ => match pod
            .uid()
            .map(str::to_owned)
            .zip(pod.resource_version().map(str::to_owned))
        {
            Some((uid, resource_version)) if uid == preconditioned_uid => {
                PreconditionReread::RetryDelete {
                    uid,
                    resource_version,
                }
            }
            Some(_) => PreconditionReread::ForeignPinned,
            None => PreconditionReread::Indeterminate,
        },
    }
}

/// Cancellation guard for the re-drive's post-delete window. The pinned pod
/// is already gone; if the request future is dropped (client disconnect,
/// shutdown) before the successor is persisted, a still-`creating` claim
/// would have nothing behind it and every retry would take the
/// create-in-flight early return until the 300s stale-create age expires.
/// Unless disarmed on normal completion, `Drop` spawns a best-effort recovery:
///
/// 1. Retire the claim. The retirement CASes on `creating + pod_uid IS NULL +
///    pod_ip IS NULL`, so a row that was materialized before the drop (the
///    persist won the race with the cancellation) is never touched.
/// 2. **Only if the retirement actually fired**, delete the same-name pod: the
///    cancellation may have hit after the successor POST succeeded, and
///    retiring the claim without removing that pod would leave a schedulable
///    pod with no active execution behind it. A no-op retirement means the
///    row owns whatever pod exists — leave it alone.
///
/// Both steps are additionally fenced on the activation-attempt identity and,
/// when present, the restore lease. A dropped leader can outlive its lease and
/// execution generations are reused by retries; either fence changing makes
/// the delayed cleanup a no-op before it can retire the successor's claim.
///
/// A successor that renders a runtime upgrade disarms the guard before its
/// create is sent: that pod's shim may boot the upgrade, so it and its claim
/// stay for the operation's retry.
pub(super) struct RedriveClaimGuard {
    handles: Option<(K8sStore, KubernetesState, TaskTracker)>,
    span: tracing::Span,
    sandbox_id: SandboxId,
    pod_name: String,
    generation: i64,
    claim_updated_at: time::OffsetDateTime,
    restore_lease_token: Option<Uuid>,
    activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    #[cfg(test)]
    pub(super) cleanup_done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl RedriveClaimGuard {
    /// Always armed: the re-drive constructs this only after resetting the
    /// execution row to `creating`, so the retirement CAS in `Drop` matches
    /// regardless of the (possibly stale `Created`) in-memory `claim.row.state`
    /// on the retry-recovery path. Arming off that stale state would leave a
    /// cancellation after the successor POST unable to clean the orphan up.
    pub(super) fn armed(
        store: &K8sStore,
        k8s: &KubernetesState,
        task_tracker: &TaskTracker,
        sandbox_id: SandboxId,
        claim: &SandboxExecutionClaim,
        claim_updated_at: time::OffsetDateTime,
        (restore_lease_token, activation_attempt_id): super::delete::RevOwn,
    ) -> Self {
        Self {
            handles: Some((store.clone(), k8s.clone(), task_tracker.clone())),
            span: tracing::Span::current(),
            sandbox_id,
            pod_name: claim.row.pod_name.clone(),
            generation: claim.row.generation,
            claim_updated_at,
            restore_lease_token,
            activation_attempt_id,
            #[cfg(test)]
            cleanup_done: None,
        }
    }

    fn disarm(&mut self) {
        self.handles = None;
    }
}

impl Drop for RedriveClaimGuard {
    fn drop(&mut self) {
        let Some((store, k8s, task_tracker)) = self.handles.take() else {
            return;
        };
        let sandbox_id = self.sandbox_id;
        let generation = self.generation;
        let claim_updated_at = self.claim_updated_at;
        let restore_lease_token = self.restore_lease_token;
        let activation_attempt_id = self.activation_attempt_id;
        let pod_name = std::mem::take(&mut self.pod_name);
        #[cfg(test)]
        let cleanup_done = self.cleanup_done.take();
        tracing::warn!(
            sandbox_id = %sandbox_id,
            generation,
            "re-drive dropped mid-flight; retiring creating claim in background"
        );
        let span = tracing::info_span!(parent: &self.span, "substrate.wake.redrive_cleanup", sandbox_id = %sandbox_id, generation);
        task_tracker.spawn(
            async move {
                #[cfg(test)]
                let _cleanup_done = cleanup_done;
                let own = (restore_lease_token, activation_attempt_id);
                let ab = ((sandbox_id, generation), own, Some(claim_updated_at));
                let retired = match store.abandon_claim_at(ab).await {
                    Ok(retired) => retired,
                    Err(err) => {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            generation,
                            error = %err,
                            "failed to retire creating claim after cancelled re-drive"
                        );
                        return;
                    }
                };
                if !retired {
                    // The persist won: the row owns the pod. Nothing to clean.
                    return;
                }
                // The claim was still unmaterialized — any same-name pod is this
                // generation's successor POSTed just before the drop; without an
                // active execution it must not run.
                if let Err(err) = delete_sandbox_pod_with_throttle_retry(
                    &k8s,
                    &pod_name,
                    "redrive_cancel_cleanup",
                )
                .await
                    && !is_not_found_error(&err)
                {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %pod_name,
                        generation,
                        error = %err,
                        "failed to delete orphaned successor after cancelled re-drive"
                    );
                }
            }
            .instrument(span),
        );
    }
}

type RedriveOwn = (Option<Uuid>, Option<SandboxActivationAttemptId>);
type RedriveCtx = (SandboxId, i64, time::OffsetDateTime, SandboxLifecycle);
type RedriveArg = (RedriveCtx, RedriveOwn);
pub(super) type RedrivePod<'a> = (bool, RedriveArg, (&'a str, &'a SandboxPodView));
type Redrive409<'a, 'b> = (RedriveArg, (&'a str, Option<&'a str>, &'b mut bool));
type FailKey = ((SandboxId, i64, time::OffsetDateTime), RedriveOwn);
type CleanFail<'a> = (FailKey, (&'a str, SandboxPodView, SubstrateError));
type SubRes<T> = Result<T, SubstrateError>;
fn live_pod(p: &SandboxPodView) -> bool {
    !p.is_deleting() && !p.is_terminal()
}
impl KubernetesSubstrate {
    /// Watch a freshly-created source-pinned restore pod for the scheduler's
    /// first placement decision, bounded by `budget`. Returns as soon as the
    /// pod is bound (`spec.nodeName` set) or marked `Unschedulable`, riding the
    /// shared reflector's event signal (no apiserver polling). A required
    /// single-node pin resolves in one scheduling cycle, so the common cases
    /// return well under `budget`. On budget exhaustion it does one
    /// authoritative apiserver GET; a pod that is *still undecided* (or gone)
    /// returns `None`. Undecided is deliberately NOT coerced to
    /// `Unschedulable`: only an explicit `PodScheduled=False/Unschedulable`
    /// verdict justifies tearing down the pin. A scheduler that is slow or
    /// wedged delays unpinned pods just the same, so re-driving cross-node on
    /// "no decision yet" would burn the locality this feature exists to keep
    /// while gaining nothing — the caller instead proceeds to the readiness
    /// wait, and retries / the transient-lifecycle sweeper bound a pod that
    /// never gets a decision.
    pub(super) async fn await_scheduling_outcome(
        &self,
        pod_name: &str,
        budget: Duration,
    ) -> Result<Option<SchedulingOutcome>, SubstrateError> {
        let deadline = Instant::now() + budget;
        // Against a lagging scheduler this loop re-checks about every
        // `REFLECTOR_WAIT_BUDGET`, plus once per event for this pod; each check
        // is a store lookup plus an `Arc` bump, and the classifier reads only
        // the view's node name and unschedulable verdict.
        loop {
            if let Some(pod) = self.lookup_sandbox_pod(pod_name)
                && let Some(outcome) = scheduling_outcome_of(&pod)
            {
                return Ok(Some(outcome));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let _ = self
                .pod_events
                .wait_for(pod_name, remaining.min(self.budgets.reflector_wait))
                .await;
        }
        let pod = fetch_sandbox_pod_uncached(&self.k8s, pod_name)
            .await
            .map_err(|err| {
                kube_error_for_substrate("failed to read pod while awaiting scheduling", err)
            })?;
        Ok(pod.as_deref().and_then(scheduling_outcome_of))
    }

    /// [`Self::redrive_unschedulable_restore_cross_node`], recording the
    /// attempt's outcome on `sandbox.restore.redrive`. Both call sites go
    /// through here so the counter sees every attempt, including the ones
    /// that return before any placement sample is emitted.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn redrive_unschedulable_restore_cross_node_recorded(
        &self,
        path: crate::metrics::sandbox::restore::RedrivePath,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
        claim_lifecycle: SandboxLifecycle,
        (caller_source_node, predecessor_uid): (Option<&str>, Option<&str>),
        suspend_restore_storage_uri: Option<&str>,
        restore_lease_token: Option<Uuid>,
        client_id: Option<&ClientId>,
        runtime_upgrade: Option<&super::super::pod_runtime_upgrade::PodUpgrade>,
    ) -> Result<RedriveOutcome, SubstrateError> {
        let mut metric = RedriveMetricGuard {
            path,
            outcome: None,
        };
        let result = self
            .redrive_unschedulable_restore_cross_node(
                sandbox,
                claim,
                claim_lifecycle,
                (caller_source_node, predecessor_uid),
                suspend_restore_storage_uri,
                restore_lease_token,
                client_id,
                runtime_upgrade,
            )
            .await;
        metric.outcome = Some(redrive_metric_outcome(&result));
        result
    }

    pub(super) async fn persist_redrive_pod(&self, a: RedrivePod<'_>) -> SubRes<Option<()>> {
        let (skip0, ((id, g, mut ts, lc), own), (pod_name, pod)) = a;
        let pm = K8sStore::persist_materialized_pod_metadata_owned;
        let (st, pu, mut cur) = (&self.store, pod.uid(), pod.clone());
        let mut ip = assigned_pod_ip(&cur)?.map(|x| x.to_string());
        for step in usize::from(skip0)..3 {
            if step > 0 {
                let ok = |s: Option<&str>| ip.as_deref().is_none_or(|w| s == Some(w));
                let t = match st.redrive_adopt(((id, g, lc), own, pu)).await? {
                    Some((_, Some(st_ip))) if ok(st_ip.as_deref()) => return Ok(Some(())),
                    Some((t, _)) => t,
                    None => return Ok(None),
                };
                let f = fetch_sandbox_pod_uncached(&self.k8s, pod_name).await;
                let live = f.map_err(|e| kube_error_for_substrate("verify pod", e))?;
                let Some(p) = live.filter(|p| live_pod(p) && pu.is_some() && p.uid() == pu) else {
                    return Ok(None);
                };
                ip = assigned_pod_ip(&p)?.map(|x| x.to_string());
                (ts, cur) = (t, (*p).clone());
            }
            let c = cur.client_id();
            let pod_meta = (cur.uid(), ip.as_deref(), c.as_ref());
            let r = pm(st, id, (g, ts), lc, own, pod_meta);
            if r.await?.is_some() {
                return Ok(Some(()));
            }
        }
        Ok(None)
    }
    async fn resolve_redrive_409(&self, a: Redrive409<'_, '_>) -> SubRes<RedriveOutcome> {
        use SchedulingOutcome::Scheduled;
        let (arg, (pod_name, src, may_abandon)) = a;
        let inf = SubstrateError::restore_in_flight;
        let Ok(now) = fetch_sandbox_pod_uncached(&self.k8s, pod_name).await else {
            *may_abandon = false;
            return Err(inf(format!("re-drive 409; {pod_name} unconfirmed")));
        };
        let Some(ex) = now.as_deref().filter(|p| live_pod(p) && redrive_retains(p)) else {
            *may_abandon = !now.as_deref().is_some_and(live_pod);
            let m = format!("deferring restore: pod {pod_name} ({}); retry", (arg.0).0);
            return Err(SubstrateError::Unavailable { message: m });
        };
        let cross_node = match scheduling_outcome_of(ex) {
            Some(Scheduled { node_name: n }) => Some(n.as_str()) != src,
            _ => !ex.has_required_source_pin(),
        };
        use RedriveOutcome::{OwnershipLost as Lost, PodRetained};
        let m = |e| inf(format!("{e}; pod {pod_name} may be live"));
        match self.persist_redrive_pod((false, arg, (pod_name, ex))).await {
            Ok(Some(())) => Ok(PodRetained { cross_node }),
            r => (*may_abandon = false, r.map(|_| Lost).map_err(m)).1,
        }
    }
    async fn cleanup_failed_redrive(&self, a: CleanFail<'_>) -> SubRes<RedriveOutcome> {
        use super::delete::RevokedFinalizer::AbandonClaim;
        use {K8sBlockingDeleteOutcome as D, RedriveOutcome::*};
        let (k @ ((id, g, _), own), (pod_name, pod, e)) = a;
        let (inf, pfx) = (SubstrateError::restore_in_flight, format!("{e}; "));
        let rsn = "materialization_persistence_failure";
        let op = ((pod_name, rsn, pfx.as_str()), &pod);
        match self.fence_del_created((k, op), AbandonClaim).await? {
            None => match self.live_pod_tracked(id, pod.uid()).await {
                Ok(true) => Ok(Redriven(Arc::new(pod))),
                Ok(false) => Ok(OwnershipLost),
                Err(s) => Err(inf(format!("{pfx}{s}"))),
            },
            Some((uid, ft, Ok(D::Deleted | D::NotFound), mut guard)) => {
                let ab = self.store.abandon_claim_at(((id, g), own, Some(ft)));
                ab.await.map_err(|ae| inf(format!("{pfx}{ae}")))?;
                guard.disarm();
                self.store.clear_revoked_pod(id, g, uid.as_str());
                Err(e)
            }
            Some((_, _, Ok(D::PreconditionFailed), _)) => Err(e),
            Some(_) => Err(inf(format!("{pfx}{pod_name}"))),
        }
    }

    /// Tear down a source-pinned restore pod that came back `Unschedulable` and
    /// re-create it cross-node under the same generation. Shared by the
    /// fresh-create watch and the retry path: an interrupted create can leave a
    /// pinned pod that a retry would otherwise reuse forever, so the retry
    /// re-drives it here instead.
    ///
    /// Two safety properties are enforced here rather than at the call sites:
    ///
    /// * **The destructive delete never trusts the reflector.** Both callers
    ///   observed `Unschedulable` (possibly from cache); an authoritative GET
    ///   re-checks the live pod first, and a pod that has since bound is left
    ///   alone (`PodRetained`). Reflector staleness is unbounded, so a
    ///   cached verdict alone could tear down a pod whose VM is already
    ///   restoring on the source. After the GET only the benign ms-scale bind
    ///   race remains: a pod bound in that window has no IP/VM yet, and the
    ///   blocking delete removes it before the successor is created.
    /// * **Source provenance survives the re-drive.** The successor keeps the
    ///   wedged pod's `suspend-restore-source-node` annotation (the node whose
    ///   local bytes are trusted) while rendering **no** scheduling affinity.
    ///   Dropping it entirely would poison a later retry: `suspend_restore_plan`
    ///   prefers the live pod's annotations, and without them it falls back to
    ///   `restore_source_node_name`, which reads placement — by then the
    ///   *destination* node — so sbx-mgr there could trust stale local bytes of
    ///   an older restore instead of the selected snapshot URI. When the pod is
    ///   already gone (a concurrent re-drive deleted it first, but this request
    ///   wins the successor POST), `caller_source_node` — the caller's plan
    ///   source, derived while the pinned pod still existed — is the fallback
    ///   provenance, so that interleaving cannot strip the annotation either.
    ///
    /// The blocking delete confirms absence before the same-name re-POST so it
    /// can't 409.
    #[allow(clippy::too_many_arguments)]
    async fn redrive_unschedulable_restore_cross_node(
        &self,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
        claim_lifecycle: SandboxLifecycle,
        (caller_source_node, predecessor_uid): (Option<&str>, Option<&str>),
        suspend_restore_storage_uri: Option<&str>,
        restore_lease_token: Option<Uuid>,
        // The label of the successor pod: the client of the activation that
        // drives this re-drive.
        client_id: Option<&ClientId>,
        runtime_upgrade: Option<&super::super::pod_runtime_upgrade::PodUpgrade>,
    ) -> Result<RedriveOutcome, SubstrateError> {
        let pod_name = &claim.row.pod_name;
        let activation_attempt_id = claim.row.activation_attempt_id;
        let live = fetch_sandbox_pod_uncached(&self.k8s, pod_name)
            .await
            .map_err(|err| {
                kube_error_for_substrate("failed to re-verify pod before cross-node re-drive", err)
            })?;
        // Tear down only the pinned predecessor the caller believed it saw:
        // a bound pod (stale caller verdict) or a pod without the required pin
        // (a concurrent re-drive already replaced it with a same-name
        // successor) is left alone.
        let expected_pred_uid = predecessor_uid.or(claim.row.pod_uid.as_deref());
        let live_identity = match live.as_ref() {
            Some(pod) if redrive_retains(pod) => {
                tracing::info!(
                    sandbox_id = %sandbox.id,
                    pod_name = %pod_name,
                    generation = claim.row.generation,
                    "live pod bound or already re-driven before teardown; leaving it in place"
                );
                // Bound: classify by the landing node — a shortlist pod keeps
                // its required pin whether it bound on the source or a
                // fallback, so pin-presence alone cannot distinguish them.
                // Unbound with the pin absent: a concurrent re-drive's
                // cross-node successor is running instead.
                let cross_node = match scheduling_outcome_of(pod) {
                    Some(SchedulingOutcome::Scheduled { node_name }) => {
                        Some(node_name.as_str()) != caller_source_node
                    }
                    _ => !pod.has_required_source_pin(),
                };
                return Ok(RedriveOutcome::PodRetained { cross_node });
            }
            Some(pod) => {
                let Some((uid, rv)) = pod
                    .uid()
                    .map(str::to_owned)
                    .zip(pod.resource_version().map(str::to_owned))
                else {
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "deferring restore: unschedulable source-pinned pod {pod_name} for \
                             sandbox {} exposed no identity to precondition on; retry",
                            sandbox.id
                        ),
                    });
                };
                if expected_pred_uid.is_some_and(|exp| exp != uid) {
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "deferring restore: source-pinned pod {pod_name} for sandbox {} \
                             changed identity before cross-node re-drive; retry",
                            sandbox.id
                        ),
                    });
                }
                Some((uid, rv))
            }
            None => None,
        };
        // The wedged pod's annotation is the authoritative source-node
        // provenance; the DB derivation is placement-based and unreliable once
        // pods start moving. When the pod is already gone (concurrent delete),
        // fall back to the caller's plan source — derived while the pinned pod
        // still carried the annotation — so a successor this request creates
        // never ships without provenance.
        let source_node_annotation: Option<String> = live
            .as_ref()
            .and_then(|pod| pod.annotation(SandboxPodKey::SuspendRestoreSourceNode))
            .filter(|value| !value.trim().is_empty())
            .map(str::to_owned)
            .or_else(|| caller_source_node.map(str::to_string));
        // UID + resourceVersion preconditioned delete: it can only remove the
        // exact pod *state* inspected above. A same-name successor created in
        // the GET->DELETE window has a different UID; a concurrent scheduler
        // bind of the SAME pod keeps the UID but bumps the resourceVersion —
        // both are rejected with a 409 precondition failure instead of tearing
        // down a pod that may already be starting its VM. When the GET found no
        // pod there is nothing of ours to tear down and **no delete runs at
        // all**; if a successor appears before our POST, the 409 step-aside
        // below retains it.
        let deleted_uid = live_identity.as_ref().map(|(u, _)| u.clone());
        if let Some(mut delete_identity) = live_identity {
            let mut precondition_retries = 0usize;
            loop {
                // Clone the identity for this attempt so the RetryDelete arm can
                // reassign `delete_identity` without aliasing a borrow held
                // across the `.await`. Bounded, so the clone cost is negligible.
                let (uid, resource_version) = delete_identity.clone();
                match self
                    .delete_sandbox_pod_for_redrive(pod_name, &uid, &resource_version)
                    .await
                {
                    Ok(K8sBlockingDeleteOutcome::Deleted | K8sBlockingDeleteOutcome::NotFound) => {
                        break;
                    }
                    Ok(K8sBlockingDeleteOutcome::PreconditionFailed) => {
                        // The pod changed under us: replaced, bound, or a
                        // status-only RV bump. Re-read once and classify; never
                        // tear down blind on a conflict.
                        let now_live = fetch_sandbox_pod_uncached(&self.k8s, pod_name)
                            .await
                            .map_err(|err| {
                                kube_error_for_substrate(
                                    "failed to re-classify pod after delete precondition \
                                         rejection",
                                    err,
                                )
                            })?;
                        match classify_precondition_reread(
                            now_live.as_deref(),
                            caller_source_node,
                            &uid,
                        ) {
                            // Absent: a conflict does not prove a successor
                            // exists. Fall through to the successor POST (its
                            // own 409 handling steps aside for a real creator)
                            // rather than retain a deleted pod.
                            PreconditionReread::Absent => {
                                tracing::info!(
                                    sandbox_id = %sandbox.id,
                                    pod_name = %pod_name,
                                    generation = claim.row.generation,
                                    "pinned pod gone after preconditioned delete rejection; \
                                     re-creating cross-node successor"
                                );
                                break;
                            }
                            // A live pod (bound, or an unpinned concurrent
                            // successor) drives the restore.
                            PreconditionReread::Retain { cross_node } => {
                                tracing::info!(
                                    sandbox_id = %sandbox.id,
                                    pod_name = %pod_name,
                                    generation = claim.row.generation,
                                    cross_node,
                                    "pod bound or already re-driven under preconditioned delete; \
                                     leaving it in place"
                                );
                                return Ok(RedriveOutcome::PodRetained { cross_node });
                            }
                            // Same required-pinned pod, only the RV moved (a
                            // status write). Retry the preconditioned delete
                            // with the fresh identity — do NOT bounce the caller
                            // back onto the same impossible pod.
                            PreconditionReread::RetryDelete {
                                uid,
                                resource_version,
                            } => {
                                precondition_retries += 1;
                                if precondition_retries >= REDRIVE_PRECONDITION_RETRY_ATTEMPTS {
                                    tracing::warn!(
                                        sandbox_id = %sandbox.id,
                                        pod_name = %pod_name,
                                        generation = claim.row.generation,
                                        precondition_retries,
                                        "deferring cross-node re-drive: unschedulable source-pinned \
                                         pod kept changing resourceVersion under preconditioned \
                                         delete; retry"
                                    );
                                    return Err(SubstrateError::Unavailable {
                                        message: format!(
                                            "deferring restore: unschedulable source-pinned pod \
                                             {pod_name} for sandbox {} kept changing \
                                             resourceVersion; retry",
                                            sandbox.id
                                        ),
                                    });
                                }
                                delete_identity = (uid, resource_version);
                                continue;
                            }
                            PreconditionReread::ForeignPinned => {
                                return Err(SubstrateError::Unavailable {
                                    message: format!(
                                        "deferring restore: source-pinned pod {pod_name} for \
                                         sandbox {} was replaced during preconditioned delete; \
                                         retry",
                                        sandbox.id
                                    ),
                                });
                            }
                            PreconditionReread::Indeterminate => {
                                return Err(SubstrateError::Unavailable {
                                    message: format!(
                                        "deferring restore: unschedulable source-pinned pod \
                                         {pod_name} for sandbox {} exposed no identity to \
                                         precondition on; retry",
                                        sandbox.id
                                    ),
                                });
                            }
                        }
                    }
                    outcome => {
                        tracing::warn!(
                            sandbox_id = %sandbox.id,
                            pod_name = %pod_name,
                            generation = claim.row.generation,
                            ?outcome,
                            "deferring in-request cross-node re-drive: unschedulable source-pinned \
                             pod not confirmed gone; retry"
                        );
                        return Err(SubstrateError::Unavailable {
                            message: format!(
                                "deferring restore: unschedulable source-pinned pod {pod_name} for \
                                 sandbox {} not confirmed gone; retry",
                                sandbox.id
                            ),
                        });
                    }
                }
            }
        }

        // The pinned pod's UID was persisted before the scheduler ruled it
        // Unschedulable, so the row is `created` (pod_ip NULL) even though that
        // pod is now deleted. Reset it to `creating` before building the
        // successor: the cleanup below (guard + failure handler) retires only a
        // `creating` claim, so this reset is what makes a drop or failure
        // mid-re-drive tear the successor down instead of stranding it. It is a
        // hard prerequisite, not best-effort — proceed only on a confirmed
        // reset:
        //   * `Err`: the row is still `created`; POSTing a successor now would
        //     reopen the orphan gap, so fail retryably before creating one.
        //   * `Ok(false)`: a concurrent winner already materialized the row, or
        //     this attempt lost the restore-lease fence — step aside.
        let claim_updated_at = match self
            .store
            .reset_active_execution_to_creating_at(
                sandbox.id,
                claim.row.generation,
                restore_lease_token,
                activation_attempt_id,
                deleted_uid.as_deref().or(expected_pred_uid),
            )
            .await
        {
            Ok(Some(ts)) => ts,
            Ok(None) => {
                tracing::info!(
                    sandbox_id = %sandbox.id,
                    pod_name = %pod_name,
                    generation = claim.row.generation,
                    "cross-node re-drive stepping aside: create-claim reset matched no \
                     unmaterialized row (materialized by a concurrent winner or lease lost)"
                );
                return Ok(RedriveOutcome::OwnershipLost);
            }
            Err(err) => return Err(err),
        };

        // Everything past the confirmed delete + reset runs under one failure
        // handler: the pinned pod is gone and the row is `creating`, so an error
        // below (context rebuild, POST, persist) would otherwise leave a
        // `creating` claim with no pod behind it — and every subsequent ensure
        // call would take the create-in-flight early return until the stale-
        // create age (300s) expires. On failure the unmaterialized claim is
        // retired so an immediate retry re-creates instead of stalling. The
        // guard covers the path the failure handler cannot: the request future
        // being *dropped* (client disconnect) mid-block, which skips every
        // handler below. Always armed — the reset just guaranteed `creating`,
        // so the retirement CAS matches even when `claim.row.state` is a stale
        // `Created` from the retry-recovery path.
        let mut claim_guard = RedriveClaimGuard::armed(
            &self.store,
            &self.k8s,
            &self.task_tracker,
            sandbox.id,
            claim,
            claim_updated_at,
            (restore_lease_token, activation_attempt_id),
        );
        // Set once a create rendering a runtime upgrade is sent: its pod may
        // exist and its shim may be booting the upgrade or rolling it back,
        // so from then on no failure or cancellation deletes the pod or
        // retires its claim. The claim stays `creating`, and a retry of the
        // operation hydrates the pod it finds at the claim's name, or creates
        // it when none is there, and reads the upgrade's outcome, as after the
        // fresh create's persistence failure. One exception: a persist that
        // finds this materialization's ownership revoked (`Ok(None)` below)
        // still revokes and deletes the pod. That's safe because
        // another activation owns the execution, so nothing of this attempt
        // waits on the pod, and the node's settle rolls back a boot the
        // delete interrupts.
        let mut upgrade_pod_sent = false;
        let mut may_abandon_claim = true;
        let redrive_result: Result<RedriveOutcome, SubstrateError> = async {
            // Build the successor context directly: keep the portable S3
            // snapshot and the source-node annotation (provenance for later
            // retries and for sbx-mgr's local-bytes trust check), but render no
            // *source-node* affinity — no pin, no shortlist, no preference — so
            // the successor schedules anywhere the boundary allows. It does
            // still carry the node-group boundary once that gate is on, which
            // is the point: "anywhere" means anywhere in the candidate set, not
            // anywhere in the fleet.
            // `parse_pod_create_context` can't express "source as annotation
            // only" — it always pairs a known source with a placement pin.
            let cross_node_context = PodCreateContext::Restore(RestoreContext::UserRestore {
                suspend_restore_storage_uri,
                suspend_restore_source_node: source_node_annotation.as_deref(),
                direct_node_name: None,
                preferred_node_name: None,
                // The successor renders this materialization's upgrade, if
                // any. The predecessor it replaces was never bound to a node,
                // so no shim ran whatever upgrade that pod carried.
                runtime_upgrade,
            });
            let auto_lifecycle = self
                .store
                .auto_lifecycle_policy_after_claim(sandbox.id)
                .await?;
            let auto_lifecycle_json =
                serde_json::to_string(&auto_lifecycle).map_err(|err| SubstrateError::Failed {
                    message: format!("failed to serialize auto lifecycle policy: {err}"),
                })?;
            let network_policy = self.effective_network_policy_for_sandbox(sandbox).await?;
            let network_policy_json =
                serde_json::to_string(&network_policy).map_err(|err| SubstrateError::Failed {
                    message: format!("failed to serialize network policy: {err}"),
                })?;
            ensure_network_policy_annotation_size(&network_policy_json)?;
            let sandbox_owner = self.store.sandbox_owner_for_user(sandbox.user_id);
            // Inside the guard's block on purpose: a resolution failure here
            // retires the reset claim through `RedriveClaimGuard` rather than
            // leaving a `creating` row with no pod behind it.
            let node_group_placement = self
                .resolve_node_group_placement(sandbox, &cross_node_context)
                .await?;
            let environment = self
                .resolve_pod_environment(sandbox, &cross_node_context)
                .await?;

            if runtime_upgrade.is_some() {
                upgrade_pod_sent = true;
                claim_guard.disarm();
            }
            let g = claim.row.generation;
            let c0 = (sandbox.id, g, claim_updated_at, claim_lifecycle);
            let rarg = (c0, (restore_lease_token, activation_attempt_id));
            let cross_node_pod = match create_sandbox_pod(
                &self.k8s,
                self.sandbox_pod_request(
                    sandbox,
                    &claim.row,
                    SandboxPodRequestInputs {
                        sandbox_owner: &sandbox_owner,
                        auto_lifecycle_json: &auto_lifecycle_json,
                        network_policy_json: &network_policy_json,
                        node_group_placement: node_group_placement.placement(),
                        environment,
                        client_id,
                    },
                    cross_node_context,
                ),
            )
            .await
            {
                Ok(pod) => pod,
                // A concurrent re-drive won the POST race — its successor owns
                // the name. Step aside rather than fail: the failure handler
                // below would retire the shared still-unmaterialized claim,
                // making the winner's persist no-op and the winner delete its
                // own freshly-created pod.
                Err(kube::Error::Api(response)) if response.code == 409 => {
                    upgrade_pod_sent = false;
                    claim_guard.disarm();
                    let pn = pod_name.as_str();
                    let c = (pn, caller_source_node, &mut may_abandon_claim);
                    return self.resolve_redrive_409((rarg, c)).await;
                }
                Err(err) if upgrade_pod_sent && !create_rejected_by_api_server(&err) => {
                    return Err(SubstrateError::restore_in_flight(format!(
                        "failed to re-create restore pod cross-node: {err}; Kubernetes may have \
                     committed pod {pod_name}, which carries the runtime upgrade, so it and \
                     its execution are kept for a retry"
                    )));
                }
                Err(err) => {
                    // A create the API server refused left no pod, so the
                    // claim is retired below as for a successor without an
                    // upgrade.
                    upgrade_pod_sent = false;
                    return Err(SubstrateError::Failed {
                        message: format!("failed to re-create restore pod cross-node: {err}"),
                    });
                }
            };

            use RedriveOutcome::{OwnershipLost, Redriven};
            let own = (restore_lease_token, activation_attempt_id);
            let pr = self.persist_redrive_pod((false, rarg, (pod_name, &cross_node_pod)));
            match pr.await {
                Ok(Some(())) => Ok(Redriven(Arc::new(cross_node_pod))),
                Ok(None) => {
                    // Materialization ownership was revoked between the two
                    // creates; drop the cross-node pod we just made and let the
                    // winner drive. Also for a pod carrying a runtime upgrade:
                    // the winner owns the execution, and the node's settle
                    // rolls back a boot this delete interrupts.
                    may_abandon_claim = false;
                    claim_guard.disarm();
                    let k = ((sandbox.id, pod_name.as_str(), g), None);
                    let a = (k, &cross_node_pod, claim_updated_at, own);
                    self.del_revoked_pod(a).await.map(|()| OwnershipLost)
                }
                Err(error) if upgrade_pod_sent => {
                    may_abandon_claim = false;
                    claim_guard.disarm();
                    Err(SubstrateError::restore_in_flight(format!(
                        "{error}; cross-node restore pod {pod_name} carries the runtime upgrade \
                     and may be running it, so it and its execution are kept for a retry"
                    )))
                }
                Err(e) => {
                    may_abandon_claim = false;
                    claim_guard.disarm();
                    let k = ((sandbox.id, g, claim_updated_at), own);
                    self.cleanup_failed_redrive((k, (pod_name, cross_node_pod, e)))
                        .await
                }
            }
        }
        .await;
        // Reached only when the block ran to completion; a drop mid-block
        // leaves the guard armed, unless an upgrade's create was sent, and
        // its `Drop` retires the claim.
        claim_guard.disarm();

        match redrive_result {
            Err(err) if upgrade_pod_sent => Err(err),
            Ok(outcome) => {
                if matches!(outcome, RedriveOutcome::Redriven(_)) {
                    tracing::info!(
                        sandbox_id = %sandbox.id,
                        pod_name = %pod_name,
                        generation = claim.row.generation,
                        "source-pinned restore was Unschedulable; re-drove cross-node in-request"
                    );
                }
                Ok(outcome)
            }
            Err(err) => {
                // The pinned pod is deleted, any successor was torn down inside
                // the block, and the reset left the row `creating` — retire it
                // (best-effort) so the next retry re-creates immediately instead
                // of stalling on the create-in-flight early return. The
                // retirement CASes on `creating + pod_uid IS NULL + pod_ip IS
                // NULL`, so a row a concurrent attempt already materialized is
                // never touched.
                let k = (sandbox.id, claim.row.generation);
                let (st, a) = (&self.store, claim.row.activation_attempt_id);
                let r = st.abandon_claim_at((k, (restore_lease_token, a), Some(claim_updated_at)));
                if may_abandon_claim && let Err(abandon_error) = r.await {
                    tracing::warn!(
                        sandbox_id = %sandbox.id,
                        generation = claim.row.generation,
                        error = %abandon_error,
                        "failed to retire creating claim after cross-node re-drive failure"
                    );
                }
                Err(err)
            }
        }
    }
}
