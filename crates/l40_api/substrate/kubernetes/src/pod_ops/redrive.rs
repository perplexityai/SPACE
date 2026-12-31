//! Cross-node redrive of an unschedulable restore: scheduling-outcome waits,
//! the redrive claim and metric guards, and precondition rereads.

use super::*;
use crate::pod_policy_ref::PodBuildIdentity;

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
    PodRetained {
        pod: Arc<SandboxPodView>,
        cross_node: bool,
    },
    /// Materialization ownership wasn't confirmed mid-flight: the claim reset
    /// or the successor's persist matched no row this attempt owns. Any
    /// successor this attempt created was discarded.
    OwnershipLost,
}

pub(crate) type RedriveSource<'a> = (Option<&'a str>, Option<&'a str>, Option<&'a str>);
pub(crate) type RedriveCaller<'a> = (
    Option<Uuid>,
    Option<&'a ClientId>,
    Option<&'a super::super::pod_runtime_upgrade::PodUpgrade>,
);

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
    /// The pod at the name is terminating (`deletionTimestamp` set) or in a
    /// terminal phase (`Failed` / `Succeeded`). Defer so neither a dying pod is
    /// retained nor a blind successor POST races its removal.
    NonLive,
    /// The same required-pinned pod is still unschedulable; only a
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
    /// Still required-pinned with an undecided verdict, or the apiserver
    /// exposed no UID/RV to precondition on. Defer rather than POST past a pod
    /// that may still exist.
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
    if !live_pod(pod) {
        return PreconditionReread::NonLive;
    }
    match scheduling_outcome_of(pod) {
        // Bound: the pin landed after all. A shortlist pod keeps its required
        // pin whether it bound on the source or a fallback, so classify by the
        // landing node, not pin-presence.
        Some(SchedulingOutcome::Scheduled { node_name }) => PreconditionReread::Retain {
            cross_node: Some(node_name.as_str()) != caller_source_node,
        },
        // Not bound, pin gone: a concurrent re-drive's cross-node successor runs.
        _ if !pod.has_required_source_pin() => PreconditionReread::Retain { cross_node: true },
        // Not bound, still pinned and Unschedulable: retry ONLY on the same UID.
        Some(SchedulingOutcome::Unschedulable) => match pod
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
        // Still pinned with an undecided verdict: defer on the same UID, or
        // report a foreign pinned replacement.
        None => match pod.uid() {
            Some(uid) if uid != preconditioned_uid => PreconditionReread::ForeignPinned,
            _ => PreconditionReread::Indeterminate,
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
/// 1. Resolve any pod UID to clean up from `RedriveGuardPod`: `NotSent` retires
///    only when `pod_name` is absent (`None`); `InFlight` leaves the claim if
///    the `POST` hasn't appeared yet or carries a runtime upgrade, and adopts
///    its UID otherwise; `Created(Some(uid))` targets that exact UID.
/// 2. Retire the claim via `abandon_claim_at` (`creating + pod_uid IS NULL +
///    pod_ip IS NULL + updated_at == claim_updated_at`), then issue a
///    UID-fenced `DELETE` if `del_uid` was resolved.
///
/// Both steps are additionally fenced on the activation-attempt identity and,
/// when present, the restore lease. A dropped leader can outlive its lease and
/// execution generations are reused by retries; either fence changing makes
/// the delayed cleanup a no-op before it can retire the successor's claim.
///
/// A successor that renders a runtime upgrade disarms the guard before its
/// create is sent: that pod's shim may boot the upgrade, so it and its claim
/// stay for the operation's retry.
#[derive(Clone, Debug)]
pub(super) enum RedriveGuardPod {
    NotSent,
    InFlight,
    Created(Option<PodUid>),
}

pub(super) struct RedriveClaimGuard {
    sub: Option<KubernetesSubstrate>,
    span: tracing::Span,
    sandbox_id: SandboxId,
    pod_name: String,
    generation: i64,
    claim_updated_at: time::OffsetDateTime,
    restore_lease_token: Option<Uuid>,
    activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    pub(super) pod: RedriveGuardPod,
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
        sub: &KubernetesSubstrate,
        sandbox_id: SandboxId,
        claim: &SandboxExecutionClaim,
        claim_updated_at: time::OffsetDateTime,
        (restore_lease_token, activation_attempt_id): super::delete::RevOwn,
    ) -> Self {
        Self {
            sub: Some(sub.clone()),
            span: tracing::Span::current(),
            sandbox_id,
            pod_name: claim.row.pod_name.clone(),
            generation: claim.row.generation,
            claim_updated_at,
            restore_lease_token,
            activation_attempt_id,
            pod: RedriveGuardPod::NotSent,
            #[cfg(test)]
            cleanup_done: None,
        }
    }

    fn begin_post(&mut self) {
        self.pod = RedriveGuardPod::InFlight;
    }

    fn record_pod(&mut self, uid: Option<PodUid>) {
        self.pod = RedriveGuardPod::Created(uid);
    }

    fn disarm(&mut self) {
        self.sub = None;
    }
}

impl Drop for RedriveClaimGuard {
    fn drop(&mut self) {
        let Some(sub) = self.sub.take() else {
            return;
        };
        let sandbox_id = self.sandbox_id;
        let generation = self.generation;
        let claim_updated_at = self.claim_updated_at;
        let restore_lease_token = self.restore_lease_token;
        let activation_attempt_id = self.activation_attempt_id;
        let pod_name = std::mem::take(&mut self.pod_name);
        let guard_pod = std::mem::replace(&mut self.pod, RedriveGuardPod::NotSent);
        #[cfg(test)]
        let cleanup_done = self.cleanup_done.take();
        tracing::warn!(
            sandbox_id = %sandbox_id,
            generation,
            "re-drive dropped mid-flight; retiring creating claim in background"
        );
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let span = tracing::info_span!(parent: &self.span, "substrate.wake.redrive_cleanup", sandbox_id = %sandbox_id, generation);
        let task_tracker = sub.task_tracker.clone();
        task_tracker.spawn(
            async move {
                use super::delete::RevokedFinalizer::AbandonClaim;
                use K8sBlockingDeleteOutcome as D;
                #[cfg(test)]
                let _cleanup_done = cleanup_done;
                let get_live = || {
                    retry_kube_throttling("redrive_cancel_cleanup", || {
                        fetch_sandbox_pod_uncached(&sub.k8s, &pod_name)
                    })
                };
                let del_uid = match guard_pod {
                    RedriveGuardPod::Created(Some(uid)) => Some(uid),
                    RedriveGuardPod::Created(None) => return,
                    RedriveGuardPod::NotSent => match get_live().await {
                        Ok(None) => None,
                        _ => return,
                    },
                    RedriveGuardPod::InFlight => match get_live().await {
                        Ok(Some(p))
                            if !p.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) =>
                        {
                            match p.uid().and_then(|u| PodUid::parse(u).ok()) {
                                Some(uid) => Some(uid),
                                None => return,
                            }
                        }
                        _ => return,
                    },
                };
                let own = (restore_lease_token, activation_attempt_id);
                let Some(uid) = del_uid else {
                    let ab = ((sandbox_id, generation), own, Some(claim_updated_at));
                    if let Err(err) = sub.store.abandon_claim_at(ab).await {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            generation,
                            error = %err,
                            "failed to retire creating claim after cancelled re-drive"
                        );
                    }
                    return;
                };
                let key = ((sandbox_id, generation, claim_updated_at), own);
                let op = (pod_name.as_str(), "redrive_cancel_cleanup", "");
                match sub
                    .fence_del_created_uid(key, op, uid, AbandonClaim)
                    .await
                {
                    Ok(Some((uid, ft, Ok(D::Deleted | D::NotFound), mut guard))) => {
                        let ab = ((sandbox_id, generation), own, Some(ft));
                        match sub.store.abandon_claim_at(ab).await {
                            Ok(_) => {
                                guard.disarm();
                                sub.store
                                    .clear_revoked_pod(sandbox_id, generation, uid.as_str());
                            }
                            Err(err) => {
                                tracing::warn!(
                                    sandbox_id = %sandbox_id,
                                    generation,
                                    error = %err,
                                    "failed to retire creating claim after cancelled re-drive delete"
                                );
                            }
                        }
                    }
                    Ok(None | Some((_, _, Ok(D::PreconditionFailed), _))) => {}
                    Ok(Some((_, _, outcome, _))) => {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            pod_name = %pod_name,
                            generation,
                            ?outcome,
                            "cancelled re-drive pod delete unconfirmed; deferring claim retirement to background cleanup"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            pod_name = %pod_name,
                            generation,
                            error = %err,
                            "failed to fence-delete orphaned successor after cancelled re-drive"
                        );
                    }
                }
            }
            .instrument(span),
        );
    }
}

type RedriveOwn = (Option<Uuid>, Option<SandboxActivationAttemptId>);
type RedriveCtx = (SandboxId, i64, time::OffsetDateTime, SandboxLifecycle);
pub(super) type RedrivePod<'a> = (
    bool,
    (RedriveCtx, RedriveOwn),
    (&'a str, &'a SandboxPodView),
);
type OptUpg<'a> = Option<&'a super::super::pod_runtime_upgrade::PodUpgrade>;

#[derive(Clone, Copy)]
struct RedriveArg {
    sandbox_id: SandboxId,
    generation: i64,
    updated_at: time::OffsetDateTime,
    lifecycle: SandboxLifecycle,
    restore_lease_token: Option<Uuid>,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
}

impl RedriveArg {
    fn owner(self) -> RedriveOwn {
        (self.restore_lease_token, self.activation_attempt_id)
    }

    fn as_tuple(self) -> (RedriveCtx, RedriveOwn) {
        (
            (
                self.sandbox_id,
                self.generation,
                self.updated_at,
                self.lifecycle,
            ),
            self.owner(),
        )
    }
}

struct Redrive409<'a, 'b> {
    arg: RedriveArg,
    pod_name: &'a str,
    caller_source_node: Option<&'a str>,
    runtime_upgrade: OptUpg<'a>,
    may_abandon_claim: Option<&'b mut bool>,
}

struct FailKey {
    sandbox_id: SandboxId,
    generation: i64,
    claim_updated_at: time::OffsetDateTime,
    restore_lease_token: Option<Uuid>,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
}

impl FailKey {
    fn as_tuple(&self) -> ((SandboxId, i64, time::OffsetDateTime), RedriveOwn) {
        (
            (self.sandbox_id, self.generation, self.claim_updated_at),
            (self.restore_lease_token, self.activation_attempt_id),
        )
    }
}

struct CleanFail<'a> {
    key: FailKey,
    pod_name: &'a str,
    pod: SandboxPodView,
    error: SubstrateError,
}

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
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn redrive_unschedulable_restore_cross_node_recorded(
        &self,
        path: crate::metrics::sandbox::restore::RedrivePath,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
        claim_lifecycle: SandboxLifecycle,
        caller_source_node: Option<&str>,
        suspend_restore_storage_uri: Option<&str>,
        restore_lease_token: Option<Uuid>,
        client_id: Option<&ClientId>,
        runtime_upgrade: Option<&super::super::pod_runtime_upgrade::PodUpgrade>,
    ) -> Result<RedriveOutcome, SubstrateError> {
        self.redrive_unschedulable_restore_cross_node_with_predecessor(
            path,
            sandbox,
            claim,
            claim_lifecycle,
            (caller_source_node, None, suspend_restore_storage_uri),
            (restore_lease_token, client_id, runtime_upgrade),
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn redrive_unschedulable_restore_cross_node_with_predecessor(
        &self,
        path: crate::metrics::sandbox::restore::RedrivePath,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
        claim_lifecycle: SandboxLifecycle,
        source: RedriveSource<'_>,
        caller: RedriveCaller<'_>,
    ) -> Result<RedriveOutcome, SubstrateError> {
        self.redrive_unschedulable_restore_cross_node_with_absence(
            path,
            sandbox,
            claim,
            claim_lifecycle,
            source,
            (caller, None),
        )
        .await
    }

    pub(super) async fn redrive_unschedulable_restore_cross_node_with_absence(
        &self,
        path: crate::metrics::sandbox::restore::RedrivePath,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
        claim_lifecycle: SandboxLifecycle,
        (caller_source_node, predecessor_uid, suspend_restore_storage_uri): RedriveSource<'_>,
        ((restore_lease_token, client_id, runtime_upgrade), upgrade_absent): (
            RedriveCaller<'_>,
            Option<&mut bool>,
        ),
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
                upgrade_absent,
            )
            .await;
        metric.outcome = Some(redrive_metric_outcome(&result));
        result
    }

    pub(super) async fn persist_redrive_pod(
        &self,
        a: RedrivePod<'_>,
    ) -> SubRes<Option<Arc<SandboxPodView>>> {
        let (skip0, ((id, g, mut ts, lc), own), (pod_name, pod)) = a;
        let Some(pu) = pod.uid() else {
            return Ok(None);
        };
        let pm = K8sStore::persist_materialized_pod_metadata_owned;
        let (st, mut cur) = (&self.store, Arc::new(pod.clone()));
        let mut ip = assigned_pod_ip(&cur)?.map(|x| x.to_string());
        for step in usize::from(skip0)..3 {
            if step > 0 {
                let f = fetch_sandbox_pod_uncached(&self.k8s, pod_name).await;
                let live = f.map_err(|e| kube_error_for_substrate("verify pod", e))?;
                let Some(p) = live.filter(|p| live_pod(p) && p.uid() == Some(pu)) else {
                    return Ok(None);
                };
                ip = assigned_pod_ip(&p)?.map(|x| x.to_string());
                let ok = |s: Option<&str>| ip.as_deref().is_none_or(|w| s == Some(w));
                let adopted = st.redrive_adopt(((id, g, lc), own, Some(pu))).await?;
                let Some((t, st_ip)) = adopted else {
                    return Ok(None);
                };
                if st_ip.as_ref().is_some_and(|s| ok(s.as_deref())) {
                    return Ok(Some(p));
                }
                (ts, cur) = (t, p);
            }
            let c = cur.client_id();
            let pod_meta = (cur.uid(), ip.as_deref(), c.as_ref());
            let r = pm(st, id, (g, ts), lc, own, pod_meta);
            if r.await?.is_some() {
                return Ok(Some(cur));
            }
        }
        Ok(None)
    }

    async fn retain_redrive_pod(
        &self,
        req: Redrive409<'_, '_>,
        now: Option<Arc<SandboxPodView>>,
        claim_row: &SandboxExecutionRow,
    ) -> SubRes<RedriveOutcome> {
        use super::ensure_pod::runtime_upgrade_stale_reason;
        use SchedulingOutcome::Scheduled;
        let Redrive409 {
            arg,
            pod_name,
            caller_source_node: src,
            runtime_upgrade: ug,
            may_abandon_claim: mut may_abandon,
        } = req;
        let id = arg.sandbox_id;
        let lc = arg.lifecycle;
        let exact_upgrade = may_abandon.is_some();
        let set_abandon = |a: &mut Option<&mut bool>, v| {
            if let Some(m) = a.as_deref_mut() {
                *m = v;
            }
        };
        let inf = SubstrateError::restore_in_flight;
        let ug_ok = |p: &SandboxPodView| match ug {
            Some(u) if exact_upgrade => p.carries_runtime_upgrade(u.operation_id),
            _ => runtime_upgrade_stale_reason(p, ug, lc.as_str()).is_none(),
        };
        let valid = |p: &SandboxPodView| {
            p.uid().is_some()
                && !self
                    .store
                    .is_unadopted_revoked_pod((id, claim_row), p.uid())
        };
        let Some(ex) = now
            .as_ref()
            .filter(|p| live_pod(p) && redrive_retains(p) && ug_ok(p) && valid(p))
            .cloned()
        else {
            let carries_upgrade = ug.is_some()
                || now.as_deref().is_some_and(|p| {
                    !ug_ok(p) || p.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
                });
            if carries_upgrade {
                set_abandon(&mut may_abandon, false);
                let m = format!(
                    "deferring restore: upgrade carrier pod {pod_name} ({id}) unsettled; retry"
                );
                return Err(inf(m));
            }
            let may_ab = now.as_deref().is_none_or(SandboxPodView::is_terminal);
            set_abandon(&mut may_abandon, may_ab);
            let m = format!("deferring restore: pod {pod_name} ({id}); retry");
            if !may_ab {
                return Err(inf(m));
            }
            return Err(SubstrateError::Unavailable { message: m });
        };
        use RedriveOutcome::{OwnershipLost as Lost, PodRetained};
        let m = |e| inf(format!("{e}; pod {pod_name} may be live"));
        match self
            .persist_redrive_pod((false, arg.as_tuple(), (pod_name, &ex)))
            .await
        {
            Ok(Some(pod)) => {
                let cross_node = match scheduling_outcome_of(&pod) {
                    Some(Scheduled { node_name: n }) => Some(n.as_str()) != src,
                    _ => !pod.has_required_source_pin(),
                };
                Ok(PodRetained { pod, cross_node })
            }
            r => {
                set_abandon(&mut may_abandon, false);
                r.map(|_| Lost).map_err(m)
            }
        }
    }

    async fn resolve_redrive_409(
        &self,
        mut req: Redrive409<'_, '_>,
        claim_row: &SandboxExecutionRow,
    ) -> SubRes<RedriveOutcome> {
        let pod_name = req.pod_name;
        let Ok(now) = fetch_sandbox_pod_uncached(&self.k8s, pod_name).await else {
            if let Some(m) = req.may_abandon_claim.as_deref_mut() {
                *m = false;
            }
            return Err(SubstrateError::restore_in_flight(format!(
                "re-drive 409; {pod_name} unconfirmed"
            )));
        };
        self.retain_redrive_pod(req, now, claim_row).await
    }

    async fn owned_redriven_pod(
        &self,
        ((id, g), (lease, att)): ((SandboxId, i64), RedriveOwn),
        uid: Option<&str>,
    ) -> SubRes<bool> {
        use ActiveExecutionState as S;
        Ok(self
            .store
            .active_execution_status_if_lease_owned(id, lease)
            .await?
            .is_some_and(|r| {
                r.generation == g
                    && !matches!(r.state, S::RecoveryFailed | S::Suspended)
                    && crate::store::is_non_terminal_lc(&r.lifecycle)
                    && !is_suspended_lifecycle(&r.lifecycle)
                    && att.is_none_or(|a| {
                        r.activation_attempt_id == Some(a)
                            || (r.activation_attempt_id.is_none()
                                && r.route_activation_id == Some(a))
                    })
                    && uid.is_some()
                    && r.pod_uid.as_ref().map(PodUid::as_str) == uid
            }))
    }

    async fn cleanup_failed_redrive(&self, req: CleanFail<'_>) -> SubRes<RedriveOutcome> {
        use super::delete::RevokedFinalizer::AbandonClaim;
        use {K8sBlockingDeleteOutcome as D, RedriveOutcome::*};
        let CleanFail {
            key,
            pod_name,
            pod,
            error: e,
        } = req;
        let id = key.sandbox_id;
        let g = key.generation;
        let own = (key.restore_lease_token, key.activation_attempt_id);
        let (inf, pfx) = (SubstrateError::restore_in_flight, format!("{e}; "));
        let rsn = "materialization_persistence_failure";
        let op = ((pod_name, rsn, pfx.as_str()), &pod);
        match self
            .fence_del_created((key.as_tuple(), op), AbandonClaim)
            .await?
        {
            None => match self.owned_redriven_pod(((id, g), own), pod.uid()).await {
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
    /// If a concurrent re-drive wins the same-name re-POST with 409,
    /// `resolve_redrive_409` steps aside and retains the winner's pod.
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
        upgrade_absent: Option<&mut bool>,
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
        let init_arg = RedriveArg {
            sandbox_id: sandbox.id,
            generation: claim.row.generation,
            updated_at: claim.row.updated_at,
            lifecycle: claim_lifecycle,
            restore_lease_token,
            activation_attempt_id,
        };
        if live
            .as_deref()
            .is_some_and(|pod| redrive_retains(pod) || !live_pod(pod))
        {
            return self
                .retain_redrive_pod(
                    Redrive409 {
                        arg: init_arg,
                        pod_name: pod_name.as_str(),
                        caller_source_node,
                        runtime_upgrade,
                        may_abandon_claim: None,
                    },
                    live,
                    &claim.row,
                )
                .await;
        }
        let st = self
            .store
            .active_execution_status_if_lease_owned(sandbox.id, restore_lease_token)
            .await?;
        let matches_known_uid = |uid: &PodUid| {
            let u = Some(uid.as_str());
            u == claim.row.pod_uid.as_deref() || u == predecessor_uid
        };
        let Some(r) = st.filter(|r| {
            r.generation == claim.row.generation
                && r.activation_attempt_id == claim.row.activation_attempt_id
                && matches!(
                    r.state,
                    ActiveExecutionState::Creating | ActiveExecutionState::Created
                )
                && normalize_lifecycle(&r.lifecycle) == claim_lifecycle.as_str()
                && r.pod_ip.is_none()
                && r.pod_uid.as_ref().is_none_or(matches_known_uid)
        }) else {
            return Ok(RedriveOutcome::OwnershipLost);
        };
        let db_uid = r.pod_uid.map(|u| u.as_str().to_owned());
        // The refreshed DB row's recorded pod UID wins over the caller's cached predecessor UID.
        let expected_pred_uid = db_uid.as_deref().or(predecessor_uid);
        let live_identity = match live.as_ref() {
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
                if expected_pred_uid.is_some_and(|u| u != uid.as_str())
                    || scheduling_outcome_of(pod) != Some(SchedulingOutcome::Unschedulable)
                {
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "deferring restore: source-pinned pod {pod_name} for sandbox {} \
                             is not confirmed unschedulable under expected identity; retry",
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
        let mut predecessor_deleted_by_this_call = false;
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
                    Ok(K8sBlockingDeleteOutcome::Deleted) => {
                        predecessor_deleted_by_this_call = true;
                        break;
                    }
                    Ok(K8sBlockingDeleteOutcome::NotFound) => {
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
                            // successor) drives the restore; a terminating or
                            // terminal pod defers through the same helper.
                            PreconditionReread::Retain { .. } | PreconditionReread::NonLive => {
                                return self
                                    .retain_redrive_pod(
                                        Redrive409 {
                                            arg: init_arg,
                                            pod_name: pod_name.as_str(),
                                            caller_source_node,
                                            runtime_upgrade,
                                            may_abandon_claim: None,
                                        },
                                        now_live,
                                        &claim.row,
                                    )
                                    .await;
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
                                         {pod_name} for sandbox {} is indeterminate or exposed no \
                                         identity to precondition on; retry",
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
        //   * `Ok(None)`: a concurrent winner already materialized the row, or
        //     this attempt lost the restore-lease fence — step aside.
        // The live pod UID confirmed deleted wins over the expected predecessor UID when the pod was already absent.
        let reset_pred_uid = deleted_uid.as_deref().or(expected_pred_uid);
        let claim_updated_at = match self
            .store
            .reset_active_execution_to_creating_at(
                sandbox.id,
                claim.row.generation,
                restore_lease_token,
                activation_attempt_id,
                reset_pred_uid,
                Some(claim.row.updated_at),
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
            self,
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
        let mut post_attempted = false;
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
            // Inside the guard, so a Pod this pass can't build retires the
            // reset claim.
            let network_policy = self.pod_network_policy(sandbox.id).await?;
            let expected_network_policy_ref = network_policy.expected_ref(
                sandbox.id,
                PodBuildIdentity {
                    execution_generation: claim.row.generation,
                    has_activation_attempt: claim.row.bootstrap_route_activation_id().is_some(),
                    gvisor: false,
                    runtime_upgrade: runtime_upgrade.is_some(),
                },
            )?;
            let network_policy_json =
                serde_json::to_string(&network_policy.policy).map_err(|err| {
                    SubstrateError::Failed {
                        message: format!("failed to serialize network policy: {err}"),
                    }
                })?;
            ensure_network_policy_annotation_size(&network_policy_json)?;
            let egress_forward_rules = network_policy.policy.has_egress_forward_rules();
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
            let pod_inputs = SandboxPodRequestInputs {
                sandbox_owner: &sandbox_owner,
                auto_lifecycle_json: &auto_lifecycle_json,
                network_policy_json: &network_policy_json,
                network_policy_generation: network_policy.generation,
                expected_network_policy_ref,
                egress_forward_rules,
                node_group_placement: node_group_placement.placement(),
                environment,
                client_id,
            };
            if egress_forward_rules {
                self.egress_forward_rules_placement_for_build(
                    sandbox,
                    &claim.row,
                    pod_inputs.clone(),
                    cross_node_context,
                )?;
            }

            post_attempted = true;
            if runtime_upgrade.is_some() {
                upgrade_pod_sent = true;
                claim_guard.disarm();
            } else {
                claim_guard.begin_post();
            }
            let g = claim.row.generation;
            let rarg = RedriveArg {
                sandbox_id: sandbox.id,
                generation: g,
                updated_at: claim_updated_at,
                lifecycle: claim_lifecycle,
                restore_lease_token,
                activation_attempt_id,
            };
            let cross_node_pod = match create_sandbox_pod(
                &self.k8s,
                self.sandbox_pod_request(sandbox, &claim.row, pod_inputs, cross_node_context),
            )
            .await
            {
                Ok(pod) => {
                    claim_guard.record_pod(pod.uid().and_then(|u| PodUid::parse(u).ok()));
                    pod
                }
                // A concurrent re-drive won the POST race — its successor owns
                // the name. Step aside rather than fail: the failure handler
                // below would retire the shared still-unmaterialized claim,
                // making the winner's persist no-op and the winner delete its
                // own freshly-created pod.
                Err(kube::Error::Api(response)) if response.code == 409 => {
                    upgrade_pod_sent = false;
                    claim_guard.disarm();
                    return self
                        .resolve_redrive_409(
                            Redrive409 {
                                arg: rarg,
                                pod_name: pod_name.as_str(),
                                caller_source_node,
                                runtime_upgrade,
                                may_abandon_claim: Some(&mut may_abandon_claim),
                            },
                            &claim.row,
                        )
                        .await;
                }
                Err(err) if upgrade_pod_sent && !create_rejected_by_api_server(&err) => {
                    return Err(SubstrateError::restore_in_flight(format!(
                        "failed to re-create restore pod cross-node: {err}; Kubernetes may have \
                         committed pod {pod_name}, which carries the runtime upgrade, so it and \
                         its execution are kept for a retry"
                    )));
                }
                Err(err) => {
                    upgrade_pod_sent = false;
                    let msg = format!("failed to re-create restore pod cross-node: {err}");
                    if create_rejected_by_api_server(&err) {
                        may_abandon_claim = true;
                        return Err(SubstrateError::Failed { message: msg });
                    }
                    // An ambiguous POST (transport, 408, 5xx) may already have
                    // committed or may still finish admission after an immediate
                    // 404, so adopt a visible pod now and otherwise preserve the
                    // claim under RestoreInFlight for retry.
                    may_abandon_claim = false;
                    match fetch_sandbox_pod_uncached(&self.k8s, pod_name).await {
                        Ok(Some(pod)) => {
                            claim_guard.disarm();
                            return self
                                .retain_redrive_pod(
                                    Redrive409 {
                                        arg: rarg,
                                        pod_name: pod_name.as_str(),
                                        caller_source_node,
                                        runtime_upgrade,
                                        may_abandon_claim: Some(&mut may_abandon_claim),
                                    },
                                    Some(pod),
                                    &claim.row,
                                )
                                .await;
                        }
                        Ok(None) => {
                            return Err(SubstrateError::restore_in_flight(format!(
                                "{msg}; pod {pod_name} is not visible yet, keeping claim for retry"
                            )));
                        }
                        Err(q_err) => {
                            return Err(SubstrateError::restore_in_flight(format!(
                                "{msg}; could not verify pod {pod_name}: {q_err}"
                            )));
                        }
                    }
                }
            };

            use RedriveOutcome::{OwnershipLost, Redriven};
            let own = (restore_lease_token, activation_attempt_id);
            let pr =
                self.persist_redrive_pod((false, rarg.as_tuple(), (pod_name, &cross_node_pod)));
            match pr.await {
                Ok(Some(pod)) => Ok(Redriven(pod)),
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
                    self.cleanup_failed_redrive(CleanFail {
                        key: FailKey {
                            sandbox_id: sandbox.id,
                            generation: g,
                            claim_updated_at,
                            restore_lease_token,
                            activation_attempt_id,
                        },
                        pod_name,
                        pod: cross_node_pod,
                        error: e,
                    })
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
                if may_abandon_claim {
                    match self
                        .store
                        .abandon_claim_at((
                            (sandbox.id, claim.row.generation),
                            (restore_lease_token, claim.row.activation_attempt_id),
                            Some(claim_updated_at),
                        ))
                        .await
                    {
                        Ok(true)
                            if claim.created
                                && predecessor_deleted_by_this_call
                                && !post_attempted =>
                        {
                            if let Some(absent) = upgrade_absent {
                                *absent = true;
                            }
                        }
                        Ok(_) => {}
                        Err(abandon_error) => {
                            tracing::warn!(
                                sandbox_id = %sandbox.id,
                                generation = claim.row.generation,
                                error = %abandon_error,
                                "failed to retire creating claim after cross-node re-drive failure"
                            );
                        }
                    }
                }
                Err(err)
            }
        }
    }
}
