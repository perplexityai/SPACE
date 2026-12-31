//! Pod create path: `ensure_pod_exists` and its create-claim and stale-pod
//! helpers.

use super::*;
use pplx_space_substrate::CapPolicy;

/// From here on a pod may exist even if this future is dropped: any later
/// drop of the reservation lets it lapse instead of releasing it.
fn mark_pod_may_exist(live: &mut Option<pplx_space_substrate::client_live_cap::LiveReservation>) {
    if let Some(live) = live.as_mut() {
        live.pod_may_exist();
    }
}

/// Let a live-cap reservation lapse after one TTL instead of releasing it: a
/// pod may exist that the reflectors haven't shown yet.
fn keep_live(live: Option<pplx_space_substrate::client_live_cap::LiveReservation>) {
    if let Some(live) = live {
        live.keep();
    }
}
use crate::pod_policy_ref::PodBuildIdentity;
use crate::pod_runtime_upgrade::PodUpgrade;
use crate::store::StoppedUpgradeRecord;
use pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState;

/// Derive the per-restore placement decision a [`PodCreateContext`] renders,
/// for the `sandbox.restore.placement` metric. `None` for non-restore creates
/// (on-demand / pooled), which carry no placement decision. `hard_pin` is the
/// `restore_source_node_hard_pin` config flag, which distinguishes a required
/// `matchFields` pin from the legacy preferred term for the same inputs.
pub(super) fn restore_placement_sample(
    context: &PodCreateContext<'_>,
    hard_pin: bool,
) -> Option<crate::metrics::sandbox::restore::PlacementSample> {
    use crate::metrics::sandbox::restore::{PlacementSample, RestorePlacement, SourcePin};
    match context {
        PodCreateContext::OnDemand => None,
        // Evacuation deliberately drops the source pin: always cross-node.
        PodCreateContext::Restore(RestoreContext::Evacuation { .. }) => Some(PlacementSample {
            placement: RestorePlacement::CrossNode,
            local_snapshot_present: false,
            pin: SourcePin::None,
        }),
        PodCreateContext::Restore(RestoreContext::UserRestore {
            direct_node_name,
            preferred_node_name,
            suspend_restore_source_node,
            ..
        }) => {
            let (placement, pin) = if direct_node_name.is_some() {
                (RestorePlacement::SameNode, SourcePin::NodeName)
            } else if preferred_node_name.is_some() {
                let pin = if hard_pin {
                    SourcePin::RequiredAffinity
                } else {
                    SourcePin::PreferredAffinity
                };
                (RestorePlacement::SameNode, pin)
            } else {
                (RestorePlacement::CrossNode, SourcePin::None)
            };
            Some(PlacementSample {
                placement,
                local_snapshot_present: suspend_restore_source_node.is_some(),
                pin,
            })
        }
    }
}

/// Why `pod` may not serve a materialization rendering `upgrade` of a sandbox
/// in `lifecycle` on runtime upgrade grounds alone, or `None`.
///
/// A pod serves a runtime upgrade only when it carries that operation: its
/// shim boots what the pod renders, and the node's report for the operation
/// is the outcome only of the pod that started it. Any other pod, a crashed
/// start's included, is replaced under a new generation. A stopped sandbox's
/// upgrade leaves its pod as a placeholder: the shim stopped the sandbox
/// again and runs no microVM, and a Wake through the pod carries no network
/// namespace to launch one. Only that upgrade's own retry, which renders the
/// same operation, may reuse it; a start that found it left behind replaces
/// it.
///
/// A start or resume upgrade's pod stays the sandbox's running pod, and the
/// materializations that find it there later render no upgrade (an access, a
/// start of the started sandbox), so it's stale to one that renders none only
/// while the sandbox is still `stopped`: there it's an earlier start's, which
/// ended before the sandbox left `stopped`, and a start that decided against
/// that upgrade would otherwise boot under its target anyway. A start that
/// decided the same upgrade renders the same operation and reuses it; one
/// deciding after the node published the sandbox under the target decides
/// afresh, and replaces the pod if its decision differs (no Wake was
/// acknowledged on it, so nothing a client saw is lost).
///
/// A `restoring` sandbox's pod carrying an upgrade its resume no longer
/// renders, no upgrade or another operation, is kept, not replaced. Kubelet
/// retries that pod's create, and with it the upgrade, from the pod's
/// annotations whether or not a materialization reuses it, so replacing it is
/// what could change the outcome: the upgrade may have booted and retired the
/// checkpoint the resume read, which may exist nowhere else
/// ([`PodUpgradeFailure::LeftOnTarget`]), and neither a plain restore nor
/// another operation in a new pod would have it to load. The resume then
/// settles on the upgrade the pod carries instead of the one it rendered
/// (`carried_runtime_upgrade`, `execution.rs`), so a rollback or refusal the
/// node recorded for that pod still deletes it for a retry.
///
/// [`PodUpgradeFailure::LeftOnTarget`]: crate::pod_runtime_upgrade::PodUpgradeFailure::LeftOnTarget
pub(super) fn runtime_upgrade_stale_reason(
    pod: &SandboxPodView,
    upgrade: Option<&PodUpgrade>,
    lifecycle: &str,
) -> Option<StalePodReason> {
    let wanted = upgrade.map(|upgrade| upgrade.operation_id.to_string());
    let carried = pod.annotation(SandboxPodKey::RuntimeUpgradeOperationId);
    if carried == wanted.as_deref() {
        return None;
    }
    let lifecycle = normalize_lifecycle(lifecycle);
    let restoring = lifecycle == SandboxLifecycle::Restoring.as_str();
    if wanted.is_some() {
        return (carried.is_none() || !restoring)
            .then_some(StalePodReason::RuntimeUpgradeNotCarried);
    }
    if pod.annotation(SandboxPodKey::RuntimeUpgradeTargetState)
        == Some(PodRuntimeUpgradeTargetState::Stopped.as_str())
    {
        return Some(StalePodReason::StoppedRuntimeUpgradePlaceholder);
    }
    (lifecycle == SandboxLifecycle::Stopped.as_str())
        .then_some(StalePodReason::RuntimeUpgradeNotRendered)
}

/// The answer of a materialization rendering `upgrade` that lost its ownership
/// of the execution: retryable, since the activation that owns the execution
/// drives it, and the caller would otherwise wait on this pod's upgrade until
/// its readiness deadline though no execution of this materialization owns
/// the pod at the name.
fn ownership_lost_with_upgrade(
    sandbox_id: SandboxId,
    pod_name: &str,
    upgrade: &PodUpgrade,
) -> SubstrateError {
    SubstrateError::Unavailable {
        message: format!(
            "sandbox {sandbox_id}'s materialization ownership was revoked while its pod \
             {pod_name} carried runtime upgrade {}, so this activation doesn't wait on it; retry",
            upgrade.operation_id
        ),
    }
}

fn materialization_ownership_lost(
    (id, pod): (SandboxId, &str),
    upgrade: Option<&PodUpgrade>,
    restore_lease: Option<uuid::Uuid>,
) -> Result<(), SubstrateError> {
    if let Some(u) = upgrade {
        return Err(ownership_lost_with_upgrade(id, pod, u));
    }
    if restore_lease.is_some() {
        let msg = format!("sandbox {id}'s restore lost pod {pod} ownership; retry");
        return Err(SubstrateError::restore_in_flight(msg));
    }
    Ok(())
}

/// What a materialization knows of a pod carrying its runtime upgrade, for
/// the error [`KubernetesSubstrate::ensure_pod_exists`] reports.
struct UpgradePodWitness {
    state: UpgradePod,
    /// The pod name of an execution claim this call minted, while it hasn't
    /// sent a create or replaced a pod there. Only an earlier attempt's pod at
    /// a reused generation can carry the upgrade at that name then, which a
    /// read of the name settles when the call fails.
    unsent_fresh_pod: Option<String>,
}

impl KubernetesSubstrate {
    pub(crate) async fn require_observed_create_claim_in_flight(
        &self,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
    ) -> Result<(), SubstrateError> {
        let sandbox_id = sandbox.id;
        if self
            .store
            .active_execution_is_generation(sandbox_id, claim.row.generation)
            .await?
        {
            return Ok(());
        }

        tracing::warn!(
            sandbox_id = %sandbox.id,
            generation = claim.row.generation,
            pod_name = %claim.row.pod_name,
            "observed Kubernetes pod create claim was replaced before pod creation"
        );
        Err(SubstrateError::Timeout {
            message: format!(
                "observed Kubernetes pod create claim for sandbox {} generation {} was replaced \
                 before pod creation; retry the sandbox operation to converge",
                sandbox.id, claim.row.generation
            ),
            phase: None,
        })
    }

    /// Adopt `existing` as `claim`'s pod: an earlier attempt created it and
    /// ended before persisting it. Records the node it's placed on, then its
    /// UID and address on the execution, which moves the row out of
    /// `creating`. A persist that finds the execution retired or replaced
    /// meanwhile is logged, not an error: the claim's new owner decides. With
    /// `upgrade` rendered it answers retryably instead, since the caller
    /// would otherwise wait on that upgrade for a pod no execution of this
    /// materialization owns.
    pub(super) async fn hydrate_execution_pod(
        &self,
        sandbox_id: SandboxId,
        claim: &SandboxExecutionClaim,
        restore_lease_token: Option<Uuid>,
        upgrade: Option<&PodUpgrade>,
        existing: &SandboxPodView,
    ) -> Result<(), SubstrateError> {
        let (r, st, id) = (&claim.row, &self.store, sandbox_id);
        let pod_ip = assigned_pod_ip(existing)?.map(|ip| ip.to_string());
        let place = (
            assigned_pod_node_name(existing).is_some(),
            PlacementRetryDisposition::RetryConverges,
        );
        let f = (r.generation, r.pod_fence());
        let (mut out, _) = self
            .remember_fenced_pod_metadata(id, f, (existing, pod_ip.as_deref()), place)
            .await?;
        let mut ok = out.is_some();
        if let Some(u) = existing
            .uid()
            .filter(|u| !ok && st.is_revoked_pod(id, r.generation, Some(u)))
        {
            let own = (restore_lease_token, r.activation_attempt_id);
            let del = st
                .can_delete_revoked_pod((id, r.generation), u, r.updated_at, own)
                .await?;
            if !del {
                let refreshed = st
                    .active_execution_status_if_lease_owned(id, restore_lease_token)
                    .await?
                    .filter(|cur| {
                        cur.generation == r.generation
                            && cur.activation_attempt_id == r.activation_attempt_id
                            && (cur.pod_uid.is_none()
                                || cur.pod_uid.as_ref().map(PodUid::as_str) == Some(u))
                    });
                if let Some(cur) = refreshed {
                    let rf = (
                        r.generation,
                        super::super::store::ExpectedPodFence(
                            cur.pod_uid.as_ref().map(PodUid::as_str),
                            Some(cur.updated_at),
                        ),
                    );
                    (out, _) = self
                        .remember_fenced_pod_metadata(id, rf, (existing, pod_ip.as_deref()), place)
                        .await?;
                    ok = out.is_some();
                }
            }
            if del || (!ok && st.is_revoked_pod(id, r.generation, Some(u))) {
                let m = format!(
                    "sandbox {id} pod {} revoked during hydration; retry",
                    r.pod_name
                );
                return Err(SubstrateError::restore_in_flight(m));
            }
        }
        if !ok {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                generation = claim.row.generation,
                "pod hydration no-oped: the claimed execution was retired or replaced \
                 mid-flight"
            );
            if let Some(upgrade) = upgrade {
                return Err(ownership_lost_with_upgrade(
                    sandbox_id,
                    &claim.row.pod_name,
                    upgrade,
                ));
            }
            if restore_lease_token.is_some()
                || existing.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
            {
                return Err(SubstrateError::restore_in_flight(format!(
                    "sandbox {id}'s pod {} hydration lost ownership; retry",
                    r.pod_name
                )));
            }
        }
        Ok(())
    }

    /// Why `pod`, at `claim`'s name, may not serve this materialization, or
    /// `None` to reuse it. `upgrade` is the runtime upgrade the
    /// materialization renders.
    pub(super) async fn stale_pod_reason_for_execution(
        &self,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
        pod: &SandboxPodView,
        suspend_restore_storage_uri: Option<&str>,
        upgrade: Option<&PodUpgrade>,
        upgrade_kept: bool,
    ) -> Result<Option<StalePodReason>, SubstrateError> {
        // A kept pod's upgrade is there only to settle that pod
        // (`PodMaterializationOwnership::runtime_upgrade_kept`), so the pod
        // is kept whatever its phase or deletion: replacing it would render
        // the upgrade on a new pod, which the node takes as a new attempt,
        // under a decision that refused. The outcome wait reads a failed or
        // deleting pod as it is. A pod at the name without the kept upgrade
        // isn't the kept one. This materialization places nothing, so it
        // neither deletes that pod, which would only end the pod's own work,
        // nor adopts it as the execution's pod: it answers retryably and
        // leaves the pod alone.
        if upgrade_kept && let Some(upgrade) = upgrade {
            if pod.carries_runtime_upgrade(upgrade.operation_id) {
                return Ok(None);
            }
            return Err(SubstrateError::restore_in_flight(format!(
                "sandbox {}'s pod {} doesn't carry its kept runtime upgrade {}, so this \
                 activation leaves it and places nothing; retry once the kept pod's outcome is \
                 read or the sandbox is no longer stranded",
                sandbox.id, claim.row.pod_name, upgrade.operation_id
            )));
        }
        if self
            .store
            .is_unadopted_revoked_pod((sandbox.id, &claim.row), pod.uid())
        {
            return Ok(Some(StalePodReason::PodRevoked));
        }
        if let Some(reason) = runtime_upgrade_stale_reason(pod, upgrade, &sandbox.lifecycle) {
            return Ok(Some(reason));
        }
        // Pod phase and restore annotations do not identify a STOP episode.
        // A Running successor may have booted successfully before its owner
        // lost the lease or response; retain it so START can finish publication.
        if sandbox.lifecycle.parse::<SandboxLifecycle>() == Ok(SandboxLifecycle::Stopped)
            && self
                .store
                .execution_predates_current_stop(sandbox.id, claim.row.generation)
                .await?
        {
            return Ok(Some(StalePodReason::SandboxStopped));
        }
        Ok(stale_existing_pod_reason(
            sandbox,
            pod,
            suspend_restore_storage_uri,
        ))
    }

    /// The Pod at `claim`'s name, read from the API, when this materialization
    /// may reuse it ([`Self::stale_pod_reason_for_execution`]). It writes
    /// nothing.
    async fn reusable_execution_pod(
        &self,
        sandbox: &Sandbox,
        claim: &SandboxExecutionClaim,
        suspend_restore_storage_uri: Option<&str>,
        (upgrade, upgrade_kept): (Option<&PodUpgrade>, bool),
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        let Some(pod) = fetch_sandbox_pod_uncached(&self.k8s, &claim.row.pod_name)
            .await
            .map_err(|err| kube_error_for_substrate("failed to read the execution's pod", err))?
        else {
            return Ok(None);
        };
        if !pod_matches_execution_generation(&pod, sandbox.id, claim.row.generation) {
            return Ok(None);
        }
        if let Some(recorded_uid) = claim.row.pod_uid.as_ref()
            && pod.uid() != Some(recorded_uid.as_str())
        {
            return Ok(None);
        }
        let stale = self
            .stale_pod_reason_for_execution(
                sandbox,
                claim,
                &pod,
                suspend_restore_storage_uri,
                upgrade,
                upgrade_kept,
            )
            .await?;
        Ok(stale.is_none().then_some(pod))
    }

    pub(super) async fn del_revoked_if_match(
        &self,
        (id, r, op): (SandboxId, &SandboxExecutionRow, &'static str),
        own: (Option<uuid::Uuid>, Option<SandboxActivationAttemptId>),
        ex: &SandboxPodView,
        was_revoked: bool,
    ) -> Result<Option<bool>, SubstrateError> {
        use {K8sBlockingDeleteError as E, K8sBlockingDeleteOutcome as O};
        let (unavail, ke, pn) = (
            |message| SubstrateError::Unavailable { message },
            kube_error_for_substrate,
            r.pod_name.as_str(),
        );
        if !self.store.is_unadopted_revoked_pod((id, r), ex.uid()) {
            if was_revoked {
                let m = format!("sandbox {id} pod {pn} revocation settled concurrently; retry");
                return Err(SubstrateError::restore_in_flight(m));
            }
            return Ok(None);
        }
        let Some(u) = ex.uid().and_then(|u| PodUid::parse(u).ok()) else {
            return Ok(Some(false));
        };
        let fk = ((id, r.generation, r.updated_at), own);
        match self
            .try_delete_fenced_revoked_pod(fk, (pn, op, u.as_str()))
            .await?
        {
            Some(Ok(O::Deleted | O::NotFound)) => Ok(Some(true)),
            None | Some(Ok(O::PreconditionFailed)) => Ok(Some(false)),
            Some(Ok(o)) => Err(unavail(format!("revoked pod {pn} delete {}", o.as_str()))),
            Some(Err(E::Delete { source, .. })) => Err(ke("failed to delete stale pod", *source)),
            Some(Err(e)) => Err(unavail(e.to_string())),
        }
    }

    async fn del_revoked_or_yield(
        &self,
        (k, was_revoked): ((SandboxId, &SandboxExecutionRow, &'static str), bool),
        own: (Option<uuid::Uuid>, Option<SandboxActivationAttemptId>),
        ex: &SandboxPodView,
        ug: Option<&PodUpgrade>,
        w: &mut UpgradePodWitness,
    ) -> Result<Option<bool>, SubstrateError> {
        let res = self.del_revoked_if_match(k, own, ex, was_revoked).await;
        if res.is_err() && ug.is_some() {
            w.state = UpgradePod::MayRun;
        }
        let Some(ok) = res? else {
            return Ok(None);
        };
        if ok {
            return Ok(Some(true));
        }
        w.state = UpgradePod::MayRun;
        materialization_ownership_lost((k.0, k.1.pod_name.as_str()), ug, own.0)
            .map(|()| Some(false))
    }

    /// Delete `existing`, the Pod a pass found stale, by its UID, so a Pod
    /// recreated under its name since is left alone and the pass is retried
    /// against that Pod. A Pod already gone counts as deleted.
    async fn delete_stale_pod(
        &self,
        sandbox_id: SandboxId,
        pod_name: &str,
        existing: &SandboxPodView,
        operation: &'static str,
    ) -> Result<(), SubstrateError> {
        let deleted = match existing.pod_uid() {
            Some(pod_uid) => {
                retry_kube_throttling(operation, || {
                    delete_sandbox_pod_if_uid(&self.k8s, pod_name, &pod_uid)
                })
                .await
            }
            None => delete_sandbox_pod_with_throttle_retry(&self.k8s, pod_name, operation).await,
        };
        match deleted {
            Ok(()) => Ok(()),
            Err(err) => match classify_fenced_pod_delete_error(&err) {
                Some(FencedPodDeleteOutcome::PreconditionFailed) => {
                    Err(SubstrateError::Unavailable {
                        message: format!(
                            "sandbox {sandbox_id}'s pod {pod_name} was replaced while its stale \
                             pod was being deleted; retry"
                        ),
                    })
                }
                Some(_) => Ok(()),
                None => Err(kube_error_for_substrate("failed to delete stale pod", err)),
            },
        }
    }

    async fn cleanup_stale_existing_pod_after_create_error(
        &self,
        (sandbox, claim): (&Sandbox, &SandboxExecutionClaim),
        own: (Option<uuid::Uuid>, Option<SandboxActivationAttemptId>),
        existing: &SandboxPodView,
        suspend_restore_storage_uri: Option<&str>,
        (upgrade, upgrade_kept): (Option<&PodUpgrade>, bool),
        witness: &mut UpgradePodWitness,
    ) -> Result<bool, SubstrateError> {
        let Some(reason) = self
            .stale_pod_reason_for_execution(
                sandbox,
                claim,
                existing,
                suspend_restore_storage_uri,
                upgrade,
                upgrade_kept,
            )
            .await?
        else {
            return Ok(false);
        };
        tracing::info!(
            sandbox_id = %sandbox.id,
            pod_name = %claim.row.pod_name,
            generation = claim.row.generation,
            reason = %reason,
            "pod create recovery found stale Kubernetes sandbox pod; replacing it"
        );
        let (op, r) = ("delete_stale_sandbox_pod_after_create_error", &claim.row);
        let (rk, k) = ((sandbox.id, r, op), (sandbox.id, r.generation));
        let was_rev = reason == StalePodReason::PodRevoked;
        let del_res = self.del_revoked_if_match(rk, own, existing, was_rev).await;
        if del_res.is_err() && upgrade.is_some() {
            witness.state = UpgradePod::MayRun;
        }
        if let Some(ok) = del_res? {
            let step = if ok {
                Some(
                    self.store
                        .revoked_step((k, (existing.uid(), r.updated_at), own))
                        .await,
                )
            } else {
                None
            };
            let ret = matches!(&step, Some(Ok(s)) if s.retired());
            if !ret && upgrade.is_some() {
                witness.state = UpgradePod::MayRun;
            }
            if let Some(Err(err)) = step {
                return Err(err);
            }
            if let Some(u) = existing
                .uid()
                .filter(|_| ok && !matches!(step, Some(Ok(PodTrackingCleanup::Deferred(_)))))
            {
                self.store.clear_revoked_pod(k.0, k.1, u);
            }
            if !ok {
                let m = format!(
                    "sandbox {}'s revoked pod {} was not removed; retry",
                    k.0, r.pod_name
                );
                return Err(SubstrateError::restore_in_flight(m));
            }
            return Ok(true);
        } else if let Err(err) = delete_sandbox_pod_with_throttle_retry(
            &self.k8s,
            &claim.row.pod_name,
            "delete_stale_sandbox_pod_after_create_error",
        )
        .await
            && !is_not_found_error(&err)
        {
            return Err(kube_error_for_substrate(
                "failed to delete stale sandbox pod",
                err,
            ));
        }
        // A stopped sandbox's upgrade may owe a disk backup that only its
        // execution's record carries, so that execution is kept, not retired,
        // and this attempt stops here: the node's outcome for the operation is
        // read again by the upgrade's retry, or the owed backup is enqueued by
        // the next activation, never inferred from the pod this deleted. Both
        // the recorded-upgrade check and retirement run in one fenced
        // transaction so a concurrent takeover can't slip between them.
        match self
            .store
            .cleanup_stale_pod_after_create_error(
                sandbox.id,
                claim.row.generation,
                claim.row.activation_attempt_id,
                existing.uid(),
            )
            .await?
        {
            crate::store::StalePodCreateErrorCleanup::KeptRecordedUpgrade => {
                Err(SubstrateError::Unavailable {
                    message: format!(
                        "sandbox {}'s runtime upgrade pod {} was stale after its create's answer was \
                         lost and is deleted; its execution keeps the upgrade's record; retry",
                        sandbox.id, claim.row.pod_name
                    ),
                })
            }
            crate::store::StalePodCreateErrorCleanup::FenceMismatch => {
                Err(SubstrateError::Conflict {
                    message: format!(
                        "sandbox {}'s execution changed before stale pod {} cleanup",
                        sandbox.id, claim.row.pod_name
                    ),
                })
            }
            crate::store::StalePodCreateErrorCleanup::Retired => Ok(true),
        }
    }

    /// Whether `sandbox`'s restore plan resolves, which names a source node or
    /// storage URI, so its create sweeps lingering prior-generation pods: the
    /// plan [`Self::ensure_pod_exists`] selects when its caller passes
    /// neither. A plan that can't be resolved yet answers `false`, leaving
    /// that answer to the selection after the claim.
    async fn restore_plan_sweeps(
        &self,
        sandbox: &Sandbox,
        snapshot: RestoreSnapshotChoice,
    ) -> bool {
        let plan = match normalize_lifecycle(&sandbox.lifecycle).as_str() {
            "suspended" | "restoring" => self.suspend_restore_plan(sandbox, snapshot).await,
            "stopped" => self.stopped_restore_plan(sandbox).await,
            _ => return false,
        };
        plan.is_ok()
    }

    /// The live cap's `Check` point, for a charge whose cap this pod creation
    /// decides: `Check`, or `ReserveAtClaim` on a call that claimed no lease.
    /// Hold the reservation until the pod create returns.
    async fn check_live_cap_for_pod_create(
        &self,
        charge: Option<&RecoveryCharge>,
        sandbox: &Sandbox,
    ) -> Result<Option<pplx_space_substrate::client_live_cap::LiveReservation>, SubstrateError>
    {
        let Some(charge) = charge else {
            return Ok(None);
        };
        if !matches!(charge.cap(), CapPolicy::Check | CapPolicy::ReserveAtClaim) {
            return Ok(None);
        }
        charge
            .reserve_live_cap(sandbox.id, sandbox.activating_client_id.as_ref())
            .await
    }

    /// The live cap's `Check` point for re-driving `pod_name`, a pinned pod a
    /// possibly stale cached verdict saw as `Unschedulable`. When the cap
    /// would decide, the pod is re-read first: one that has bound, or that a
    /// concurrent re-drive already replaced, needs no successor, so the
    /// re-drive keeps it and the cap isn't asked.
    pub(crate) async fn check_live_cap_for_redrive(
        &self,
        charge: Option<&RecoveryCharge>,
        sandbox: &Sandbox,
        pod_name: &str,
    ) -> Result<Option<pplx_space_substrate::client_live_cap::LiveReservation>, SubstrateError>
    {
        let decides = charge.is_some_and(|charge| {
            matches!(charge.cap(), CapPolicy::Check | CapPolicy::ReserveAtClaim)
                && charge.live_cap_configured()
        });
        if !decides {
            return Ok(None);
        }
        let live = fetch_sandbox_pod_uncached(&self.k8s, pod_name)
            .await
            .map_err(|err| {
                kube_error_for_substrate(
                    "failed to re-verify pod before its re-drive's cap check",
                    err,
                )
            })?;
        if live.as_deref().is_some_and(super::redrive::redrive_retains) {
            return Ok(None);
        }
        self.check_live_cap_for_pod_create(charge, sandbox).await
    }

    /// `restore` is the intent of the executor wake this pod materializes
    /// for, a restore or a started recovery. `None` (the start and access
    /// paths) selects a restore plan when one is needed and places the pod as
    /// a user restore does.
    ///
    /// A failure reports, with its error, whether a pod carrying the runtime
    /// upgrade it renders may run ([`UpgradePod`]). That fails closed: while
    /// an upgrade is rendered it's [`UpgradePod::MayRun`] from the moment the
    /// execution claim is taken, and only a proof of absence clears it.
    pub(crate) async fn ensure_pod_exists(
        &self,
        sandbox: &Sandbox,
        restore: Option<&RestoreIntent>,
        suspend_restore_source_node: Option<&str>,
        suspend_restore_storage_uri: Option<&str>,
        ownership: PodMaterializationOwnership,
    ) -> Result<(), MaterializeError> {
        let mut witness = UpgradePodWitness {
            state: UpgradePod::MayRun,
            unsent_fresh_pod: None,
        };
        let materialized = self
            .materialize_pod(
                sandbox,
                restore,
                suspend_restore_source_node,
                suspend_restore_storage_uri,
                ownership,
                &mut witness,
            )
            .await;
        let Err(error) = materialized else {
            return Ok(());
        };
        let mut upgrade_pod = witness.state;
        // A fresh claim this call never sent a create for has no pod of its
        // own: the read finds whether an earlier attempt's pod carrying an
        // upgrade is at the name. A failed read proves nothing.
        if upgrade_pod == UpgradePod::MayRun
            && let Some(pod_name) = witness.unsent_fresh_pod.as_deref()
        {
            match fetch_sandbox_pod_uncached(&self.k8s, pod_name).await {
                Ok(None) => upgrade_pod = UpgradePod::Absent,
                Ok(Some(pod)) if !pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) => {
                    upgrade_pod = UpgradePod::Absent;
                }
                Ok(Some(_)) | Err(_) => {}
            }
        }
        Err(MaterializeError { error, upgrade_pod })
    }

    /// [`Self::ensure_pod_exists`]'s body. `witness` holds what its error
    /// reports; see there.
    async fn materialize_pod(
        &self,
        sandbox: &Sandbox,
        restore: Option<&RestoreIntent>,
        suspend_restore_source_node: Option<&str>,
        suspend_restore_storage_uri: Option<&str>,
        ownership: PodMaterializationOwnership,
        witness: &mut UpgradePodWitness,
    ) -> Result<(), SubstrateError> {
        let pod_materialization_entered = ownership.pod_materialization_entered.clone();
        let charge = ownership.charge.clone();
        let mark_pod_materialization = || {
            if let Some(entered) = pod_materialization_entered.as_ref() {
                entered.store(true, std::sync::atomic::Ordering::Release);
            }
            if let Some(charge) = charge.as_ref() {
                charge.pin_live_pod_may_exist();
            }
        };
        let result = self
            .ensure_pod_inner(
                sandbox,
                restore,
                suspend_restore_source_node,
                suspend_restore_storage_uri,
                ownership,
                witness,
                &mark_pod_materialization,
            )
            .await;
        if matches!(
            result,
            Err(SubstrateError::ActivationInFlight {
                same_target: true,
                ..
            })
        ) {
            mark_pod_materialization();
        }
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "explicit pod materialization inputs"
    )]
    async fn ensure_pod_inner<F: Fn()>(
        &self,
        sandbox: &Sandbox,
        restore: Option<&RestoreIntent>,
        suspend_restore_source_node: Option<&str>,
        suspend_restore_storage_uri: Option<&str>,
        ownership: PodMaterializationOwnership,
        witness: &mut UpgradePodWitness,
        mark_pod_materialization: &F,
    ) -> Result<(), SubstrateError> {
        let PodMaterializationOwnership {
            started_recovery,
            restore_lease_token,
            activation_attempt,
            stopped_materialization_artifact_id,
            charge,
            runtime_upgrade,
            runtime_upgrade_kept,
            pod_materialization_entered: _,
        } = ownership;
        // Until the execution claim below is taken, this materialization has
        // neither sent a create nor read a pod at a claim's name, so an error
        // before then leaves no pod of its own. A kept upgrade's pod exists
        // whatever this call does.
        witness.state = if runtime_upgrade_kept && runtime_upgrade.is_some() {
            UpgradePod::MayRun
        } else {
            UpgradePod::Absent
        };
        let started_recovery_owner_generation =
            started_recovery.map(StartedRecoveryOwnership::generation);
        let sandbox_id = sandbox.id;
        let requested_lifecycle = sandbox
            .lifecycle
            .parse::<SandboxLifecycle>()
            .map_err(|err| SubstrateError::Failed {
                message: format!("failed to parse sandbox pod lifecycle: {err}"),
            })?;
        let sandbox = self.store.require_sandbox(sandbox_id).await?;
        // Read after the refresh, so a rebuild that inherits takes the record
        // as it is now, not as the caller loaded it.
        let pod_client = self
            .k8s
            .activation_client_attribution
            .gate(pod_client_id(activation_attempt.as_ref(), &sandbox));
        let materialization_lifecycle =
            sandbox
                .lifecycle
                .parse::<SandboxLifecycle>()
                .map_err(|err| SubstrateError::Failed {
                    message: format!("failed to parse refreshed sandbox pod lifecycle: {err}"),
                })?;
        if materialization_lifecycle == SandboxLifecycle::Suspending {
            return Err(SubstrateError::suspend_in_flight(sandbox_id));
        }
        let lifecycle_is_materializable = matches!(
            materialization_lifecycle,
            SandboxLifecycle::Created
                | SandboxLifecycle::Creating
                | SandboxLifecycle::Starting
                | SandboxLifecycle::Started
                | SandboxLifecycle::Restoring
                | SandboxLifecycle::Pausing
                | SandboxLifecycle::Paused
                | SandboxLifecycle::Resuming
                | SandboxLifecycle::Suspended
                | SandboxLifecycle::Checkpointing
        ) || (requested_lifecycle == SandboxLifecycle::Stopped
            && materialization_lifecycle == SandboxLifecycle::Stopped);
        let lifecycle_refresh_is_valid = requested_lifecycle == materialization_lifecycle
            || (requested_lifecycle == SandboxLifecycle::Started
                && materialization_lifecycle == SandboxLifecycle::Restoring);
        if !lifecycle_is_materializable || !lifecycle_refresh_is_valid {
            return Err(SubstrateError::Conflict {
                message: format!(
                    "sandbox cannot materialize an execution after lifecycle changed from \
                     {requested_lifecycle} to {materialization_lifecycle}"
                ),
            });
        }
        let claim_lifecycle = if started_recovery_owner_generation.is_some() {
            SandboxLifecycle::Started
        } else {
            materialization_lifecycle
        };
        // A Pod built in a replaced Pod's place takes the replacement claim's
        // generation, above the replaced one, and this pass's activation
        // attempt.
        let replacement_build = |replaced_generation: i64| PodBuildIdentity {
            execution_generation: replaced_generation.saturating_add(1),
            has_activation_attempt: activation_attempt.is_some(),
            gvisor: false,
            runtime_upgrade: runtime_upgrade.is_some(),
        };
        // A restore that would mint its claim sweeps first, against the
        // generation that claim would take. The sweep's deferral otherwise
        // retires each freshly minted claim, so a pod that stays unconfirmed
        // (one whose node holds its teardown) would add a pod-less `replaced`
        // execution for every retry of the wake. The sweep after the claim
        // still decides; this one only keeps a deferral from minting. It runs
        // only for a create that sweeps anyway and selects only pods that sweep
        // would, though it may delete them on a call the claim then refuses,
        // and its deferral comes before the claim's own checks (the restore
        // lease, the lifecycle) would answer.
        if started_recovery.is_none()
            && let Some(generation) = self
                .store
                .unclaimed_execution_generation(sandbox_id)
                .await?
            && (suspend_restore_source_node.is_some()
                || suspend_restore_storage_uri.is_some()
                || self
                    .restore_plan_sweeps(&sandbox, RestoreIntent::snapshot_or_default(restore))
                    .await)
        {
            self.sweep_lingering_prior_generation_pods(sandbox_id, generation)
                .await?;
        }
        // A stopped sandbox's upgrade (target state `stopped`) is recorded on
        // every execution claimed for it, in the claim's own transaction and
        // before any pod is created or reused for it: the pod carries this
        // upgrade, so a retry that finds the execution must render exactly it
        // again. Its pod is pinned to the disk node the caller checked, which
        // the claim checks again under the sandbox's lock.
        let stopped_upgrade_record = match runtime_upgrade.as_ref() {
            Some(upgrade) if upgrade.target_state == PodRuntimeUpgradeTargetState::Stopped => {
                let Some(disk_node) = suspend_restore_source_node else {
                    return Err(SubstrateError::Failed {
                        message: format!(
                            "stopped sandbox {sandbox_id}'s runtime upgrade names no disk node to \
                             pin its pod to"
                        ),
                    });
                };
                Some(StoppedUpgradeRecord {
                    upgrade: upgrade.recorded(),
                    disk_node: disk_node.to_string(),
                    retrying_generation: activation_attempt
                        .as_ref()
                        .and_then(ActivationAttemptAssignment::expected_generation),
                })
            }
            _ => None,
        };
        // Any other activation of a stopped sandbox, or a drain's
        // re-placement of one, may be about to take over an execution a
        // stopped sandbox's runtime upgrade left after reaching its target:
        // its claim clears the upgrade's record, so the disk backup the
        // upgrade may still owe is enqueued first. The claim checks again
        // under the sandbox's lock and refuses retryably if the upgrade still
        // owes it, with none enqueued here.
        let owed_backup_enqueued = if stopped_upgrade_record.is_none()
            && matches!(
                materialization_lifecycle,
                SandboxLifecycle::Stopped | SandboxLifecycle::Restoring
            ) {
            self.enqueue_backup_owed_by_stopped_upgrade(sandbox_id)
                .await?
        } else {
            None
        };
        let mut claim = self
            .store
            .ensure_active_execution_claim_for_lifecycle(
                sandbox_id,
                claim_lifecycle,
                restore_lease_token,
                activation_attempt
                    .as_ref()
                    .map(ActivationAttemptAssignment::request),
                stopped_upgrade_record.as_ref(),
                owed_backup_enqueued,
            )
            .await?;
        // From here on a pod carrying the upgrade may exist at the claim's
        // name, an earlier attempt's or this one's, so every error reports
        // that it may run unless a step below proves otherwise. A claim this
        // call minted can be cleared by a read of its name, until this call
        // sends a create or replaces a pod there.
        if runtime_upgrade.is_some() {
            witness.state = UpgradePod::MayRun;
            if claim.created && !runtime_upgrade_kept {
                witness.unsent_fresh_pod = Some(claim.row.pod_name.clone());
            }
        }
        if let Some(activation_attempt) = activation_attempt.as_ref()
            && let Some(assigned_id) = claim.row.activation_attempt_id
        {
            activation_attempt.record_assigned(
                assigned_id,
                claim.row.generation,
                &claim.row.pod_name,
            );
        }
        let owns_started_recovery = started_recovery_owner_generation
            .is_some_and(|generation| claim.row.generation >= generation);
        let started_recovery_created_execution = started_recovery.is_some_and(|ownership| {
            ownership.created_execution() && ownership.generation() == claim.row.generation
        });
        if !claim.created && !started_recovery_created_execution {
            mark_pod_materialization();
        }
        if claim.row.state == ActiveExecutionState::Recovering && !owns_started_recovery {
            return Ok(());
        }
        let selected_plan = match if suspend_restore_source_node.is_none()
            && suspend_restore_storage_uri.is_none()
        {
            match normalize_lifecycle(&sandbox.lifecycle).as_str() {
                "suspended" | "restoring" => self
                    .suspend_restore_plan(&sandbox, RestoreIntent::snapshot_or_default(restore))
                    .await
                    .map(Some),
                "stopped" => self.stopped_restore_plan(&sandbox).await.map(Some),
                _ => Ok(None),
            }
        } else {
            Ok(None)
        } {
            Ok(plan) => plan,
            Err(err) => {
                if claim.created && execution_pod_create_in_flight(claim.row.state) {
                    let _ = self
                        .store
                        .abandon_created_unmaterialized_create_claim(sandbox.id, &claim)
                        .await?;
                }
                return Err(err);
            }
        };
        let started_recovery_restore_context = if owns_started_recovery
            && suspend_restore_source_node.is_none()
            && suspend_restore_storage_uri.is_none()
        {
            let generation = ExecutionGeneration::new(claim.row.generation).map_err(|err| {
                SubstrateError::Failed {
                    message: format!(
                        "invalid started recovery execution generation {}: {err}",
                        claim.row.generation
                    ),
                }
            })?;
            Some(
                self.store
                    .started_recovery_restore_context(sandbox_id, generation)
                    .await?,
            )
        } else {
            None
        };
        let mut started_recovery_restore_source = None;
        let (started_recovery_remote_storage_uri, started_recovery_has_restore_context) =
            match started_recovery_restore_context.as_ref() {
                Some(StartedRecoveryRestoreContext::Ready(
                    StartedRecoveryRestoreSource::Remote { storage_uri },
                )) => (Some(storage_uri.clone()), true),
                Some(StartedRecoveryRestoreContext::Ready(
                    StartedRecoveryRestoreSource::Local { source_node_name },
                )) => {
                    if started_recovery_created_execution {
                        started_recovery_restore_source =
                            Some(StartedRecoveryRestoreSource::Local {
                                source_node_name: source_node_name.clone(),
                            });
                    }
                    (None, true)
                }
                Some(StartedRecoveryRestoreContext::Pending) => (None, true),
                Some(StartedRecoveryRestoreContext::Unavailable) | None => (None, false),
            };
        let started_recovery_waits_for_restore_source =
            matches!(
                started_recovery_restore_context,
                Some(StartedRecoveryRestoreContext::Pending)
            ) || (matches!(
                started_recovery_restore_context,
                Some(StartedRecoveryRestoreContext::Unavailable)
            ) && self.store.prior_state_exists(sandbox_id).await?);
        let suspend_restore_source_node = suspend_restore_source_node.or(selected_plan
            .as_ref()
            .and_then(|plan| plan.source_node_name.as_deref()));
        let suspend_restore_storage_uri = suspend_restore_storage_uri
            .or(selected_plan
                .as_ref()
                .and_then(|plan| plan.storage_uri.as_deref()))
            .or_else(|| {
                started_recovery_remote_storage_uri
                    .as_ref()
                    .map(|storage_uri| storage_uri.as_wire())
            });

        // Materialize the evacuation toleration up front so it lives long
        // enough for `SandboxPodRequest::Restore`'s borrowed slots. An
        // evacuation carries a cohort while a target cohort is active (a
        // two-MNG rollout in flight). With no rollout, evacuation still
        // happens — we just drop the source-node pin and emit no extra
        // placement.
        let evacuation_toleration_slot: Option<[PodToleration; 1]> =
            match restore.map(|intent| &intent.pod_placement) {
                Some(RestorePodPlacement::Evacuation {
                    cohort: Some(cohort),
                }) => Some([cohort.to_toleration()]),
                Some(RestorePodPlacement::Evacuation { cohort: None })
                | Some(RestorePodPlacement::SourceAffine)
                | None => None,
            };
        // A stopped re-placement stays off every node an earlier execution ran
        // on; see `stopped_replacement_excluded_nodes`.
        let stopped_replacement_excluded_nodes = match stopped_materialization_artifact_id {
            Some(_) => {
                self.store
                    .stopped_replacement_excluded_nodes(sandbox_id)
                    .await?
            }
            None => Vec::new(),
        };
        let evacuation_context = match restore.map(|intent| &intent.pod_placement) {
            Some(RestorePodPlacement::Evacuation { cohort }) => Some(EvacuationContext {
                extra_tolerations: evacuation_toleration_slot
                    .as_ref()
                    .map(|slot| slot.as_slice())
                    .unwrap_or(&[]),
                extra_required_affinity: cohort
                    .as_ref()
                    .map(EvacuationPlacement::to_required_affinity),
                stopped_materialization: stopped_materialization_artifact_id.map(|artifact_id| {
                    StoppedMaterialization {
                        artifact_id,
                        excluded_node_names: &stopped_replacement_excluded_nodes,
                    }
                }),
            }),
            Some(RestorePodPlacement::SourceAffine) | None => None,
        };

        let mut pod_name = claim.row.pod_name.clone();
        // Interrupted source-pinned restore recovery. A prior attempt can create
        // this generation's pinned pod and persist it — moving the row to
        // `created` (pod_uid set, pod_ip NULL) or leaving it `creating` — then be
        // interrupted (crash / cancel / watch error) before its in-request watch
        // re-drives. The fresh-create watch only runs on the request that
        // creates the pod, so without this a retry would reuse the stuck pod and
        // strand the restore on an unavailable source across retries.
        //
        // Detection derives entirely from evidence on the live pod — the
        // required pin in its spec — never from the current
        // `restore_source_node_hard_pin` config: a flag rollback must not
        // strand pods a previous deployment pinned. Gated on a portable
        // snapshot so the successor has a source to restore from;
        // `has_required_source_pin` is false once a prior retry already
        // re-drove cross-node, so this converges without looping.
        if !claim.created && suspend_restore_storage_uri.is_some() {
            let mut existing_pod = match self.lookup_sandbox_pod(&pod_name) {
                Some(existing) => Some(existing),
                // Cache miss on a *persisted* claim (`created`: pod_uid set,
                // pod_ip NULL): the pod exists on the apiserver, but a retry can
                // land on a replica whose reflector hasn't observed it yet.
                // Skipping recovery here would send the retry down the
                // POST-conflict path, which reuses the pinned pod without ever
                // running the scheduling watch (`created` is false there). One
                // authoritative GET on this rare shape closes that. A `creating`
                // claim stays cache-only: its POST may never have happened, so
                // the GET would usually 404, and the create-in-flight early
                // return below is the designed answer while the cache warms.
                None if !execution_pod_create_in_flight(claim.row.state) => {
                    fetch_sandbox_pod_uncached(&self.k8s, &pod_name)
                        .await
                        .map_err(|err| {
                            kube_error_for_substrate(
                                "failed to verify source-pinned restore pod",
                                err,
                            )
                        })?
                }
                None => None,
            };
            if existing_pod.is_some() {
                mark_pod_materialization();
            }
            // An *unpinned* pod matching this execution under a still-`creating`
            // claim may be one whose create was interrupted before its
            // persist: a successor an interrupted re-drive created, or a
            // stopped re-placement's pod (it pins no source node, only excludes
            // prior hosts). Hydrate it now — without this the create-in-flight
            // early return below would leave the row unmaterialized until the
            // stale-create age expires. An interrupted *direct-node*
            // (`spec.nodeName`, local-only) pod takes this path too, and that
            // is deliberate: hydrating flips the row to `created`, which is
            // exactly what unlocks the cache-hit stale-pod classification
            // (`LocalOnlyRestoreNowPortable` -> replace) on the next attempt;
            // skipping it would strand that pod behind the create-in-flight
            // return for the full stale-create age instead. A pod the runtime
            // upgrade rules reject isn't hydrated: the create-in-flight check
            // below replaces it. Both paths confirm the pod from the API
            // before recording it, since the reflector can still hold a pod
            // the API has removed or replaced.
            let inf = execution_pod_create_in_flight(claim.row.state);
            let lv = |p: &SandboxPodView| !p.is_deleting() && terminal_pod_phase(p).is_none();
            let mg = |p: &_| pod_matches_execution_generation(p, sandbox.id, claim.row.generation);
            let plain = |p: &SandboxPodView| {
                runtime_upgrade.is_none()
                    && !p.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
            };
            let ok_upg = |p: &SandboxPodView| {
                runtime_upgrade_stale_reason(p, runtime_upgrade.as_ref(), &sandbox.lifecycle)
                    .is_none()
            };
            let not_rev = |p: &SandboxPodView| {
                !self
                    .store
                    .is_unadopted_revoked_pod((sandbox.id, &claim.row), p.uid())
            };
            let um_plain = |p: &SandboxPodView| {
                !p.has_required_source_pin() && lv(p) && mg(p) && plain(p) && not_rev(p)
            };
            if inf && existing_pod.as_deref().is_some_and(um_plain) {
                let r = fetch_sandbox_pod_uncached(&self.k8s, &pod_name).await;
                existing_pod = r.map_err(|e| kube_error_for_substrate("verify restore pod", e))?;
                if let Some(existing) = existing_pod.as_ref().filter(|p| um_plain(p) && ok_upg(p)) {
                    self.hydrate_execution_pod(
                        sandbox.id,
                        &claim,
                        restore_lease_token,
                        None,
                        existing,
                    )
                    .await?;
                    return Ok(());
                }
            } else if let Some(existing) = existing_pod.as_ref().filter(|p| {
                inf && !p.has_required_source_pin() && !plain(p) && mg(p) && ok_upg(p) && not_rev(p)
            }) {
                let live = fetch_sandbox_pod_uncached(&self.k8s, &pod_name)
                    .await
                    .map_err(|err| {
                        kube_error_for_substrate("failed to verify an unrecorded upgrade pod", err)
                    })?
                    .filter(|live| live.uid().is_some() && live.uid() == existing.uid())
                    .filter(|live| {
                        !runtime_upgrade_kept
                            || runtime_upgrade.as_ref().is_none_or(|upgrade| {
                                live.carries_runtime_upgrade(upgrade.operation_id)
                            })
                    });
                if let Some(live) = live {
                    if live.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) {
                        witness.state = UpgradePod::MayRun;
                    }
                    self.hydrate_execution_pod(
                        sandbox.id,
                        &claim,
                        restore_lease_token,
                        runtime_upgrade.as_ref(),
                        &live,
                    )
                    .await?;
                    return Ok(());
                }
                // A call that only keeps an upgrade places nothing, so with
                // the kept pod not at the name it adopts and deletes nothing
                // either. A decided upgrade goes on as a cache miss would.
                if let Some(upgrade) = runtime_upgrade.as_ref().filter(|_| runtime_upgrade_kept) {
                    return Err(SubstrateError::restore_in_flight(format!(
                        "sandbox {sandbox_id}'s pod {pod_name} carrying its kept runtime upgrade \
                         {} isn't the one the API has at the name, so this activation adopts and \
                         places nothing; retry once the kept pod's outcome is read or the \
                         sandbox is no longer stranded",
                        upgrade.operation_id
                    )));
                }
            }
            let pin_state = existing_pod.as_ref().and_then(|existing| {
                (!existing.is_deleting()
                    && !existing.is_terminal()
                    && existing.has_required_source_pin())
                .then(|| scheduling_outcome_of(existing))
            });
            if let Some(cached_outcome) = pin_state {
                // Trust a settled cached decision; otherwise re-observe with the
                // bounded watch (which ends in an authoritative apiserver GET) —
                // the original request may have crashed before the Unschedulable
                // condition ever reached this replica's reflector, and skipping
                // recovery on a lagging cache would burn a full readiness
                // timeout per retry until it catches up. A pod that is
                // genuinely still undecided falls through unharmed: only an
                // explicit Unschedulable verdict re-drives.
                let outcome = match cached_outcome {
                    Some(outcome) => Some(outcome),
                    None => {
                        Box::pin(self.await_scheduling_outcome(&pod_name, SCHEDULING_WATCH_BUDGET))
                            .await?
                    }
                };
                // A kept pod's upgrade is never re-driven: the successor would
                // render it on a new pod under a decision that refused.
                if outcome == Some(SchedulingOutcome::Unschedulable) && !runtime_upgrade_kept {
                    if existing_pod
                        .as_deref()
                        .is_some_and(|p| p.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId))
                    {
                        witness.state = UpgradePod::MayRun;
                    }
                    // The re-drive replaces a pod an earlier activation
                    // created, so it's this activation's pod creation: the
                    // live cap checks it first, unless the pod has bound.
                    let mut live = self
                        .check_live_cap_for_redrive(charge.as_ref(), &sandbox, &pod_name)
                        .await?;
                    // As before a create: a cancelled re-drive may still
                    // leave its successor pod.
                    mark_pod_may_exist(&mut live);
                    // Boxed so this already-huge async fn's stack frame embeds
                    // only a pointer, not the re-drive sub-future. The re-drive
                    // itself re-verifies the pod with an authoritative GET
                    // before any teardown. Its successor renders the upgrade.
                    witness.unsent_fresh_pod = None;
                    let u = existing_pod.as_deref().and_then(SandboxPodView::uid);
                    let src = (suspend_restore_source_node, u, suspend_restore_storage_uri);
                    let who = (
                        restore_lease_token,
                        pod_client.as_ref(),
                        runtime_upgrade.as_ref(),
                    );
                    let mut redrive_upgrade_absent = false;
                    let redriven =
                        Box::pin(self.redrive_unschedulable_restore_cross_node_with_absence(
                            crate::metrics::sandbox::restore::RedrivePath::Retry,
                            &sandbox,
                            &claim,
                            claim_lifecycle,
                            src,
                            who,
                            Some(&mut redrive_upgrade_absent),
                        ))
                        .await;
                    // A failed re-drive may have left its successor pod
                    // behind (an unconfirmed create, or a failed cleanup),
                    // so any re-drive error keeps the count rather than
                    // releasing it, even one that failed before touching a
                    // pod.
                    let redriven = match redriven {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            if redrive_upgrade_absent && !runtime_upgrade_kept {
                                witness.state = UpgradePod::Absent;
                            }
                            keep_live(live);
                            return Err(error);
                        }
                    };
                    match redriven {
                        RedriveOutcome::Redriven(cross_node_pod) => {
                            keep_live(live);
                            if cross_node_pod
                                .has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
                            {
                                witness.state = UpgradePod::MayRun;
                            }
                            let g = claim.row.generation;
                            let exp = cross_node_pod.uid().map(|u| {
                                super::super::store::ExpectedExecutionPod(
                                    g,
                                    super::super::store::ExpectedPodFence(Some(u), None),
                                    Some(u),
                                )
                            });
                            self.remember_fenced_pod_node_placement(
                                sandbox.id,
                                &cross_node_pod,
                                exp,
                                PlacementRetryDisposition::RetryConverges,
                            )
                            .await?;
                            // The original may not have emitted a landing
                            // for this restore (it was interrupted, or its
                            // watch ended undecided and recorded
                            // `placement:unknown`, which share queries
                            // exclude), so this retry's successful fallback
                            // could otherwise be invisible to the
                            // cross-host-share signal. The successor's source
                            // annotation says whether the source still held
                            // trusted local bytes.
                            let local_snapshot_present = cross_node_pod
                                .annotation(SandboxPodKey::SuspendRestoreSourceNode)
                                .is_some_and(|value| !value.trim().is_empty());
                            crate::metrics::sandbox::restore::placement_directed(
                                crate::metrics::sandbox::restore::PlacementSample {
                                    placement: crate::metrics::sandbox::restore::RestorePlacement::CrossNode,
                                    local_snapshot_present,
                                    pin: crate::metrics::sandbox::restore::SourcePin::None,
                                },
                            );
                            return Ok(());
                        }
                        RedriveOutcome::OwnershipLost => {
                            return materialization_ownership_lost(
                                (sandbox.id, &claim.row.pod_name),
                                runtime_upgrade.as_ref(),
                                restore_lease_token,
                            );
                        }
                        // The pin bound after all (our verdict was stale) or a
                        // concurrent re-drive already replaced it — its pod
                        // metadata is persisted, so record node placement and
                        // return. No metric here: whichever request created the
                        // live pod emits for it.
                        RedriveOutcome::PodRetained { pod, .. } => {
                            keep_live(live);
                            if pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) {
                                witness.state = UpgradePod::MayRun;
                            }
                            let g = claim.row.generation;
                            let exp = pod.uid().map(|u| {
                                super::super::store::ExpectedExecutionPod(
                                    g,
                                    super::super::store::ExpectedPodFence(Some(u), None),
                                    Some(u),
                                )
                            });
                            let placed = self
                                .remember_fenced_pod_node_placement(
                                    sandbox.id,
                                    &pod,
                                    exp,
                                    PlacementRetryDisposition::RetryConverges,
                                )
                                .await?;
                            if pod.node_name().is_some_and(|n| !n.trim().is_empty())
                                && placed.is_none()
                            {
                                return materialization_ownership_lost(
                                    (sandbox.id, &claim.row.pod_name),
                                    runtime_upgrade.as_ref(),
                                    restore_lease_token,
                                );
                            }
                            return Ok(());
                        }
                    }
                }
                // Scheduled: the pin landed after all — fall through to the
                // normal existing-pod handling below.
            }
        }
        // A creating execution this caller didn't create normally has another
        // request creating its pod, which the caller waits for until the
        // execution is old enough to replace. A user restore that holds the
        // execution's dispatch fence owns that create, as after taking the
        // restore over from an owner that died before its Wake: it creates
        // the pod under the same generation, or reuses the one the dead owner
        // left, rather than waiting for that owner.
        let owns_pod_create = match restore_lease_token {
            Some(restore_lease_token)
                if !claim.created
                    && execution_pod_create_in_flight(claim.row.state)
                    && !claim.row.create_age_expired =>
            {
                self.store
                    .holds_restore_dispatch_fence(
                        sandbox_id,
                        claim.row.generation,
                        restore_lease_token,
                    )
                    .await?
            }
            _ => false,
        };
        // Whether this call creates the pod of a `creating` execution it
        // didn't mint: one rendering a runtime upgrade, under a claim its own
        // attempt holds, whose pod is confirmed missing.
        let mut create_missing_upgrade_pod = false;
        let mut uncached_creating_pod = None;
        if !claim.created
            && execution_pod_create_in_flight(claim.row.state)
            && let Some(upgrade) = runtime_upgrade.as_ref()
        {
            // A pod at the claim's name carrying the runtime upgrade this
            // materialization renders is this execution's: an earlier attempt
            // of the same operation created it and ended between its POST and
            // its persist. Hydrate it rather than answering create-in-flight.
            // A stopped sandbox's upgrade has no restore source for the
            // hydration above to run on, and a `stopped` claim never ages into
            // a stale create, so without this its placement, which the stop's
            // teardown cleared, would never come back, and the node's
            // publication, accepted only from the node the sandbox is placed
            // on, would never land. The reflector may not have seen a pod an
            // attempt on another replica created, so a cache miss is
            // confirmed with one GET.
            //
            // With no pod there, the attempt that claimed the execution ended
            // before its create was sent, and a create still in flight is
            // only one this call's claim superseded: every claim, takeover,
            // expiry and record refreshes the execution, so it never ages
            // into a stale create while an upgrade's retries keep coming, and
            // answering create-in-flight would leave each retry without a pod
            // to read. So the attempt holding the claim creates it, at the
            // claim's name: a superseded create that lands first conflicts,
            // and the conflict path reads the pod it left.
            // The claim's pod name fixes its generation, but not its UID: an
            // interrupted re-drive replaces a source-pinned pod with a
            // successor at the same name carrying the same operation, and a
            // reflector can still hold the deleted one. Hydrating that would
            // record a UID no pod has, so the pod is read from the API.
            let existing = self
                .read_sandbox_pod_uncached(&pod_name)
                .await
                .map_err(|err| {
                    kube_error_for_substrate("failed to read the runtime upgrade's pod", err)
                })?;
            match existing {
                Some(existing)
                    if existing.carries_runtime_upgrade(upgrade.operation_id)
                        && !self
                            .store
                            .is_unadopted_revoked_pod((sandbox.id, &claim.row), existing.uid()) =>
                {
                    self.hydrate_execution_pod(
                        sandbox.id,
                        &claim,
                        restore_lease_token,
                        runtime_upgrade.as_ref(),
                        &existing,
                    )
                    .await?;
                    return Ok(());
                }
                // A pod without this operation's annotation wasn't placed by
                // this upgrade: keep it so the stale-create check below runs
                // even before the reflector caches it.
                Some(existing) => {
                    mark_pod_materialization();
                    uncached_creating_pod = Some(existing);
                }
                // No pod at the claim's name: this attempt holds the claim
                // (assigned under the claim's row lock, refused while another
                // lease runs), so it creates the pod rather than waiting on a
                // create no attempt is making. This covers a start's or
                // resume's upgrade as well as the stopped upgrade's. A create
                // still in flight lands at the same name and meets the
                // conflict path, which reuses the pod carrying the operation.
                None => {
                    create_missing_upgrade_pod = activation_attempt
                        .as_ref()
                        .and_then(ActivationAttemptAssignment::assigned_id)
                        .is_some();
                }
            }
        }
        if !create_missing_upgrade_pod
            && !owns_pod_create
            && !claim.created
            && execution_pod_create_in_flight(claim.row.state)
        {
            // A pod at the claim's name without this upgrade (read uncached
            // above) or a cached pod that the runtime upgrade rules reject
            // isn't a create still in flight for this materialization: an
            // activation that ended before persisting its pod left it, and
            // the claim moved on. Reusing it would Wake an upgrade's
            // placeholder, or read a start's pod as an upgrade's outcome, so
            // it's confirmed and replaced below like a stale create.
            // An uncached pod loaded above wins over the reflector cache when checking
            // whether the creating pod is rejected or revoked.
            let runtime_upgrade_rejects_pod = uncached_creating_pod
                .clone()
                .or_else(|| self.lookup_sandbox_pod(&pod_name))
                .is_some_and(|pod| {
                    let (ug, st) = (runtime_upgrade.as_ref(), &self.store);
                    let kept_ok = runtime_upgrade_kept
                        && ug.is_some_and(|u| pod.carries_runtime_upgrade(u.operation_id));
                    (!kept_ok && st.is_unadopted_revoked_pod((sandbox.id, &claim.row), pod.uid()))
                        || (runtime_upgrade_kept && !kept_ok && ug.is_some())
                        || runtime_upgrade_stale_reason(
                            &pod,
                            runtime_upgrade.as_ref(),
                            &sandbox.lifecycle,
                        )
                        .is_some()
                });
            if !runtime_upgrade_rejects_pod
                && !stale_restore_execution_create(
                    &sandbox.lifecycle,
                    claim.row.state,
                    claim.row.create_age_expired,
                )
            {
                let pod_create_context = self
                    .pod_create_context_for_claim(
                        &sandbox,
                        &claim,
                        evacuation_context,
                        suspend_restore_source_node,
                        suspend_restore_storage_uri,
                    )
                    .await?;
                if !claim.row.create_age_expired
                    || !matches!(pod_create_context, PodCreateContext::OnDemand)
                {
                    self.require_observed_create_claim_in_flight(&sandbox, &claim)
                        .await?;
                    return Ok(());
                }
            }

            let existing = match uncached_creating_pod.take() {
                Some(existing) => Some(existing),
                None => fetch_sandbox_pod_uncached(&self.k8s, &pod_name)
                    .await
                    .map_err(|err| {
                        kube_error_for_substrate("failed to verify stale creating pod", err)
                    })?,
            };
            let mut rev_f = None;
            let replacement_reason = if let Some(existing) = existing.as_ref() {
                if existing.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) {
                    witness.state = UpgradePod::MayRun;
                }
                if let Some(reason) = self
                    .stale_pod_reason_for_execution(
                        &sandbox,
                        &claim,
                        existing,
                        suspend_restore_storage_uri,
                        runtime_upgrade.as_ref(),
                        runtime_upgrade_kept,
                    )
                    .await?
                {
                    self.pod_network_policy_for_build(
                        sandbox_id,
                        replacement_build(claim.row.generation),
                        &claim,
                    )
                    .await?;
                    tracing::info!(
                        sandbox_id = %sandbox.id,
                        pod_name = %pod_name,
                        generation = claim.row.generation,
                        reason = %reason,
                        "replacing stale creating Kubernetes pod"
                    );
                    // A pod deleted here may still be terminating.
                    witness.unsent_fresh_pod = None;
                    let rk = (
                        (sandbox_id, &claim.row, "delete_stale_create_pod"),
                        reason == StalePodReason::PodRevoked,
                    );
                    let att = activation_attempt
                        .as_ref()
                        .and_then(ActivationAttemptAssignment::assigned_id);
                    let (own, upg) = ((restore_lease_token, att), runtime_upgrade.as_ref());
                    if let Some(ok) = self
                        .del_revoked_or_yield(rk, own, existing, upg, witness)
                        .await?
                    {
                        if !ok {
                            return Ok(());
                        }
                        rev_f = Some(((existing.uid(), claim.row.updated_at), own));
                    } else {
                        self.delete_stale_pod(
                            sandbox_id,
                            &pod_name,
                            existing,
                            "delete_stale_create_pod",
                        )
                        .await?;
                    }
                    reason.to_string()
                } else {
                    self.hydrate_execution_pod(
                        sandbox.id,
                        &claim,
                        restore_lease_token,
                        runtime_upgrade.as_ref(),
                        existing,
                    )
                    .await?;
                    return Ok(());
                }
            } else {
                self.pod_network_policy_for_build(
                    sandbox_id,
                    replacement_build(claim.row.generation),
                    &claim,
                )
                .await?;
                tracing::warn!(
                    sandbox_id = %sandbox.id,
                    pod_name = %pod_name,
                    generation = claim.row.generation,
                    "stale creating Kubernetes execution has no live pod; replacing generation"
                );
                "missing".to_string()
            };

            let replaced_generation = claim.row.generation;
            let replaced_pod_name = pod_name.clone();
            let Some(replacement_claim) = self
                .store
                .replace_claim_fenced(
                    sandbox_id,
                    replaced_generation,
                    "replaced",
                    activation_attempt
                        .as_ref()
                        .map(ActivationAttemptAssignment::request),
                    stopped_upgrade_record.as_ref(),
                    rev_f,
                )
                .await?
            else {
                return materialization_ownership_lost(
                    (sandbox_id, &claim.row.pod_name),
                    runtime_upgrade.as_ref(),
                    restore_lease_token,
                );
            };
            SandboxEvent::new(
                sandbox_id,
                SandboxEventType::ExecutionReplaced,
                SandboxEventSource::Substrate,
            )
            .emit_with(
                SandboxEventDetails::default()
                    .operation("ensure_pod_exists")
                    .reason(replacement_reason)
                    .lifecycle_state(sandbox.lifecycle.as_str())
                    .execution_generation(replaced_generation.to_string())
                    .pod_name(replaced_pod_name),
            );
            claim = replacement_claim;
            if let Some(activation_attempt) = activation_attempt.as_ref()
                && let Some(assigned_id) = claim.row.activation_attempt_id
            {
                activation_attempt.record_assigned(
                    assigned_id,
                    claim.row.generation,
                    &claim.row.pod_name,
                );
            }
            pod_name = claim.row.pod_name.clone();
        }

        let started_recovery_requires_handoff = owns_started_recovery
            && (started_recovery_waits_for_restore_source
                || (!started_recovery_created_execution
                    && (started_recovery_has_restore_context
                        || suspend_restore_source_node.is_some()
                        || suspend_restore_storage_uri.is_some())));

        // Cheap cache check first. Recovery with prior state confirms cache
        // misses because a missing tracked pod requires an atomic restore-source
        // handoff before creating its successor. Other cache misses proceed to
        // POST, where the 409-recovery branch confirms conflicting pods.
        let cached_pod_present = self.lookup_sandbox_pod(&pod_name).is_some();
        if uncached_creating_pod.is_some()
            || cached_pod_present
            || started_recovery_requires_handoff
        {
            if uncached_creating_pod.is_some() || cached_pod_present {
                mark_pod_materialization();
            }
            // The reflector cache is eventually consistent, so an evicted or
            // force-deleted pod could still appear alive, while a recently
            // created pod could be absent. Confirm with an authoritative GET,
            // reusing the uncached read above when it already loaded the pod.
            let existing = match uncached_creating_pod.take() {
                Some(existing) => Some(existing),
                None => fetch_sandbox_pod_uncached(&self.k8s, &pod_name)
                    .await
                    .map_err(|err| {
                        kube_error_for_substrate("failed to verify cached sandbox pod", err)
                    })?,
            };
            if let Some(existing) = existing {
                mark_pod_materialization();
                if existing.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) {
                    witness.state = UpgradePod::MayRun;
                }
                if let Some(reason) = self
                    .stale_pod_reason_for_execution(
                        &sandbox,
                        &claim,
                        &existing,
                        suspend_restore_storage_uri,
                        runtime_upgrade.as_ref(),
                        runtime_upgrade_kept,
                    )
                    .await?
                {
                    self.pod_network_policy_for_build(
                        sandbox_id,
                        replacement_build(claim.row.generation),
                        &claim,
                    )
                    .await?;
                    if started_recovery_requires_handoff
                        && let Some(pod_uid) =
                            existing.uid().and_then(|uid| PodUid::parse(uid).ok())
                    {
                        let generation =
                            ExecutionGeneration::new(claim.row.generation).map_err(|error| {
                                SubstrateError::Failed {
                                    message: format!(
                                        "invalid started recovery execution generation: {error}"
                                    ),
                                }
                            })?;
                        if self
                            .store
                            .local_suspend_backup_pending(sandbox_id, generation, &pod_uid)
                            .await?
                        {
                            return Err(SubstrateError::suspend_in_flight(sandbox_id));
                        }
                    }
                    tracing::info!(
                        sandbox_id = %sandbox.id,
                        pod_name = %pod_name,
                        generation = claim.row.generation,
                        reason = %reason,
                        "replacing stale Kubernetes sandbox execution pod"
                    );
                    // A pod deleted here may still be terminating.
                    witness.unsent_fresh_pod = None;
                    let rk = (
                        (sandbox_id, &claim.row, "delete_stale_sandbox_pod"),
                        reason == StalePodReason::PodRevoked,
                    );
                    let att = activation_attempt
                        .as_ref()
                        .and_then(ActivationAttemptAssignment::assigned_id);
                    let (own, upg, mut rev_f) =
                        ((restore_lease_token, att), runtime_upgrade.as_ref(), None);
                    if let Some(ok) = self
                        .del_revoked_or_yield(rk, own, &existing, upg, witness)
                        .await?
                    {
                        if !ok {
                            return Ok(());
                        }
                        rev_f = Some(((existing.uid(), claim.row.updated_at), own));
                    } else {
                        self.delete_stale_pod(
                            sandbox_id,
                            &pod_name,
                            &existing,
                            "delete_stale_sandbox_pod",
                        )
                        .await?;
                    }
                    if started_recovery_requires_handoff {
                        if let Some(((Some(u), _), _)) = rev_f {
                            self.store
                                .clear_revoked_pod(sandbox_id, claim.row.generation, u);
                        }
                        if !self
                            .replace_started_recovery_pod(
                                &sandbox,
                                &mut claim,
                                &mut pod_name,
                                &mut started_recovery_restore_source,
                                StartedRecoveryPodReplacement {
                                    reason: reason.to_string(),
                                    restore_context: started_recovery_restore_context.clone(),
                                    explicit_source_node: suspend_restore_source_node,
                                    explicit_storage_uri: suspend_restore_storage_uri,
                                    activation_assignment: activation_attempt.as_ref(),
                                },
                            )
                            .await?
                        {
                            return Ok(());
                        }
                    } else {
                        let replaced_generation = claim.row.generation;
                        let replaced_pod_name = pod_name.clone();
                        let Some(replacement_claim) = self
                            .store
                            .replace_claim_fenced(
                                sandbox_id,
                                replaced_generation,
                                "replaced",
                                activation_attempt
                                    .as_ref()
                                    .map(ActivationAttemptAssignment::request),
                                stopped_upgrade_record.as_ref(),
                                rev_f,
                            )
                            .await?
                        else {
                            return materialization_ownership_lost(
                                (sandbox_id, &claim.row.pod_name),
                                runtime_upgrade.as_ref(),
                                restore_lease_token,
                            );
                        };
                        let replacement_event_details = started_recovery_replacement_event_details(
                            SandboxEventDetails::default()
                                .operation("ensure_pod_exists")
                                .reason(reason.to_string())
                                .lifecycle_state(sandbox.lifecycle.as_str())
                                .execution_generation(replaced_generation.to_string())
                                .pod_name(replaced_pod_name),
                            suspend_restore_source_node,
                            suspend_restore_storage_uri,
                            None,
                        );
                        SandboxEvent::new(
                            sandbox_id,
                            SandboxEventType::ExecutionReplaced,
                            SandboxEventSource::Substrate,
                        )
                        .emit_with(replacement_event_details);
                        claim = replacement_claim;
                        if let Some(activation_attempt) = activation_attempt.as_ref()
                            && let Some(assigned_id) = claim.row.activation_attempt_id
                        {
                            activation_attempt.record_assigned(
                                assigned_id,
                                claim.row.generation,
                                &claim.row.pod_name,
                            );
                        }
                        pod_name = claim.row.pod_name.clone();
                    }
                } else {
                    self.hydrate_execution_pod(
                        sandbox.id,
                        &claim,
                        restore_lease_token,
                        runtime_upgrade.as_ref(),
                        &existing,
                    )
                    .await?;
                    return Ok(());
                }
            } else if started_recovery_requires_handoff {
                self.pod_network_policy_for_build(
                    sandbox_id,
                    replacement_build(claim.row.generation),
                    &claim,
                )
                .await?;
                if !self
                    .replace_started_recovery_pod(
                        &sandbox,
                        &mut claim,
                        &mut pod_name,
                        &mut started_recovery_restore_source,
                        StartedRecoveryPodReplacement {
                            reason: "missing".to_string(),
                            restore_context: started_recovery_restore_context.clone(),
                            explicit_source_node: suspend_restore_source_node,
                            explicit_storage_uri: suspend_restore_storage_uri,
                            activation_assignment: activation_attempt.as_ref(),
                        },
                    )
                    .await?
                {
                    return Ok(());
                }
            }
        }

        let (suspend_restore_source_node, suspend_restore_storage_uri) =
            if suspend_restore_source_node.is_some() || suspend_restore_storage_uri.is_some() {
                (suspend_restore_source_node, suspend_restore_storage_uri)
            } else {
                match started_recovery_restore_source.as_ref() {
                    Some(StartedRecoveryRestoreSource::Local { source_node_name }) => {
                        (Some(source_node_name.as_str()), None)
                    }
                    Some(StartedRecoveryRestoreSource::Remote { storage_uri }) => {
                        (None, Some(storage_uri.as_wire()))
                    }
                    None => (None, None),
                }
            };

        if !create_missing_upgrade_pod
            && !owns_pod_create
            && !claim.created
            && execution_pod_create_in_flight(claim.row.state)
        {
            self.require_observed_create_claim_in_flight(&sandbox, &claim)
                .await?;
            return Ok(());
        }
        if !self
            .store
            .active_execution_is_generation(sandbox_id, claim.row.generation)
            .await?
        {
            tracing::debug!(
                sandbox_id = %sandbox.id,
                pod_name = %claim.row.pod_name,
                generation = claim.row.generation,
                "skipping Kubernetes sandbox pod create for replaced execution generation"
            );
            if let Some(upgrade) = runtime_upgrade.as_ref() {
                return Err(ownership_lost_with_upgrade(
                    sandbox.id,
                    &claim.row.pod_name,
                    upgrade,
                ));
            }
            return Ok(());
        }

        // A kept pod's upgrade only settles that pod, so this comes before
        // the live cap's check: it creates nothing. With none left to
        // settle, a new pod would be a new attempt the decision refused, so
        // nothing is created; the pod that was kept may have booted the
        // upgrade, so the caller treats this as node work that may still run.
        if runtime_upgrade_kept && let Some(upgrade) = runtime_upgrade.as_ref() {
            // A reflector that hasn't seen the kept pod leads here too, so
            // its absence is confirmed from the API first. A kept pod that's
            // there is left for the outcome wait to read, recorded first if
            // its activation never recorded it.
            let existing = fetch_sandbox_pod_uncached(&self.k8s, &pod_name)
                .await
                .map_err(|err| {
                    kube_error_for_substrate("failed to read the kept upgrade pod", err)
                })?;
            if let Some(existing) = existing
                && existing.carries_runtime_upgrade(upgrade.operation_id)
            {
                if !claim.created && execution_pod_create_in_flight(claim.row.state) {
                    self.hydrate_execution_pod(
                        sandbox.id,
                        &claim,
                        restore_lease_token,
                        runtime_upgrade.as_ref(),
                        &existing,
                    )
                    .await?;
                }
                return Ok(());
            }
            return Err(SubstrateError::restore_in_flight(format!(
                "sandbox {sandbox_id}'s kept pod {pod_name} carrying runtime upgrade {} is gone, \
                 and its decision no longer renders the upgrade, so no new pod is placed for it; \
                 retry once the pod's outcome is read or the sandbox is no longer stranded",
                upgrade.operation_id
            )));
        }
        // The live cap's `Check` point: this branch is about to create a pod.
        // A refusal is a refused charge, not a failed activation, so it gives
        // back the claim it created, as the other pre-create failures do.
        let live = match self
            .check_live_cap_for_pod_create(charge.as_ref(), &sandbox)
            .await
        {
            Ok(live) => live,
            Err(error) => {
                if claim.created && execution_pod_create_in_flight(claim.row.state) {
                    let _ = self
                        .store
                        .abandon_created_unmaterialized_create_claim(sandbox.id, &claim)
                        .await?;
                }
                return Err(error);
            }
        };

        let pod_create_context = self
            .pod_create_context_for_claim(
                &sandbox,
                &claim,
                evacuation_context,
                suspend_restore_source_node,
                suspend_restore_storage_uri,
            )
            .await?
            .upgrading_runtime(runtime_upgrade.as_ref());
        // Snapshot the placement decision before the context is consumed by
        // `sandbox_pod_request`; emitted once below on a confirmed fresh create,
        // after any in-request cross-node re-drive so it reflects the landing site.
        let placement_sample = restore_placement_sample(
            &pod_create_context,
            self.k8s.sandbox_pod_config.restore_source_node_hard_pin,
        );
        // Resolved before the prior-generation sweep and before any pod is
        // POSTed, so an unplaceable sandbox fails without leaving a pod behind —
        // and, for a local-only restore, before its source-node pin is
        // rendered. `pod_create_context` is consumed by `sandbox_pod_request`
        // further down, so this reads it while it is still in hand.
        //
        // The execution claim is already outstanding at this point — it is
        // bound upstream — which is exactly why this goes through the
        // claim-retiring wrapper rather than resolving directly.
        let node_group_placement = self
            .resolve_node_group_placement_for_claim(&sandbox, &claim, &pod_create_context)
            .await?;
        let environment = self
            .resolve_pod_environment_for_claim(&sandbox, &claim, &pod_create_context)
            .await?;

        let auto_lifecycle = match self
            .store
            .auto_lifecycle_policy_after_claim(sandbox.id)
            .await
        {
            Ok(policy) => policy,
            Err(error) => {
                if claim.created && execution_pod_create_in_flight(claim.row.state) {
                    self.store
                        .abandon_created_unmaterialized_create_claim(sandbox.id, &claim)
                        .await?;
                }
                return Err(error);
            }
        };
        let auto_lifecycle_json =
            serde_json::to_string(&auto_lifecycle).map_err(|err| SubstrateError::Failed {
                message: format!("failed to serialize auto lifecycle policy: {err}"),
            })?;
        // The claim is this Pod's now, so the build checks its own identity and
        // reads the policy the Pod carries, whatever an earlier check read. A
        // Pod it can't build gives back a claim this call created.
        let build = PodBuildIdentity {
            execution_generation: claim.row.generation,
            has_activation_attempt: claim.row.bootstrap_route_activation_id().is_some(),
            gvisor: false,
            runtime_upgrade: runtime_upgrade.is_some(),
        };
        let network_policy = self
            .pod_network_policy_for_build(sandbox.id, build, &claim)
            .await?;
        let expected_network_policy_ref = network_policy.expected_ref(sandbox.id, build)?;
        let egress_forward_rules = network_policy.policy.has_egress_forward_rules();
        let network_policy_generation = network_policy.generation;
        let network_policy_json = serde_json::to_string(&network_policy.policy).map_err(|err| {
            SubstrateError::Failed {
                message: format!("failed to serialize network policy: {err}"),
            }
        })?;
        ensure_network_policy_annotation_size(&network_policy_json)?;
        let sandbox_owner = self.store.sandbox_owner_for_user(sandbox.user_id);
        let pod_inputs = SandboxPodRequestInputs {
            sandbox_owner: &sandbox_owner,
            auto_lifecycle_json: &auto_lifecycle_json,
            network_policy_json: &network_policy_json,
            network_policy_generation,
            expected_network_policy_ref,
            egress_forward_rules,
            node_group_placement: node_group_placement.placement(),
            environment,
            client_id: pod_client.as_ref(),
        };
        // An execution this call didn't claim may already have its Pod, which
        // the Pod cache may not hold yet. With no node for a new Pod, the pass
        // goes on with that one if it may be reused. An execution left active
        // with no such Pod has its restore's fence expired, so the next retry
        // takes it over at once.
        if egress_forward_rules
            && let Err(refusal) = self.egress_forward_rules_placement_for_build(
                &sandbox,
                &claim.row,
                pod_inputs.clone(),
                pod_create_context,
            )
        {
            if !claim.created {
                if suspend_restore_source_node.is_some() || suspend_restore_storage_uri.is_some() {
                    self.sweep_lingering_prior_generation_pods(sandbox.id, claim.row.generation)
                        .await?;
                }
                if let Some(existing) = self
                    .reusable_execution_pod(
                        &sandbox,
                        &claim,
                        suspend_restore_storage_uri,
                        (runtime_upgrade.as_ref(), runtime_upgrade_kept),
                    )
                    .await?
                {
                    let mut live = live;
                    mark_pod_materialization();
                    mark_pod_may_exist(&mut live);
                    witness.unsent_fresh_pod = None;
                    witness.state =
                        if existing.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) {
                            UpgradePod::MayRun
                        } else {
                            UpgradePod::Absent
                        };
                    self.hydrate_execution_pod(
                        sandbox.id,
                        &claim,
                        restore_lease_token,
                        runtime_upgrade.as_ref(),
                        &existing,
                    )
                    .await?;
                    return Ok(());
                }
                if let Some(token) = restore_lease_token
                    && let Err(error) = self
                        .store
                        .expire_unsent_user_restore_fence(sandbox_id, token)
                        .await
                {
                    tracing::warn!(
                        %sandbox_id,
                        %error,
                        "could not expire the restore's dispatch fence after a pod placement \
                         refusal; the fence ends at its own expiry"
                    );
                }
            }
            return self
                .retire_unmaterialized_claim_on_error(
                    &sandbox,
                    &claim,
                    Err(refusal),
                    "the egress-forward-rules node",
                )
                .await;
        }

        // Sweep of lingering older-generation pods before a restore create — a
        // create prerequisite, not best-effort. An interrupted re-drive can
        // strand a source-pinned pod that no request ever deleted (the
        // transient-lifecycle sweeper reverts the sandbox row but never touches
        // pods); if the source later frees capacity, kube-scheduler binds that
        // stale pod and the shim starts an orphan VM for a sandbox that may
        // already be `suspended`. So each such pod must be confirmed **gone**
        // before the successor is materialized. Only pods from generations
        // **strictly older** than this claim are selected (never by name
        // exclusion alone): a concurrent request that superseded this claim has
        // a >= generation and is never touched. Deleting a strictly-older-
        // generation pod is always safe — it must not run.
        //
        // Fail-closed: an unconfirmed delete (timeout / observe-error / delete
        // error) retires this freshly-created claim and returns retryable, so
        // no successor is POSTed while an older pod might still be running, and
        // the retry re-runs the sweep instead of no-oping on the create-in-
        // flight early return. A cold pod-reflector cache cannot enumerate
        // prior-generation pods, so it takes the same retryable deferral rather
        // than materializing a successor unswept: `/readyz` gates external
        // traffic on the reflector, but that indirect invariant does not cover
        // direct/internal callers or a readiness-routing mistake, so the create
        // itself refuses until the cache is warm.
        if (suspend_restore_source_node.is_some() || suspend_restore_storage_uri.is_some())
            && let Err(error) = self
                .sweep_lingering_prior_generation_pods(sandbox.id, claim.row.generation)
                .await
        {
            if claim.created && execution_pod_create_in_flight(claim.row.state) {
                let _ = self
                    .store
                    .abandon_created_unmaterialized_create_claim(sandbox.id, &claim)
                    .await?;
            }
            return Err(error);
        }

        let retain_att = if activation_attempt.is_some() || restore_lease_token.is_some() {
            claim.row.activation_attempt_id
        } else {
            None
        };
        let materialization_own = (restore_lease_token, retain_att);
        let Some(claim_updated_at) = self
            .store
            .claim_active_execution_pod_materialization_owned(
                sandbox.id,
                claim.row.generation,
                claim_lifecycle,
                materialization_own,
            )
            .await?
        else {
            tracing::debug!(
                sandbox_id = %sandbox.id,
                pod_name = %claim.row.pod_name,
                generation = claim.row.generation,
                "skipping Kubernetes sandbox pod create for replaced execution generation"
            );
            return materialization_ownership_lost(
                (sandbox.id, &claim.row.pod_name),
                runtime_upgrade.as_ref(),
                restore_lease_token,
            );
        };
        claim.row.updated_at = claim_updated_at;

        // From the POST on, the apiserver may commit the pod even if this
        // future is cancelled, so a drop lets the member lapse instead.
        let mut live = live;
        mark_pod_materialization();
        mark_pod_may_exist(&mut live);
        witness.unsent_fresh_pod = None;
        let pod_result = create_sandbox_pod(
            &self.k8s,
            self.sandbox_pod_request(&sandbox, &claim.row, pod_inputs, pod_create_context),
        )
        .await
        .map(|pod| (Arc::new(pod), true));
        let (pod, created) = match pod_result {
            Ok(found) => found,
            Err(err) if matches!(&err, kube::Error::Api(resp) if resp.code == 409) => {
                let execution = &claim.row;
                let pod_name = execution.pod_name.clone();
                // Reflector may not have observed the conflicting pod yet —
                // fall back to a direct kube apiserver GET so this rare
                // recovery path always sees authoritative state.
                let existing = match fetch_sandbox_pod_uncached(&self.k8s, &pod_name).await {
                    Ok(Some(existing)) => existing,
                    Ok(None) => {
                        return Err(SubstrateError::Failed {
                            message: format!(
                                "sandbox pod create conflicted but pod {pod_name} could not be loaded"
                            ),
                        });
                    }
                    Err(query_error) => {
                        // The conflicting pod may be live: keep its count.
                        keep_live(live);
                        return Err(SubstrateError::restore_in_flight(format!(
                            "sandbox pod create conflicted, but Kubernetes could not confirm pod \
                             {pod_name}: {query_error}"
                        )));
                    }
                };
                // This create didn't commit, so only the pod found in its
                // place may carry an upgrade, including another operation kept
                // on a restoring sandbox. Decided before the cleanup, which
                // can fail with that pod still there.
                witness.state = if existing.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
                {
                    UpgradePod::MayRun
                } else {
                    UpgradePod::Absent
                };
                // A pod exists: a cleanup that fails may leave it live.
                match self
                    .cleanup_stale_existing_pod_after_create_error(
                        (&sandbox, &claim),
                        materialization_own,
                        &existing,
                        suspend_restore_storage_uri,
                        (runtime_upgrade.as_ref(), runtime_upgrade_kept),
                        witness,
                    )
                    .await
                {
                    // The cleanup removed the pod in the way and may have
                    // retired the execution, so no pod at the name is this
                    // materialization's to wait on: answer retryably.
                    Ok(true) => {
                        if runtime_upgrade.is_some() || restore_lease_token.is_some() {
                            keep_live(live);
                        }
                        return materialization_ownership_lost(
                            (sandbox.id, &claim.row.pod_name),
                            runtime_upgrade.as_ref(),
                            restore_lease_token,
                        );
                    }
                    Ok(false) => {}
                    Err(error) => {
                        keep_live(live);
                        return Err(error);
                    }
                }
                (existing, false)
            }
            Err(err) => {
                let create_error = format!("failed to create sandbox pod: {err}");
                match fetch_sandbox_pod_uncached(&self.k8s, &claim.row.pod_name).await {
                    Ok(Some(existing)) => {
                        if existing.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) {
                            witness.state = UpgradePod::MayRun;
                        }
                        // This create's outcome is unknown: it may still
                        // commit after the cleanup below removes the pod at the
                        // name, so its upgrade may still run.
                        // A pod exists: a cleanup that fails may leave it live.
                        match self
                            .cleanup_stale_existing_pod_after_create_error(
                                (&sandbox, &claim),
                                materialization_own,
                                &existing,
                                suspend_restore_storage_uri,
                                (runtime_upgrade.as_ref(), runtime_upgrade_kept),
                                witness,
                            )
                            .await
                        {
                            // With the pod in its way gone, nothing at the name
                            // shows whether the create commits, so the caller
                            // can't wait on its upgrade: it answers retryably,
                            // and a retry reads what landed.
                            Ok(true) => {
                                if let Some(upgrade) = runtime_upgrade.as_ref() {
                                    keep_live(live);
                                    return Err(SubstrateError::Unavailable {
                                        message: format!(
                                            "{create_error}; the pod in its place at {} is gone, \
                                         but a create carrying runtime upgrade {} may still \
                                         land; retry",
                                            claim.row.pod_name, upgrade.operation_id
                                        ),
                                    });
                                }
                                if restore_lease_token.is_some() {
                                    keep_live(live);
                                }
                                return materialization_ownership_lost(
                                    (sandbox.id, &claim.row.pod_name),
                                    None,
                                    restore_lease_token,
                                );
                            }
                            Ok(false) => {}
                            Err(error) => {
                                keep_live(live);
                                return Err(error);
                            }
                        }
                        (existing, false)
                    }
                    // A create carrying a runtime upgrade whose answer was
                    // lost may still commit after this read: the API server
                    // can still be processing the request a transport error
                    // cut off. So no pod here proves nothing for it. The
                    // claim and the pod's chance of running stay, as for an
                    // unsettled upgrade, until the lease ends; a retry then
                    // hydrates the pod if it landed or creates it. A create
                    // the API server refused can't land, so it fails clean
                    // below, as one without an upgrade does.
                    Ok(None)
                        if runtime_upgrade.is_some()
                            && !super::super::create_rejected_by_api_server(&err) =>
                    {
                        return Err(SubstrateError::Unavailable {
                            message: format!(
                                "{create_error}; pod {} isn't there yet, but a create carrying \
                                 a runtime upgrade may still land; retry",
                                claim.row.pod_name
                            ),
                        });
                    }
                    Ok(None) => {
                        // Confirmed absent, or refused outright: no pod of
                        // this create runs.
                        witness.state = UpgradePod::Absent;
                        let _ = self
                            .store
                            .abandon_created_unmaterialized_create_claim(sandbox.id, &claim)
                            .await?;
                        return Err(SubstrateError::Failed {
                            message: create_error,
                        });
                    }
                    Err(query_error) => {
                        let message = format!(
                            "{create_error}; could not verify whether Kubernetes committed it: \
                             {query_error}"
                        );
                        // A failed create followed by a failed authoritative
                        // read is not a terminal failure: the apiserver may
                        // have committed the Pod before returning the error.
                        // Preserve started-recovery ownership so its failure
                        // publisher cannot roll the sandbox back while that
                        // Pod may be live, and keep its live-cap count.
                        keep_live(live);
                        return Err(SubstrateError::restore_in_flight(message));
                    }
                }
            }
        };

        // A pod exists now, created here or found after a create error the
        // apiserver may still have committed: the member only has to cover
        // the watch delay before the reflectors show it. A path that returned
        // above before the create was sent dropped the reservation and
        // released it. Every path after it lapses, since the reservation was
        // marked before the POST: one that may have left a pod needs that,
        // and one the apiserver confirmed left none over-counts for a TTL.
        keep_live(live);
        let pod_ip = assigned_pod_ip(&pod)?.map(|ip| ip.to_string());
        match self
            .store
            .persist_materialized_pod_metadata_owned(
                sandbox.id,
                (claim.row.generation, claim_updated_at),
                claim_lifecycle,
                materialization_own,
                (pod.uid(), pod_ip.as_deref(), pod.client_id().as_ref()),
            )
            .await
        {
            Ok(Some(_)) => {}
            Ok(None) => {
                // Deleted even when the pod carries a runtime upgrade, the one
                // failure after an upgrade's create that removes its pod and
                // tracking. No write landed: the execution was retired or
                // replaced, or the sandbox left the lifecycle this
                // materialization claimed, so the pod belongs to no execution
                // it could run, and the node's settle rolls back a boot the
                // delete interrupts.
                if created {
                    tracing::info!(
                        sandbox_id = %sandbox.id,
                        pod_name = %claim.row.pod_name,
                        generation = claim.row.generation,
                        "deleting Kubernetes sandbox pod created after materialization ownership was revoked"
                    );
                    let r = &claim.row;
                    let k = (sandbox.id, r.pod_name.as_str(), r.generation);
                    let a = (
                        (k, Some(claim_lifecycle)),
                        &*pod,
                        claim_updated_at,
                        materialization_own,
                    );
                    self.del_revoked_pod(a).await?;
                }
                // The caller would otherwise wait on this pod's upgrade, which
                // no pod at the name runs now and no execution of this
                // materialization owns, until its readiness deadline. Answer
                // retryably instead; the activation that owns the execution
                // drives it.
                return materialization_ownership_lost(
                    (sandbox.id, &claim.row.pod_name),
                    runtime_upgrade.as_ref(),
                    restore_lease_token,
                );
            }
            Err(error) => {
                // A created pod carrying a runtime upgrade may already be
                // booting it or rolling it back, and this attempt still owns
                // its execution (unlike the revoked case above): deleting it
                // would interrupt that and lose the execution a retry
                // replays. Keep both; a retry hydrates the pod's metadata and
                // reads the outcome.
                if !created || runtime_upgrade.is_some() {
                    return Err(SubstrateError::restore_in_flight(format!(
                        "{error}; existing Kubernetes pod {} may still be live because its \
                         materialization metadata was not persisted",
                        claim.row.pod_name
                    )));
                }
                let inf = SubstrateError::restore_in_flight;
                match self.live_pod_tracked(sandbox.id, pod.uid()).await {
                    Ok(true) => return Ok(()),
                    Err(se) => return Err(inf(format!("{error}; {se}"))),
                    Ok(false) => {}
                }
                let Some(pod_uid) = pod.uid() else {
                    return Err(SubstrateError::restore_in_flight(format!(
                        "{error}; created Kubernetes pod {} had no UID, so its absence could not \
                         be confirmed",
                        claim.row.pod_name
                    )));
                };
                let pod_uid = PodUid::parse(pod_uid).map_err(|uid_error| {
                    SubstrateError::restore_in_flight(format!(
                        "{error}; created Kubernetes pod {} had an invalid UID, so its absence \
                         could not be confirmed: {uid_error}",
                        claim.row.pod_name
                    ))
                })?;
                match self
                    .k8s_blocking_delete_sandbox_pod_for_operation(
                        &claim.row.pod_name,
                        "materialization_persistence_failure",
                        Some((pod_uid.as_str(), None)),
                    )
                    .await
                {
                    Ok(K8sBlockingDeleteOutcome::Deleted | K8sBlockingDeleteOutcome::NotFound) => {
                        return Err(error);
                    }
                    Ok(delete_outcome) => {
                        tracing::warn!(
                            sandbox_id = %sandbox.id,
                            pod_name = %claim.row.pod_name,
                            generation = claim.row.generation,
                            delete_outcome = delete_outcome.as_str(),
                            "Kubernetes sandbox pod absence remained unconfirmed after materialization persistence failed"
                        );
                    }
                    Err(delete_error) => {
                        tracing::warn!(
                            sandbox_id = %sandbox.id,
                            pod_name = %claim.row.pod_name,
                            generation = claim.row.generation,
                            error = %delete_error,
                            "failed to confirm Kubernetes sandbox pod deletion after materialization persistence failed"
                        );
                    }
                }
                return Err(SubstrateError::restore_in_flight(format!(
                    "{error}; Kubernetes pod {} deletion was not confirmed",
                    claim.row.pod_name
                )));
            }
        }

        // Only `Ok(Some(_))` reaches here — materialization is committed and we
        // own the generation. `Ok(None)` / `Err` returned above.
        use crate::metrics::sandbox::restore::{RestorePlacement, SourcePin};
        let mut placement_pod = pod;
        let mut placement_sample = placement_sample;

        // In-request source-pinned restore fallback.
        //
        // The required source-node pin (behind `restore_source_node_hard_pin`)
        // can leave the pod `Unschedulable` when the source is full, gone, or
        // disk-pressured. Observe the scheduler's first decision synchronously
        // and, if the source cannot take it, delete the pod and re-drive
        // cross-node in this same request.
        //
        // This needs no durable marker and no reconciler: an `Unschedulable`
        // pod is inert — never bound, no `nodeName`, no IP, no VM, no network
        // slot — so deleting it can never orphan a running workload, and a
        // crash before the re-drive commits simply replays pin -> watch ->
        // re-drive on the next attempt (the pin is re-derived from the same
        // inputs). Because the decision is re-made per attempt, a client retry
        // never races a half-torn-down pin the way an async reconciler would.
        //
        // Gate on the placement sample the classifier already produced: a
        // `RequiredAffinity` pin is exactly the source-pinned-portable case,
        // so the watch trigger, the rendered pod spec, and the emitted metric
        // all derive from `restore_placement_sample` and cannot drift apart.
        let rendered_required_source_pin = matches!(
            placement_sample.map(|sample| sample.pin),
            Some(SourcePin::RequiredAffinity)
        );
        if created && rendered_required_source_pin {
            match Box::pin(
                self.await_scheduling_outcome(&claim.row.pod_name, SCHEDULING_WATCH_BUDGET),
            )
            .await?
            {
                // Every listed node (bare pin: the source; shortlist: source +
                // fallbacks) failed filtering — tear down and re-drive
                // cross-node. Boxed so this already-large async fn's stack
                // frame embeds only a pointer; the re-drive re-verifies the pod
                // with an authoritative GET before any teardown.
                Some(SchedulingOutcome::Unschedulable) => {
                    witness.unsent_fresh_pod = None;
                    let src = (
                        suspend_restore_source_node,
                        placement_pod.uid(),
                        suspend_restore_storage_uri,
                    );
                    let who = (
                        restore_lease_token,
                        pod_client.as_ref(),
                        runtime_upgrade.as_ref(),
                    );
                    let mut redrive_upgrade_absent = false;
                    let redrive_outcome =
                        Box::pin(self.redrive_unschedulable_restore_cross_node_with_absence(
                            crate::metrics::sandbox::restore::RedrivePath::FreshCreate,
                            &sandbox,
                            &claim,
                            claim_lifecycle,
                            src,
                            who,
                            Some(&mut redrive_upgrade_absent),
                        ))
                        .await;
                    let redrive_outcome = match redrive_outcome {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            if redrive_upgrade_absent && !runtime_upgrade_kept {
                                witness.state = UpgradePod::Absent;
                            }
                            return Err(error);
                        }
                    };
                    match redrive_outcome {
                        RedriveOutcome::Redriven(cross_node_pod) => {
                            // Preserve `local_snapshot_present` (the source
                            // still held local bytes) so the metric
                            // distinguishes "cross-node because the source
                            // rejected it" from "cross-node because no source
                            // was known".
                            if let Some(sample) = placement_sample.as_mut() {
                                sample.placement = RestorePlacement::CrossNode;
                                sample.pin = SourcePin::None;
                            }
                            placement_pod = cross_node_pod;
                        }
                        // Nothing torn down. A retained cross-node successor
                        // (installed by a concurrent re-drive) must still be
                        // recorded as cross-node — this request created the
                        // pinned pod, so it is the one that emits below. A
                        // retained bound-on-source pod keeps the same-node
                        // sample.
                        RedriveOutcome::PodRetained { pod, cross_node } => {
                            if cross_node && let Some(sample) = placement_sample.as_mut() {
                                sample.placement = RestorePlacement::CrossNode;
                                sample.pin = SourcePin::None;
                            }
                            placement_pod = pod;
                        }
                        // Materialization ownership was lost mid-flight; the
                        // winner drives.
                        RedriveOutcome::OwnershipLost => {
                            return materialization_ownership_lost(
                                (sandbox.id, &claim.row.pod_name),
                                runtime_upgrade.as_ref(),
                                restore_lease_token,
                            );
                        }
                    }
                }
                // Bound: record the actual landing. Under the shortlist the
                // scheduler may place the pod on a fallback in the same pass
                // (source infeasible but a listed node fit) — that is a
                // cross-node landing even though the pin/preference targeted
                // the source. `pin` stays `RequiredAffinity`: cross_node +
                // required_affinity is exactly the "shortlist fallback"
                // signature.
                Some(SchedulingOutcome::Scheduled { node_name }) => {
                    if Some(node_name.as_str()) != suspend_restore_source_node
                        && let Some(sample) = placement_sample.as_mut()
                    {
                        sample.placement = RestorePlacement::CrossNode;
                    }
                }
                // Undecided after the budget: proceed to the readiness wait —
                // only an explicit Unschedulable verdict justifies teardown.
                // But the landing node is unknown, and the pod may still bind
                // to a shortlist fallback. Recording the rendered `same_node`
                // sample would mis-count exactly the cross-node placements this
                // metric measures; the request can't block on a later bind
                // (latency budget), so emit an explicit `unknown` placement the
                // rollout share query excludes. `pin` stays `RequiredAffinity`.
                None => {
                    if let Some(sample) = placement_sample.as_mut() {
                        sample.placement = RestorePlacement::Unknown;
                    }
                }
            }
        }

        // Record the placement decision exactly once — only for a freshly
        // created restore pod (the 409 "found existing" arm sets
        // `created = false`) whose materialization ownership was just confirmed,
        // and after any in-request cross-node re-drive so the metric reflects
        // the actual landing site.
        if created && let Some(sample) = placement_sample {
            crate::metrics::sandbox::restore::placement_directed(sample);
        }

        let (g, u) = (claim.row.generation, placement_pod.uid());
        let exp = u.map(|u| {
            super::super::store::ExpectedExecutionPod(
                g,
                super::super::store::ExpectedPodFence(Some(u), None),
                Some(u),
            )
        });
        let _ = self
            .remember_fenced_pod_node_placement(
                sandbox.id,
                &placement_pod,
                exp,
                PlacementRetryDisposition::RetryConverges,
            )
            .await?;
        Ok(())
    }
}
