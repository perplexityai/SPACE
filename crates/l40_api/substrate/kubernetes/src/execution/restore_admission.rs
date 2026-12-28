//! Restore admission: the live-cap decision and pre-checks a restore claim
//! runs before its charge, and the best-effort release of a claim whose
//! restore failed or whose charge was refused.

use super::*;

impl KubernetesSubstrate {
    /// Decide a lease winner's live cap (`CapPolicy::ReserveAtClaim`, RFC
    /// Decision 6). A fresh claim from `suspended` gives the sandbox a new
    /// runtime for certain, so it reserves before its charge and becomes
    /// `Reserved`. (`FreshFromStopped` is evacuation-only, whose charge is
    /// uncapped, so it never reaches this arm with `ReserveAtClaim`.) A
    /// takeover of a lapsed `restoring` lease can reuse the pod an earlier
    /// attempt built, so it becomes `Check` and is decided where a pod would be
    /// created. Any other policy passes through.
    pub(super) async fn decide_restore_claim_cap(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
        claim: RestoreClaim,
    ) -> Result<
        (
            RecoveryCharge,
            Option<pplx_space_substrate::client_live_cap::LiveReservation>,
        ),
        SubstrateError,
    > {
        if charge.cap() != CapPolicy::ReserveAtClaim {
            return Ok((charge.clone(), None));
        }
        match claim {
            RestoreClaim::FreshFromSuspended { .. } | RestoreClaim::FreshFromStopped => {
                let record = self.unresolved_record(charge, sandbox_id).await?;
                let live = charge.reserve_live_cap(sandbox_id, record.as_ref()).await?;
                Ok((charge.with_cap(CapPolicy::Reserved), live))
            }
            RestoreClaim::RedroveRestoring { .. } => {
                let checked = charge.with_cap(CapPolicy::Check);
                self.precheck_live_cap_before_takeover_charge(&checked, sandbox_id)
                    .await?;
                Ok((checked, None))
            }
        }
    }

    /// The sandbox's record, for a charge that didn't resolve its client at
    /// entry; every lease-claiming caller resolved it, so this reads nothing
    /// for them.
    async fn unresolved_record(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
    ) -> Result<Option<pplx_space_accounts::ClientId>, SubstrateError> {
        Ok(match charge.attribution().key() {
            KeyResolution::Unresolved => {
                self.store
                    .require_sandbox(sandbox_id)
                    .await?
                    .activating_client_id
            }
            KeyResolution::Resolved(_) => None,
        })
    }

    /// Before a lease takeover's charge: the takeover's cap is decided where
    /// a pod would be created (`Check`), after its token is spent. When no
    /// reusable pod is visible, a read-only pre-check refuses a client at its
    /// cap first, so each retry of a takeover doesn't spend a token only to
    /// be refused. A refusal here is a refused charge: the caller releases
    /// the claim.
    pub(crate) async fn precheck_live_cap_before_takeover_charge(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        // With no cap configured, skip the pod-store scan and the record
        // read: they only feed the check.
        if charge.state() != ChargeState::Enforce
            || charge.cap() != CapPolicy::Check
            || !charge.live_cap_configured()
            || self.sandbox_has_reusable_pod(sandbox_id)
        {
            return Ok(());
        }
        let record = self.unresolved_record(charge, sandbox_id).await?;
        charge.precheck_live_cap(sandbox_id, record.as_ref()).await
    }

    /// Before a deferred cold charge that runs ahead of
    /// `ensure_pod_exists`'s decision: when the reflector shows no reusable
    /// pod for the sandbox, a read-only pre-check of the live cap refuses a
    /// client at its cap before it spends a cluster token on every retry. A
    /// reusable pod is reused, so the pre-check is skipped and a running
    /// sandbox is never refused.
    pub(crate) async fn precheck_live_cap_before_cold_charge(
        &self,
        charge: &RecoveryCharge,
        sandbox: &Sandbox,
    ) -> Result<(), SubstrateError> {
        if charge.state() != ChargeState::Enforce
            || !matches!(charge.cap(), CapPolicy::Check | CapPolicy::ReserveAtClaim)
            || !charge.live_cap_configured()
            || self.sandbox_has_reusable_pod(sandbox.id)
        {
            return Ok(());
        }
        charge
            .precheck_live_cap(sandbox.id, sandbox.activating_client_id.as_ref())
            .await
    }

    /// Refuse a user restore that would win a fresh claim from `suspended`
    /// only to have its charge shed, before it writes that claim.
    ///
    /// A shed restore otherwise claims the row (`suspended -> restoring` under
    /// a new lease, clearing any evacuation marker) and then reverts it in a
    /// second transaction, so every retry of a client the cluster limiter is
    /// shedding costs two row-locking write transactions. This peeks at the
    /// bucket and, only when it would shed, reads the claim's guards; it
    /// writes nothing to the database.
    ///
    /// Refuses only a row the claim would take fresh from `suspended`, read
    /// after the peek, so a request that finds a restore in flight or already
    /// done when it would be refused still joins it. Any other row goes on to
    /// the claim unchanged: a live lease is joined, a lapsed one is taken
    /// over, and refusals that come from the claim (an implicit-wake policy,
    /// a dropped memory, a drain's re-placement) keep their own errors. The
    /// client's live cap is pre-checked first when the claim would decide it,
    /// so a client at its cap still gets the live-cap refusal it would have
    /// had, ahead of the cluster's. Every read fails open to the claim, whose
    /// charge after it stays the backstop for a claim the peek admitted.
    pub(crate) async fn precheck_fresh_restore_admission(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
        implicit_wake_activity: Option<pplx_space_substrate::ExecutionActivityKind>,
    ) -> Result<(), SubstrateError> {
        let Some(refusal) = charge.precheck_restore_claim().await else {
            return Ok(());
        };
        match self
            .store
            .user_restore_claimable_from_suspended(sandbox_id, implicit_wake_activity)
            .await
        {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(error) => {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    error = %error,
                    "restore admission pre-check could not read claimability; deferring to the claim"
                );
                return Ok(());
            }
        }
        if charge.cap() == CapPolicy::ReserveAtClaim && charge.live_cap_configured() {
            let record = self.unresolved_record(charge, sandbox_id).await?;
            charge
                .precheck_live_cap(sandbox_id, record.as_ref())
                .await?;
        }
        Err(refusal.refuse())
    }

    /// Whether the reflector holds a pod for `sandbox_id`, labeled or not,
    /// that this activation can reuse: not being deleted, and either ready or
    /// still `Pending` (starting) without the scheduler having marked it
    /// Unschedulable. A pod left on a lost node keeps its `Running` phase but
    /// stops reading as ready once the node does, and an unschedulable pinned
    /// restore pod is about to be replaced by a re-drive, so neither skips the
    /// pre-check for the replacement it's about to need.
    fn sandbox_has_reusable_pod(&self, sandbox_id: SandboxId) -> bool {
        let sandbox_id = sandbox_id.to_string();
        self.pod_store
            .find(|pod| {
                (pod.is_ready()
                    || (pod.phase() == Some("Pending") && pod.unschedulable_message().is_none()))
                    && !pod.is_deleting()
                    && !pod.is_terminal()
                    && pod.annotation_or_label(super::sandbox_pod_view::SandboxPodKey::SandboxId)
                        == Some(sandbox_id.as_str())
            })
            .is_some()
    }

    /// Best-effort rollback of a failed fresh restore claim to `suspended`
    /// (see [`K8sStore::revert_restore_claim_to_suspended`]). When the
    /// rollback retired the claim's execution, its pod is deleted here too.
    /// That delete is best-effort: a pod it misses belongs to no active
    /// execution, so the orphaned-restore-pod GC and the next restore's
    /// lingering-pod sweep both reap it.
    pub(crate) async fn revert_failed_restore_claim(
        &self,
        sandbox_id: SandboxId,
        restore_claim: RestoreClaim,
        activation_attempt: Option<(SandboxActivationAttemptId, i64)>,
    ) {
        let outcome = match self
            .store
            .revert_restore_claim_to_suspended(
                sandbox_id,
                restore_claim.restore_lease_token(),
                activation_attempt,
                self.k8s.abandoned_restore_retirement,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    error = %err,
                    "failed to restore suspended lifecycle after Kubernetes restore failure"
                );
                return;
            }
        };
        crate::metrics::sandbox::restore::claim_reverted(outcome.metric_outcome());
        match outcome {
            RestoreClaimRevert::ExecutionRetired { pod_name } => {
                // A retired generation is never reused, so the name can't
                // belong to a successor.
                if let Err(err) = self.delete_tracked_pods(vec![pod_name]).await {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        error = %err,
                        "failed to delete the pod of an abandoned restore; it has no active \
                         execution, so orphan GC or the next restore removes it"
                    );
                }
            }
            RestoreClaimRevert::ExecutionLeftActive => tracing::warn!(
                sandbox_id = %sandbox_id,
                "reverted a failed restore with an execution still active: either restore \
                 selection isn't proven to choose a durable pre-restore source, or the claim \
                 reused that execution rather than creating it"
            ),
            RestoreClaimRevert::LifecycleOnly | RestoreClaimRevert::NotReverted => {}
        }
    }

    /// Best-effort release of a restore claim whose deferred admission
    /// charge was rejected: a fresh suspended claim rolls back to
    /// `suspended`; a redrive keeps the row `restoring` and only frees the
    /// lease so another caller can claim it.
    pub(super) async fn release_rejected_restore_claim(
        &self,
        sandbox_id: SandboxId,
        restore_claim: RestoreClaim,
    ) {
        let result = match restore_claim {
            RestoreClaim::FreshFromSuspended { .. } => {
                return self
                    .revert_failed_restore_claim(sandbox_id, restore_claim, None)
                    .await;
            }
            RestoreClaim::RedroveRestoring {
                restore_lease_token: Some(token),
            } => {
                self.store
                    .release_user_restore_lease(sandbox_id, token)
                    .await
            }
            // Unreachable as written: only the evacuation claim produces this
            // variant, and evacuation restores are exempt,
            // so no deferred charge can reject one. If it ever is, leaving
            // the row `restoring` is the release, for the reason
            // `RestoreClaim::FreshFromStopped` gives.
            RestoreClaim::FreshFromStopped
            | RestoreClaim::RedroveRestoring {
                restore_lease_token: None,
            } => Ok(()),
        };
        if let Err(error) = result {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                error = %error,
                "failed to release restore claim after admission rejection"
            );
        }
    }
}
