//! Warm-pool claim, admitted-claim lookup, and pooled execution preparation.

use super::pooled::{AdmittedPoolPodPlacement, PooledPodEnvironment};
use super::*;
use crate::pod_ops::PooledClaimPodObservation;
use crate::pod_policy_ref::{PodNetworkPolicy, PodNetworkPolicyInputs};

impl KubernetesSubstrate {
    pub(super) async fn execute_claim_pooled_execution(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
    ) -> Result<PooledExecutionClaimAttempt, ControllerError> {
        // A pooled pod is built for no org and therefore carries no node-group
        // boundary — and adoption applies the per-sandbox setup to that
        // already-running pod over gRPC, so no second pod build ever renders
        // one. Nothing downstream re-checks placement either: a successful
        // adoption returns before `create_execution`, where the create path's
        // own resolver lives. So the claim itself has to decide, and the
        // decision is about the **node the slot is already on**, because that
        // node is where the sandbox will run.
        //
        // Resolved lazily, inside the loop and memoized: a template with no
        // warm pool at all never reaches a claim, and paying a catalog read on
        // every pool-eligible create to answer a question that cannot arise
        // would tax the common path for the rare one.
        //
        // Every refusal below picks one of two ways to give the slot up, and
        // the choice is a policy knob with a real cost on each side:
        //
        // * `release` returns the slot to the pool with `ready_at` untouched.
        //   The pool keeps its capacity — but the claim orders by `ready_at
        //   ASC`, so a slot released for a reason that will still hold next
        //   time is handed straight back to the next create, forever. That is
        //   a tarpit: the pool's hit rate sits at zero with every pod healthy.
        // * `invalidate` takes the slot out of the pool for the reconciler to
        //   replace. It ends the tarpit — but it destroys a warm pod, and if
        //   the reason was momentary the pool pays a create to rebuild what it
        //   already had.
        //
        // So the rule is: release when the refusal is about *this create* and
        // the slot is still good for the next one; invalidate when the refusal
        // is evidence about *the slot*. Each arm says which side it is on.
        //
        // One arm is neither, and is the deliberate exception: `Unknown` is
        // about our *ability to read* the node, which says nothing about either
        // the create or the slot. It releases, because the common cause is a
        // node cache still filling on a freshly rolled replica — invalidating
        // there would destroy warm pods on every deploy, per replica. The cost
        // is that a permanently unreadable node (a reflector task that panicked
        // and left a readable stale store) re-offers the same slot to every
        // create. That is a pre-existing reflector-lifecycle gap rather than a
        // reason to invert this knob, and `nodes_ready()` cannot bound it
        // because `ReflectorReady::transition_to` is a one-way latch that keeps
        // reporting ready after the writer drops.
        let mut claim_guard =
            pool::PoolClaimCancelGuard::new(self.store.pool().clone(), self.task_tracker.clone());
        let result: Result<PooledExecutionClaimAttempt, ControllerError> = async {
            let mut placement: Option<ResolvedPlacement> = None;
            let mut attempted_pool_shape = None;
            let mut spent_reflector_wait = false;
            let egress_forward_rules = request
                .network_policy_override
                .unwrap_or(request.template_network_policy)
                .has_egress_forward_rules();
            for attempt in 1..=MAX_STALE_POOL_CLAIMS_PER_REQUEST {
                // The adopted Pod keeps the node it is on, so a policy with
                // egress forward rules claims only slots on nodes that publish
                // the label when the attempt starts.
                let slot_nodes = self.pool_claim_slot_nodes(egress_forward_rules);
                let claim_attempt = pool::claim_pooled_execution(
                    self.store.pool(),
                    request,
                    &self.k8s.sandbox_namespace,
                    self.boots_template_twins(),
                    slot_nodes.as_deref(),
                )
                .await?;
                attempted_pool_shape = claim_attempt.pool_shape;
                let Some(claim) = claim_attempt.claim else {
                    return Ok(claim_attempt);
                };
                claim_guard.track_active(&claim);

                let claim_reflector_wait = if spent_reflector_wait {
                    Duration::ZERO
                } else {
                    self.budgets.reflector_wait
                };
                let mut waited_for_reflector = false;
                let pod = match self
                    .read_pooled_claim_pod_with_wait(
                        &claim,
                        claim_reflector_wait,
                        &mut waited_for_reflector,
                        "failed to validate claimed Kubernetes warm-pool pod",
                    )
                    .await
                {
                    Ok(PooledClaimPodObservation::Observed(pod)) => {
                        spent_reflector_wait |= waited_for_reflector;
                        pod
                    }
                    Ok(PooledClaimPodObservation::ReflectorLagging) => {
                        spent_reflector_wait |= waited_for_reflector;
                        tracing::info!(
                            claim_id = %claim.claim_id,
                            sandbox_id = %claim.sandbox_id,
                            pod_name = %claim.pod_name,
                            attempt,
                            "reflector still shows claimed Kubernetes warm-pool pod pre-Running; holding claim to try later pool candidates before releasing"
                        );
                        claim_guard.defer_active_as_lagging();
                        continue;
                    }
                    Err(error) => {
                        claim_guard.release_active().await?;
                        tracing::warn!(
                            claim_id = %claim.claim_id,
                            sandbox_id = %claim.sandbox_id,
                            pod_name = %claim.pod_name,
                            attempt,
                            %error,
                            "failed to validate claimed Kubernetes warm-pool pod; released claim and falling back"
                        );
                        return Ok(PooledExecutionClaimAttempt::missed(
                            claim_attempt.pool_shape,
                        ));
                    }
                };
                // Usability first, and this order matters. A pod that is gone,
                // replaced, or finished makes every node question unanswerable —
                // and it is the *stale claim* path, so the slot is invalidated and
                // can never be handed to another caller. Asking the candidate set
                // first would let an unreadable node turn a dead pod's slot into a
                // `release`, which puts it back at the front of the queue for every
                // create that follows.
                if !pooled_claim_pod_is_usable(&claim, pod.as_deref()) {
                    tracing::warn!(
                        claim_id = %claim.claim_id,
                        sandbox_id = %claim.sandbox_id,
                        pod_name = %claim.pod_name,
                        attempt,
                        "invalidating stale Kubernetes warm-pool claim"
                    );
                    claim_guard.invalidate_active(&claim).await?;
                    continue;
                }
                // The environment gate, on, admits only a pod whose worker booted
                // the work's environment, on a node that publishes it. A refused
                // slot leaves the pool, so the reconciler replaces it with a pod
                // that requires both, and the create tries the next slot or boots
                // cold.
                match self
                    .pooled_pod_environment(request.template, &claim, pod.as_deref())
                    .await
                {
                    Ok(PooledPodEnvironment::Admitted) => {}
                    Ok(
                        refused
                        @ (PooledPodEnvironment::NotPublished | PooledPodEnvironment::NotBooted),
                    ) => {
                        tracing::info!(
                            claim_id = %claim.claim_id,
                            sandbox_id = %claim.sandbox_id,
                            pod_name = %claim.pod_name,
                            attempt,
                            ?refused,
                            "invalidating a warm-pool slot whose pod can't run the work's environment"
                        );
                        claim_guard.invalidate_active(&claim).await?;
                        continue;
                    }
                    // Nothing shows the slot is unusable, so it goes back, as for
                    // a node group the cache can't answer.
                    unknown => {
                        claim_guard.release_active().await?;
                        match unknown {
                            Err(error) => tracing::warn!(
                                claim_id = %claim.claim_id,
                                pod_name = %claim.pod_name,
                                attempt,
                                %error,
                                "failed to read the warm-pool pod's environment; released claim \
                                 and falling back"
                            ),
                            Ok(_) => tracing::info!(
                                claim_id = %claim.claim_id,
                                pod_name = %claim.pod_name,
                                attempt,
                                "could not read the claimed warm pod's node; released the claim \
                                 and falling back"
                            ),
                        }
                        return Ok(PooledExecutionClaimAttempt::missed(
                            claim_attempt.pool_shape,
                        ));
                    }
                }

            let resolved = match placement.as_ref() {
                Some(resolved) => resolved,
                None => {
                    let resolved = self
                        .node_group_placement
                        .resolve(
                            NodeGroupResolvePath::PoolClaim,
                            PlacementSubject::Sandbox(request.actor.org_id),
                            request.template,
                        )
                        .await;
                    match resolved {
                        Ok(resolved) => placement.insert(resolved),
                        // Nothing can be shown to satisfy a boundary that
                        // cannot be computed, so this claim can't be admitted.
                        // It reports a *miss*, not an error: the cold create
                        // resolves the same candidate set on `path:create` and
                        // fails there, which is where the user-facing mapping
                        // and the operator's metric both live. Returning `Err`
                        // here instead would abort the create inside the claim
                        // step, book it as `warm_pool_claim/claim_failed`, and
                        // read to an operator as warm-pool trouble rather than
                        // a placement refusal — and it would turn a momentary
                        // catalog read failure into a failed create that a
                        // cold build would have served.
                        Err(error) => {
                            // Which disposition the rule above picks turns on
                            // the same question the dedicated-only arm asks —
                            // can a pooled pod host this template at all? —
                            // and here the caller's own error already answers
                            // it.
                            //
                            // `NoCompatibleNodeGroup` from a caller that *has*
                            // an org can only mean an org-specific template: a
                            // generic one with no compatible group reports
                            // `Unprovisioned` instead, because the `Generic`
                            // arm of the compatibility relation does not read
                            // the caller. An org-specific template is
                            // unhostable by every org-less pod, so the config
                            // is dead to every caller, its refill is suppressed
                            // for the same reason, and its slots sit on shared
                            // workers holding a private rootfs. Invalidate —
                            // that is evidence about the slot.
                            //
                            // A reaped `templates` row is not that. It is a
                            // control-plane inconsistency an operator repairs
                            // by re-creating the row, after which these slots
                            // are usable again, so release and keep the capacity.
                            // Same for a catalog blip, which is evidence about
                            // nothing.
                            let dead_config = matches!(
                                error,
                                NodeGroupPlacementResolveError::NoCompatibleNodeGroup { .. }
                            );
                            // Each standing condition is reported as a refusal
                            // of the class the *cold path* would have produced
                            // for it, so a strict `boot_mode=pool` create — the
                            // one mode with no cold path to fall through to —
                            // gets the same answer either way instead of a
                            // retry instruction it can never satisfy.
                            //
                            // `NoCompatibleNodeGroup` maps to `Conflict` there,
                            // so it is a 409 here. `TemplateAbsent` and
                            // `Invariant` map to `Failed`, so they are 500s:
                            // a reaped row is a control-plane fault an operator
                            // repairs, and answering it 409 would take the only
                            // signal of it out of 5xx alerting — while
                            // answering 503 would tell the client to retry what
                            // only an operator can fix. Only `Catalog` is
                            // genuinely momentary, and only there is the
                            // ordinary retryable miss the right answer, because
                            // a retry really can clear it.
                            let refusal = match &error {
                                NodeGroupPlacementResolveError::NoCompatibleNodeGroup {
                                    ..
                                } => Some(PooledClaimRefusal::PlacementIncompatible {
                                    message: error.to_string(),
                                }),
                                NodeGroupPlacementResolveError::TemplateAbsent { .. }
                                | NodeGroupPlacementResolveError::Invariant(_) => {
                                    Some(PooledClaimRefusal::PlacementUnresolvable {
                                        message: error.to_string(),
                                    })
                                }
                                NodeGroupPlacementResolveError::Catalog(_) => None,
                            };
                            if dead_config {
                                crate::metrics::node_group_placement::pool_claim_admission(
                                    crate::metrics::node_group_placement::PoolClaimAdmission::OrgSpecificTemplate,
                                );
                                tracing::info!(
                                    claim_id = %claim.claim_id,
                                    template = request.template,
                                    %error,
                                    "invalidating a warm-pool slot whose template no pooled \
                                     pod may host; this config drains and does not refill"
                                );
                                claim_guard.invalidate_active(&claim).await?;
                            } else {
                                crate::metrics::node_group_placement::pool_claim_admission(
                                    crate::metrics::node_group_placement::PoolClaimAdmission::Unresolved,
                                );
                                tracing::info!(
                                    claim_id = %claim.claim_id,
                                    template = request.template,
                                    %error,
                                    "declining the warm pool: this sandbox's node-group \
                                     candidate set could not be resolved; released the claim \
                                     and falling through to a cold create unless the request \
                                     pinned boot_mode=pool, which has no cold path"
                                );
                                claim_guard.release_active().await?;
                            }
                            return Ok(match refusal {
                                Some(refusal) => PooledExecutionClaimAttempt::refused(
                                    claim_attempt.pool_shape,
                                    refusal,
                                ),
                                None => {
                                    PooledExecutionClaimAttempt::missed(claim_attempt.pool_shape)
                                }
                            });
                        }
                    }
                }
            };

            match resolved.placement() {
                // Gate off, or no generic group on this cluster: the pod
                // carries no boundary and neither does the sandbox.
                //
                // The two are booked differently. With the gate off there is no
                // placement decision to record and the series stays silent.
                // Unprovisioned *is* a decision — the gate is on and the answer
                // was "nothing to enforce" — and recording it is what keeps
                // this counter a total on a cluster that reached stage 3 before
                // stage 0, where `admitted` is necessarily zero while adoption
                // works perfectly well.
                None => {
                    if matches!(resolved, ResolvedPlacement::Unprovisioned) {
                        // `Unprovisioned` means no *generic* group admits this
                        // template — not that the cluster has no groups. A
                        // dedicated group can exist without one (nothing orders
                        // `create_node_group`), and in that state this sandbox
                        // renders no boundary while some nodes belong to
                        // another org's hardware.
                        //
                        // Rendering nothing there is pre-existing behavior;
                        // a generic group must be provisioned before dedicated
                        // groups. Adopting a pod already sitting on such a node
                        // would hand this sandbox capacity
                        // reserved for another org with no check at all, since
                        // there is no candidate set here to check against.
                        //
                        // So a labeled node is disqualifying on this arm. With
                        // no generic group provisioned, a node carrying a
                        // group label belongs to a dedicated group by
                        // elimination — the only writer is the labeler and the
                        // only groups are dedicated ones — so the slot is
                        // released and the sandbox builds cold. On a genuinely
                        // unprovisioned cluster no node is labeled and nothing
                        // changes.
                        match pooled_pod_node_group(&self.k8s.caches, pod.as_deref()) {
                            PooledPodNodeGroup::Labeled(group) => {
                                crate::metrics::node_group_placement::pool_claim_admission(
                                    crate::metrics::node_group_placement::PoolClaimAdmission::UnprovisionedLabeledNode,
                                );
                                tracing::warn!(
                                    claim_id = %claim.claim_id,
                                    sandbox_id = %claim.sandbox_id,
                                    pod_name = %claim.pod_name,
                                    node_group = %group,
                                    "declining a warm-pool slot whose node belongs to a node \
                                     group while no generic group admits this template; a \
                                     dedicated group exists without a default generic one"
                                );
                                claim_guard.release_active().await?;
                                return Ok(PooledExecutionClaimAttempt::missed(
                                    claim_attempt.pool_shape,
                                ));
                            }
                            // Cannot be shown safe, so it is not adopted. This
                            // arm has no candidate set to test membership
                            // against, so an unreadable node is the one case
                            // where "adopt anyway" would rest on nothing at
                            // all — a cold reflector would hand this sandbox a
                            // pod that may be sitting on another org's
                            // dedicated hardware.
                            PooledPodNodeGroup::Unreadable => {
                                crate::metrics::node_group_placement::pool_claim_admission(
                                    crate::metrics::node_group_placement::PoolClaimAdmission::Unknown,
                                );
                                tracing::info!(
                                    claim_id = %claim.claim_id,
                                    pod_name = %claim.pod_name,
                                    "could not read the claimed warm pod's node while no generic \
                                     group admits this template; released the claim and \
                                     building cold rather than adopting unverified"
                                );
                                claim_guard.release_active().await?;
                                return Ok(PooledExecutionClaimAttempt::missed(
                                    claim_attempt.pool_shape,
                                ));
                            }
                            // Read, and in no group: the genuinely
                            // unprovisioned cluster, where there is nothing to
                            // enforce and nothing to be outside of.
                            PooledPodNodeGroup::Unlabeled => {}
                        }
                        crate::metrics::node_group_placement::pool_claim_admission(
                            crate::metrics::node_group_placement::PoolClaimAdmission::Unconstrained,
                        );
                    }
                }
                Some(placement) => {
                    // Dedicated-only set: every candidate is this caller's own
                    // hardware, and a pooled pod lands on shared capacity by
                    // construction, so no slot can satisfy *this* sandbox.
                    // Answered from the set alone, without reading a node.
                    //
                    // How to give the slot up then depends on a question the
                    // caller's set cannot answer: can the pool host this
                    // template for *anybody*? Two different states reach here.
                    //
                    // * An **org-specific** template. No org-less pod may ever
                    //   host it, so every slot under the config is dead to
                    //   every caller, and `reconcile_config`'s own org-less
                    //   resolve fails and suppresses refill. Invalidate: the
                    //   pool drains to zero, and the private rootfs those pods
                    //   pulled stops sitting on shared workers.
                    // * A **generic** template on a cluster that has a
                    //   dedicated group and no generic group. This caller owns
                    //   dedicated capacity so its set is all its own, but an
                    //   org-less resolve of the same template reports
                    //   `Unprovisioned` — `Ok`, not `Err` — so refill keeps
                    //   running and a caller without dedicated capacity adopts
                    //   these slots unconstrained. Release: invalidating would
                    //   destroy a usable pod once per create, forever, and the
                    //   reconciler would rebuild it just as fast.
                    //
                    // So ask the pool's own question directly rather than infer
                    // it. One extra catalog read, on an arm that returns.
                    if !placement.admits_shared_capacity() {
                        let poolable = self
                            .node_group_placement
                            .resolve(
                                NodeGroupResolvePath::PoolClaim,
                                PlacementSubject::WarmPool,
                                request.template,
                            )
                            .await;
                        // Three outcomes, not a bool. The refusal itself is
                        // the same in all of them — this sandbox's set is its
                        // own dedicated hardware and no pooled pod runs there,
                        // which no retry changes — but what it says about the
                        // *config*, and therefore what the slot and the caller
                        // are told, differs:
                        //
                        // Note the deliberate asymmetry with the arm above,
                        // which withholds a refusal for a `Catalog` blip alone
                        // — a reaped row and a predicate disagreement carry
                        // `PlacementUnresolvable` there. It is not an
                        // inconsistency to harmonize: up there the sandbox's own
                        // set is unknown, so a momentary read failure
                        // establishes nothing about whether a pooled pod could
                        // ever serve it; down here the set resolved and is
                        // dedicated-only, which settles that on its own
                        // whatever this second read says — so every outcome
                        // below refuses, and only the slot's fate varies.
                        //
                        // * `Ok(_)` — the pool can host this template for
                        //   somebody (an `Unprovisioned` cluster, or a generic
                        //   set this caller is simply not in). Release, so
                        //   those callers keep the slot.
                        // * `Err(NoCompatibleNodeGroup)` — org-specific
                        //   template, the one error that proves it: a generic
                        //   template with no groups at all reports
                        //   `Unprovisioned`. Nobody can adopt any slot under
                        //   this config, so invalidate.
                        // * `Err(_)` — a reaped row or a catalog blip on this
                        //   second read. It proves nothing about the config, so
                        //   release; and it must not borrow either of the other
                        //   two messages, both of which state a cluster fact as
                        //   certain. The first read succeeded, so this is the
                        //   only place that failure is newly reachable.
                        // The message is built as a base plus an optional
                        // cause, rather than three independent strings. The
                        // base is derived from the sandbox's own resolved set,
                        // so it is true in every arm; a cause is appended only
                        // where this second read actually established one. A
                        // fourth variant added later therefore falls back to
                        // saying less, not to asserting something false — which
                        // is the failure the previous shape had.
                        let base = format!(
                            "no warm-pool pod runs on capacity that sandbox template '{}' may \
                             use",
                            request.template
                        );
                        let (verdict, cause, invalidate) = match &poolable {
                            // `Unprovisioned` is the only outcome that
                            // establishes the cluster has no shared group for
                            // this template. `Placed` reaching here means a
                            // generic group appeared between the claim's two
                            // reads — the race the `caller_dedicated_only`
                            // catalog entry names — and asserting the cluster
                            // fact there would state something the second read
                            // just disproved. Same verdict, since the slot's
                            // fate is the same; no cause, because none was
                            // established for *this* create.
                            Ok(ResolvedPlacement::Unprovisioned) => (
                                crate::metrics::node_group_placement::PoolClaimAdmission::CallerDedicatedOnly,
                                Some(
                                    "this cluster has no shared node group it may use, so only \
                                     capacity dedicated to this organization is eligible",
                                ),
                                false,
                            ),
                            Ok(ResolvedPlacement::Disabled | ResolvedPlacement::Placed(_)) => (
                                crate::metrics::node_group_placement::PoolClaimAdmission::CallerDedicatedOnly,
                                None,
                                false,
                            ),
                            Err(NodeGroupPlacementResolveError::NoCompatibleNodeGroup {
                                ..
                            }) => (
                                crate::metrics::node_group_placement::PoolClaimAdmission::OrgSpecificTemplate,
                                Some(
                                    "the template may run only on node groups dedicated to its \
                                     organization",
                                ),
                                true,
                            ),
                            Err(_) => (
                                crate::metrics::node_group_placement::PoolClaimAdmission::Unresolved,
                                None,
                                false,
                            ),
                        };
                        let message = match cause {
                            Some(cause) => format!("{base}: {cause}"),
                            None => base,
                        };
                        crate::metrics::node_group_placement::pool_claim_admission(verdict);
                        if invalidate {
                            tracing::info!(
                                claim_id = %claim.claim_id,
                                template = request.template,
                                "invalidating a warm-pool slot whose template no pooled pod \
                                 may host; this config drains and does not refill"
                            );
                            claim_guard.invalidate_active(&claim).await?;
                        } else {
                            tracing::info!(
                                claim_id = %claim.claim_id,
                                template = request.template,
                                %verdict,
                                "declining the warm pool: this sandbox admits only dedicated \
                                 capacity, and nothing proves the slot is unusable by another \
                                 caller, so it goes back"
                            );
                            claim_guard.release_active().await?;
                        }
                        return Ok(PooledExecutionClaimAttempt::refused(
                            claim_attempt.pool_shape,
                            PooledClaimRefusal::PlacementIncompatible { message },
                        ));
                    }
                    match pooled_pod_node_admission(&self.k8s.caches, placement, pod.as_deref()) {
                        PooledPodAdmission::Admitted => {
                            crate::metrics::node_group_placement::pool_claim_admission(
                                crate::metrics::node_group_placement::PoolClaimAdmission::Admitted,
                            );
                        }
                        // The node's own label puts it outside the set — a
                        // group reassigned under resident slots. Take the slot
                        // *out* of the pool rather than releasing it: `release`
                        // leaves `ready_at` untouched and the claim orders by
                        // `ready_at ASC`, so releasing would hand the same slot
                        // to the next create forever and the pool's hit rate
                        // would sit at zero with every pod healthy. Invalidating
                        // lets the reconciler replace it somewhere admissible,
                        // and also stops a warm pod squatting on hardware that
                        // now belongs to one org.
                        PooledPodAdmission::OutsideSet => {
                            crate::metrics::node_group_placement::pool_claim_admission(crate::metrics::node_group_placement::PoolClaimAdmission::OutsideSet);
                            tracing::info!(
                                claim_id = %claim.claim_id,
                                sandbox_id = %claim.sandbox_id,
                                pod_name = %claim.pod_name,
                                attempt,
                                "invalidating a warm-pool slot whose node is outside this \
                                 sandbox's node-group candidate set"
                            );
                            claim_guard.invalidate_active(&claim).await?;
                            continue;
                        }
                        // The node is unlabeled: refuse this adoption, but
                        // leave the pod alone. The label is the labeler's to
                        // write and it repairs on its next tick, so the slot is
                        // usable again shortly — whereas invalidating would
                        // turn a label write into fleet-wide pool loss. The
                        // brief tarpit that a release causes here (`ready_at`
                        // is untouched, so this slot is re-picked first) is
                        // bounded by that tick, and every isolation guarantee
                        // still holds because the sandbox builds cold.
                        PooledPodAdmission::LabelAbsent => {
                            crate::metrics::node_group_placement::pool_claim_admission(
                                crate::metrics::node_group_placement::PoolClaimAdmission::LabelAbsent,
                            );
                            tracing::info!(
                                claim_id = %claim.claim_id,
                                sandbox_id = %claim.sandbox_id,
                                pod_name = %claim.pod_name,
                                attempt,
                                "declining a warm-pool slot whose node carries no node-group \
                                 label; released the claim for the labeler to repair and \
                                 falling through to a cold create"
                            );
                            claim_guard.release_active().await?;
                            return Ok(PooledExecutionClaimAttempt::missed(
                                claim_attempt.pool_shape,
                            ));
                        }
                        // Not evidence against the slot, so leave it in the
                        // pool and build cold.
                        PooledPodAdmission::Unknown => {
                            // Booked before the release, so a release failure
                            // propagates with the verdict already recorded.
                            // Every arm here does the same, which makes this
                            // counter a total of the *placement* decisions —
                            // not of claims: an unusable pod, an unreadable
                            // pod, and a gate-off adoption all pass through
                            // without a verdict, because none of them is a
                            // placement decision.
                            crate::metrics::node_group_placement::pool_claim_admission(
                                crate::metrics::node_group_placement::PoolClaimAdmission::Unknown,
                            );
                            claim_guard.release_active().await?;
                            tracing::info!(
                                claim_id = %claim.claim_id,
                                pod_name = %claim.pod_name,
                                "could not read the claimed warm pod's node group; released \
                                 the claim and falling through to a cold create unless the \
                                 request pinned boot_mode=pool, which has no cold path"
                            );
                            return Ok(PooledExecutionClaimAttempt::missed(
                                claim_attempt.pool_shape,
                            ));
                        }
                    }
                }
            }
            // The node's label is read again here, after the Pod and placement
            // reads. The slot goes back to the pool: a create without forward
            // rules can still use it, and the next attempt's node list leaves
            // it out for this one.
            let slot_node = self.slot_forward_rules_node(egress_forward_rules, pod.as_deref());
            if slot_node != SlotForwardRulesNode::Admits {
                tracing::info!(
                    claim_id = %claim.claim_id,
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    attempt,
                    ?slot_node,
                    "the claimed warm-pool pod's node isn't cached with the \
                     egress-forward-rules label; released the claim"
                );
                claim_guard.release_active().await?;
                continue;
            }
            return Ok(PooledExecutionClaimAttempt {
                claim: Some(claim),
                pool_shape: claim_attempt.pool_shape,
                refusal: None,
            });
        }

            tracing::warn!(
                limit = MAX_STALE_POOL_CLAIMS_PER_REQUEST,
                "stopped claiming Kubernetes warm-pool slots after discarding unusable candidates"
            );
            Ok(PooledExecutionClaimAttempt::missed(attempted_pool_shape))
        }
        .await;

        if let Some(release_err) = claim_guard.release_deferred_lagging().await {
            tracing::warn!(
                error = %release_err,
                "deferred reflector-lagging warm-pool claim release failed inline; leaving queued for background drop retry"
            );
        }
        if result.as_ref().is_ok_and(|attempt| attempt.claim.is_some()) {
            claim_guard.transfer_selected_to_caller();
        }
        result
    }

    pub(super) async fn execute_lookup_admitted_pooled_execution(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
        admitted: AdmittedPoolClaim,
        sandbox_id: SandboxId,
    ) -> Result<AdmittedPoolClaimLookup, ControllerError> {
        let lookup = pool::lookup_admitted_pooled_execution(
            self.store.pool(),
            request,
            admitted,
            sandbox_id,
            &self.k8s.sandbox_namespace,
        )
        .await?;
        let AdmittedPoolClaimLookup::Adoptable { claim, pool_shape } = lookup else {
            return Ok(lookup);
        };

        // The same pod and placement checks `claim_pooled_execution` makes,
        // with one difference in how a definitive usability or placement
        // refusal gives up a slot. The ordinary claim may `release` a slot
        // that is fine for another caller; this slot's reserved ID is already
        // this create's public ID, so returning it to the inventory would let
        // another create bind the same ID. Definitive refusals here invalidate
        // instead (the slot leaves the inventory, the stale-claimed sweep
        // collects its pod, and this create builds cold), while reflector lag
        // or transient apiserver/catalog read failures return `Transient` so
        // the caller retries the same claim without retiring the slot.
        let usable = match self
            .read_pooled_claim_pod(&claim, "failed to read the admitted warm-pool pod")
            .await
        {
            Ok(PooledClaimPodObservation::Observed(pod)) => {
                if !pooled_claim_pod_is_usable(&claim, pod.as_deref()) {
                    false
                } else {
                    let egress_forward_rules = request
                        .network_policy_override
                        .unwrap_or(request.template_network_policy)
                        .has_egress_forward_rules();
                    if let Some(early) = self
                        .check_admitted_forward_rules_node(
                            egress_forward_rules,
                            &claim,
                            pod.as_deref(),
                        )
                        .await?
                    {
                        return Ok(early);
                    }
                    match self
                        .admitted_pool_pod_placement_admits(request, pod.as_deref())
                        .await
                    {
                        AdmittedPoolPodPlacement::Invalidate => false,
                        AdmittedPoolPodPlacement::Transient => {
                            return Ok(AdmittedPoolClaimLookup::Transient);
                        }
                        AdmittedPoolPodPlacement::Adopt => match self
                            .pooled_pod_environment(request.template, &claim, pod.as_deref())
                            .await
                        {
                            Ok(environment) => {
                                if environment == PooledPodEnvironment::Admitted {
                                    // The node's label is read again here, after
                                    // the placement and environment awaits, so a
                                    // label withdrawn during those awaits does not
                                    // return `Adoptable`.
                                    if let Some(early) = self
                                        .check_admitted_forward_rules_node(
                                            egress_forward_rules,
                                            &claim,
                                            pod.as_deref(),
                                        )
                                        .await?
                                    {
                                        return Ok(early);
                                    }
                                    true
                                } else {
                                    false
                                }
                            }
                            Err(
                                error @ (SubstrateError::Unavailable { .. }
                                | SubstrateError::Timeout { .. }
                                | SubstrateError::LockContention { .. }),
                            ) => {
                                tracing::warn!(
                                    claim_id = %claim.claim_id,
                                    %error,
                                    "failed transiently to read the admitted warm-pool pod's environment; keeping claim for retry"
                                );
                                return Ok(AdmittedPoolClaimLookup::Transient);
                            }
                            Err(error) => {
                                tracing::warn!(
                                    claim_id = %claim.claim_id,
                                    %error,
                                    "failed to read the admitted warm-pool pod's environment; not \
                                     adopting it"
                                );
                                false
                            }
                        },
                    }
                }
            }
            Ok(PooledClaimPodObservation::ReflectorLagging) => {
                tracing::info!(
                    claim_id = %claim.claim_id,
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    "reflector still shows admitted warm-pool pod pre-Running; keeping claim for retry"
                );
                return Ok(AdmittedPoolClaimLookup::Transient);
            }
            Err(
                error @ (SubstrateError::KubeApiUnavailable { .. }
                | SubstrateError::Unavailable { .. }
                | SubstrateError::Timeout { .. }),
            ) => {
                tracing::warn!(
                    claim_id = %claim.claim_id,
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    %error,
                    "failed transiently to read the admitted warm-pool pod; keeping claim for retry"
                );
                return Ok(AdmittedPoolClaimLookup::Transient);
            }
            Err(error) => {
                tracing::warn!(
                    claim_id = %claim.claim_id,
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    %error,
                    "failed to read the admitted warm-pool pod; not adopting it"
                );
                false
            }
        };
        if !usable {
            return self.invalidate_admitted_pool_slot(&claim).await;
        }
        Ok(AdmittedPoolClaimLookup::Adoptable { claim, pool_shape })
    }

    /// Take an admitted slot this create won't adopt out of the inventory;
    /// the create builds cold under the same ID once the pool collects it.
    async fn invalidate_admitted_pool_slot(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<AdmittedPoolClaimLookup, ControllerError> {
        tracing::info!(
            claim_id = %claim.claim_id,
            sandbox_id = %claim.sandbox_id,
            pod_name = %claim.pod_name,
            "invalidating an admitted warm-pool slot this create will not adopt"
        );
        pool::invalidate_claimed_pool_slot(self.store.pool(), claim).await?;
        Ok(AdmittedPoolClaimLookup::ReleasePending)
    }

    async fn check_admitted_forward_rules_node(
        &self,
        egress_forward_rules: bool,
        claim: &PooledExecutionClaim,
        pod: Option<&SandboxPodView>,
    ) -> Result<Option<AdmittedPoolClaimLookup>, ControllerError> {
        match self.slot_forward_rules_node(egress_forward_rules, pod) {
            SlotForwardRulesNode::Admits => Ok(None),
            SlotForwardRulesNode::Unlabeled => {
                tracing::info!(
                    claim_id = %claim.claim_id,
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    "the admitted warm-pool pod's node doesn't publish the \
                     egress-forward-rules label; not adopting it"
                );
                self.invalidate_admitted_pool_slot(claim).await.map(Some)
            }
            SlotForwardRulesNode::Unknown => {
                tracing::info!(
                    claim_id = %claim.claim_id,
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    "the admitted warm-pool pod's node isn't in the Node cache; \
                     keeping claim for retry"
                );
                Ok(Some(AdmittedPoolClaimLookup::Transient))
            }
        }
    }

    /// Whether a claimed slot's `pod` runs on a node a policy with egress
    /// forward rules can run on. Without forward rules every node admits. A
    /// node the Node cache doesn't have, or a cold cache, is `Unknown`.
    fn slot_forward_rules_node(
        &self,
        egress_forward_rules: bool,
        pod: Option<&SandboxPodView>,
    ) -> SlotForwardRulesNode {
        if !egress_forward_rules {
            return SlotForwardRulesNode::Admits;
        }
        if !self.k8s.caches.nodes_ready() {
            return SlotForwardRulesNode::Unknown;
        }
        let node = pod
            .and_then(SandboxPodView::node_name)
            .and_then(|node_name| self.k8s.caches.node_by_name(node_name));
        match node {
            None => SlotForwardRulesNode::Unknown,
            Some(node) if node_publishes_egress_forward_rules(&node) => {
                SlotForwardRulesNode::Admits
            }
            Some(_) => SlotForwardRulesNode::Unlabeled,
        }
    }

    pub(super) async fn execute_skip_admitted_pool_generation(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(), ControllerError> {
        self.store
            .retire_pool_reserved_generation(sandbox_id)
            .await
            .map_err(ControllerError::from)
    }

    pub(super) async fn execute_admitted_pool_cleanup_pending(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, ControllerError> {
        pool::admitted_pool_cleanup_pending(self.store.pool(), sandbox_id).await
    }

    pub(super) async fn execute_claim_admission_pool_slot(
        &self,
        tx: &mut pplx_space_postgres_pool::Tx<'_>,
        template_release_id: Uuid,
        egress_forward_rules: bool,
    ) -> Result<Option<AdmissionPoolClaim>, ControllerError> {
        let slot_nodes = self.pool_claim_slot_nodes(egress_forward_rules);
        pool::claim_admission_pool_slot(
            tx,
            template_release_id,
            &self.k8s.sandbox_namespace,
            slot_nodes.as_deref(),
        )
        .await
    }

    pub(super) async fn execute_persist_pooled_execution_claim<C>(
        &self,
        tx: &mut C,
        request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError>
    where
        for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
    {
        pool::persist_pooled_execution_claim(tx, request, claim).await
    }

    pub(super) async fn execute_rollback_pooled_execution_claim(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError> {
        // A label this adoption wrote must not outlive it, so the pod loses it
        // once the slot is out of the inventory. A slot this call didn't take
        // out (already bound, say, after a commit that reported failure but
        // landed) keeps its pod's label.
        if self.invalidate_pooled_execution_claim(claim).await? {
            self.clear_adoption_label(claim).await;
        }
        Ok(())
    }

    /// Patch the adopter's `space.pplx.net/client-id` label onto the pool pod,
    /// synchronously and before the adoption commits, so the label exists
    /// before the client can use the sandbox. No `ready` slot's pod carries
    /// the label: a pod that can't be labeled isn't adopted, a slot goes back
    /// to the pool only when the write never ran, and an abandoned slot's
    /// label is removed best-effort.
    pub(super) async fn execute_label_adopted_execution(
        &self,
        claim: &PooledExecutionClaim,
        client_id: Option<&pplx_space_accounts::ClientId>,
        on_transient: pplx_space_substrate::AdoptionLabelTransient,
    ) -> Result<pplx_space_substrate::AdoptionLabelOutcome, ControllerError> {
        use super::pooled::AdoptionLabelWrite;
        use pplx_space_substrate::{AdoptionLabelOutcome, AdoptionLabelTransient};

        let Some(client_id) = self.k8s.activation_client_attribution.gate(client_id) else {
            return Ok(AdoptionLabelOutcome::Labeled);
        };
        // Without the claimed UID the patch can't be fenced to the claimed
        // pod, so a pod that can't be identified isn't adopted.
        let Some(pod_uid) = &claim.pod_uid else {
            tracing::warn!(
                sandbox_id = %claim.sandbox_id,
                pod_name = %claim.pod_name,
                "adopted pool pod has no recorded UID; abandoning the adoption"
            );
            self.invalidate_pooled_execution_claim(claim).await?;
            return Ok(AdoptionLabelOutcome::Invalidated);
        };
        match self
            .write_adoption_label(claim, pod_uid.as_str(), Some(client_id))
            .await
        {
            AdoptionLabelWrite::Applied => Ok(AdoptionLabelOutcome::Labeled),
            // Throttling says nothing about the pod, and a throttled write
            // never ran, so the slot goes back unlabeled.
            AdoptionLabelWrite::Throttled(error) => {
                tracing::warn!(
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    %error,
                    ?on_transient,
                    "adopted pool pod label throttled; not adopting it now"
                );
                if on_transient == AdoptionLabelTransient::ReleaseSlot {
                    pool::release_claimed_pool_slot(self.store.pool(), claim).await?;
                }
                Ok(AdoptionLabelOutcome::Transient)
            }
            // Nor does a 5xx or a lost answer, but that write may land, even
            // after a later one, so the slot can't go back to the pool: a
            // `ready` pod, or the next adopter's, would carry this label.
            AdoptionLabelWrite::Transient(error) => {
                tracing::warn!(
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    %error,
                    ?on_transient,
                    "adopted pool pod label failed transiently; not adopting it now"
                );
                if on_transient == AdoptionLabelTransient::ReleaseSlot {
                    self.rollback_pooled_execution_claim(claim).await?;
                }
                Ok(AdoptionLabelOutcome::Transient)
            }
            AdoptionLabelWrite::Refused(error) => {
                tracing::warn!(
                    sandbox_id = %claim.sandbox_id,
                    pod_name = %claim.pod_name,
                    %error,
                    "failed to label the adopted pool pod; abandoning the adoption"
                );
                // A refusal the apiserver answered didn't land, and a removal
                // would be refused the same way. Any other error may follow a
                // write that landed, such as a response that didn't decode.
                if matches!(error, kube::Error::Api(_)) {
                    self.invalidate_pooled_execution_claim(claim).await?;
                } else {
                    self.rollback_pooled_execution_claim(claim).await?;
                }
                Ok(AdoptionLabelOutcome::Invalidated)
            }
        }
    }

    pub(super) async fn execute_cleanup_failed_pooled_prepare(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<PooledPrepareFailureCleanup, ControllerError> {
        pool::mark_claimed_pool_slot_cleanup_pending(self.store.pool(), claim).await?;
        Ok(PooledPrepareFailureCleanup::DeferredToReconciler)
    }

    pub(super) async fn execute_prepare_pooled_execution(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
        policy: &AutoLifecyclePolicy,
        wait_until_ready: bool,
        timeout: Duration,
    ) -> Result<Option<pplx_space_substrate::AppliedSandboxResources>, ControllerError> {
        let sandbox_id = claim.sandbox_id;
        let pod_ip = PodIp::parse(&claim.pod_ip).map_err(ControllerError::from)?;
        let endpoint = Self::endpoint_for_pod_ip(pod_ip, self.k8s.sandbox_proxy_port)
            .map_err(ControllerError::from)?;
        let mut node_api = NodeApiClient::with_service_name("worker-node-api", endpoint);
        let require_pooled_adoption_node_id = if wait_until_ready {
            wait_for_pooled_split_receipt_capability(
                &mut node_api,
                Instant::now() + self.budgets.pooled_split_receipt_wait,
            )
            .await?;
            true
        } else {
            // Manager-local Kubernetes node hydration and exact operation
            // receipts shipped behind the same prerequisite. Keep the landed
            // mixed-version contract for non-starting adoption: an older or
            // rolled-back manager may omit only its locally-owned node ID,
            // while any node ID it does return must still match the claim.
            node_api
                .health_service_serving(
                    pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
                    WARM_POOL_SETUP_RPC_TIMEOUT,
                )
                .await
                .map_err(|error| {
                    ControllerError::service_unavailable(format!(
                        "pooled sandbox route-identity capability check failed: {error}"
                    ))
                })?
        };

        // Resolve the per-sandbox setup through the same shared routine the cold
        // create path uses, then apply every step to the already-booted pool pod
        // via gRPC. `apply_adopted_per_sandbox_setup` consumes the resolved setup
        // by exhaustive destructure, so a new cold-path setup step can't silently
        // skip pooled sandboxes. See `per_sandbox_setup`.
        let mut setup = PerSandboxSetup::from_claim_request(request, claim);
        // Pool ownership precedes this policy capture; the create request may
        // still contain the policy from before the claim.
        setup.auto_lifecycle = policy.clone();
        // Inheritance and an override are both sent at the request's
        // generation, the sandbox's own lineage, so sandbox-manager orders the
        // adoption against the sandbox's later policy updates.
        let network_policy_generation = request.network_policy_generation;
        // The reference the adopted pod's policy names. The adoption's
        // SetNetworkPolicy carries it and checks the gateway installed it,
        // and the pod's annotations record it. A policy with forward rules
        // and no reference to name fails the adoption before any setup step,
        // as a Pod build with it isn't built.
        let expected_network_policy_ref = PodNetworkPolicy::resolve(
            self.k8s.guarded_cluster_policy_writes,
            PodNetworkPolicyInputs {
                sandbox_id: claim.sandbox_id,
                override_policy: request
                    .network_policy_override
                    .map(|policy| (policy, request.network_policy_generation)),
                template: Some(request.template),
                template_policy: Some((
                    request.template_network_policy,
                    request.template_network_policy_generation,
                )),
            },
        )
        .adopted_ref(claim.sandbox_id)
        .map_err(|error| ControllerError::service_unavailable(error.to_string()))?
        .cloned();
        self.apply_adopted_per_sandbox_setup(
            &mut node_api,
            claim,
            setup,
            network_policy_generation,
            expected_network_policy_ref,
            (
                request.template_network_policy,
                request.template_network_policy_generation,
            ),
        )
        .await?;

        let mut effective_shape = None;
        if !wait_until_ready {
            let mut internal_client = RetryingWorkerApiInternalClient::new(&mut node_api);
            let mut wake_request = pooled_route_identity_adoption_request(claim)?;
            let expected_route_identity = wake_request
                .start_context
                .as_ref()
                .and_then(|context| context.route_identity.as_ref())
                .expect("pooled route adoption request always has a route identity")
                .clone();
            wake_request
                .start_context
                .as_mut()
                .expect("pooled route adoption request always has start context")
                .route_identity = Some(wake_request_route_identity(&expected_route_identity));
            let response = internal_client
                .wake_sandbox(wake_request, WARM_POOL_SETUP_RPC_TIMEOUT)
                .instrument(tracing::info_span!(
                    "substrate.k8s.pool.adopt_route_identity.client",
                    sandbox_id = %sandbox_id,
                ))
                .await
                .map_err(|err| {
                    ControllerError::service_unavailable(format!(
                        "pooled sandbox route identity adoption failed: {err}"
                    ))
                })?;
            validate_wake_route_identity_with_node_requirement(
                response.get_ref(),
                &claim.sandbox_id.to_string(),
                &expected_route_identity,
                require_pooled_adoption_node_id,
            )
            .map_err(ControllerError::from)?;
            effective_shape = pplx_space_substrate::AppliedSandboxResources::from_proto(
                response.into_inner().effective_shape,
            );
        } else {
            let requested_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
            let execution_generation = i64::try_from(claim.execution_generation)
                .map_err(|_| ControllerError::internal("pool execution generation exceeds i64"))?;
            let (activation_attempt_id, joined_attempt_id) = match self
                .store
                .assign_activation_attempt(
                    sandbox_id,
                    execution_generation,
                    requested_attempt_id,
                    SandboxTransitionTargetState::Started,
                )
                .await
            {
                Ok(assigned_attempt_id) => (assigned_attempt_id, None),
                Err(SubstrateError::ActivationInFlight {
                    same_target: true,
                    owner_attempt_id,
                    ..
                }) => (requested_attempt_id, Some(owner_attempt_id)),
                Err(error) => return Err(ControllerError::from(error)),
            };
            let fence = self
                .store
                .reconcile_activation_fence(
                    sandbox_id,
                    activation_attempt_id,
                    joined_attempt_id,
                    SandboxTransitionTargetState::Started,
                )
                .await
                .map_err(ControllerError::from)?;
            let fence_ownership = fence.ownership();
            let owned_attempt_id = fence.owned_attempt_id();
            let mut wake_may_have_landed = false;
            let wake_and_ready = async {
                // Node-fs artifact-dir permissions are ensured eagerly by
                // sbx-mgr's shared resume path (`resume_after_wake_lock`)
                // before the VM resumes — API cannot reach node-mgr directly.
                // Once the pool slot is bound, PostgreSQL is authoritative:
                // during the consumer-first rollout the old producer may
                // still rotate this value away from the original slot ID.
                let wake_deadline = Instant::now() + timeout;
                let wake_action = activation_wake_action(
                    &fence.execution,
                    fence_ownership,
                    SandboxLifecycle::Started,
                )
                .map_err(ControllerError::from)?;
                if let ActivationWakeAction::Execute {
                    route_identity: expected_route_identity,
                    policy,
                    require_split_receipt_capability,
                    publish_legacy_route_after_ack,
                    ..
                } = wake_action
                {
                    // Per-sandbox setup can outlive a manager restart. Recheck
                    // the dynamically bridged capability immediately before
                    // emitting the split A/B request; the pre-setup check
                    // prevents partial setup against an incompatible node,
                    // while this check closes that restart window.
                    if require_split_receipt_capability {
                        wait_for_pooled_split_receipt_capability(
                            &mut node_api,
                            wake_deadline,
                        )
                        .await?;
                    }
                    let mut wake_request = pooled_wake_request(
                        claim,
                        pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
                            pooled_route_activation_id(claim)?,
                        ),
                        pplx_space_sbx_mgr_client::proto::WakeTargetState::Unspecified,
                    )?;
                    wake_request
                        .start_context
                        .as_mut()
                        .expect("pooled Wake request always has start context")
                        .route_identity =
                        Some(wake_request_route_identity(&expected_route_identity));
                    wake_request
                        .start_context
                        .as_mut()
                        .expect("pooled Wake context")
                        .operation_activation_attempt_id = fence
                        .execution
                        .activation_attempt_id
                        .map(|id| id.to_string());

                    let wake_started_at = Instant::now();
                    let mut internal_client = RetryingWorkerApiInternalClient::new(&mut node_api);
                    loop {
                        let Some(remaining) = wake_deadline.checked_duration_since(Instant::now())
                        else {
                            return Err(ControllerError::service_unavailable(
                                "pooled sandbox Wake did not complete within the readiness budget",
                            ));
                        };
                        // Polling the RPC is the point of no return: any
                        // transport error after this may hide a manager-side
                        // lifecycle transition or delayed completion receipt.
                        let earlier_send_may_have_landed = wake_may_have_landed;
                        wake_may_have_landed = true;
                        let (response, sends) = internal_client
                            .wake_sandbox_counting_sends(
                                wake_request.clone(),
                                remaining.min(NODE_RPC_TIMEOUT),
                            )
                            .instrument(tracing::info_span!(
                                "substrate.k8s.pool.wake_sandbox.client",
                                sandbox_id = %sandbox_id,
                            ))
                            .await;
                        match response {
                            Ok(response) => {
                                validate_wake_route_identity_if_present(
                                    response.get_ref(),
                                    &claim.sandbox_id.to_string(),
                                    &expected_route_identity,
                                    policy.requires_route_identity(),
                                )
                                .map_err(ControllerError::from)?;
                                effective_shape = pplx_space_substrate::AppliedSandboxResources::from_proto(response.into_inner().effective_shape);
                                break;
                            }
                            Err(error) => match classify_wake_rpc_error(&error) {
                                WakeRpcErrorDisposition::ReadinessPoll(_) => {
                                    let delay = start_wait_poll_interval(wake_started_at);
                                    if tokio::time::timeout_at(
                                        wake_deadline,
                                        tokio::time::sleep(delay),
                                    )
                                    .await
                                    .is_err()
                                    {
                                        return Err(ControllerError::service_unavailable(format!(
                                            "pooled sandbox Wake did not complete within the readiness budget: {error}"
                                        )));
                                    }
                                }
                                WakeRpcErrorDisposition::CallerUnauthenticated => {
                                    return Err(ControllerError::service_unavailable(format!(
                                        "worker node-api did not accept this API process's credential: {error}"
                                    )));
                                }
                                WakeRpcErrorDisposition::NodeSealed => {
                                    let orphaned = self
                                        .store
                                        .note_sealed_refusal(sandbox_id, error.message())
                                        .await;
                                    return Err(ControllerError::from(sealed_wake_refusal(
                                        orphaned,
                                        error.message(),
                                    )));
                                }
                                WakeRpcErrorDisposition::RestoreSourceUnordered => {
                                    // The node refused this send before
                                    // staging anything, so only an earlier
                                    // send can have left work behind: one
                                    // from an earlier pass of this loop, or
                                    // one the client replayed within this
                                    // call after a transport failure.
                                    wake_may_have_landed =
                                        earlier_send_may_have_landed || sends > 1;
                                    return Err(ControllerError::from(
                                        SubstrateError::RestoreContextUnavailable {
                                            message: error.message().to_owned(),
                                        },
                                    ));
                                }
                                WakeRpcErrorDisposition::Fail => {
                                    return Err(ControllerError::conflict(format!(
                                        "sandbox wake failed: {error}"
                                    )));
                                }
                            },
                        }
                    }
                    if let Some(route_activation_id) = publish_legacy_route_after_ack {
                        let expected_pod_uid = expected_route_identity
                            .pod_uid
                            .as_deref()
                            .ok_or_else(|| {
                                ControllerError::internal(
                                    "acknowledged pooled legacy route has no Pod UID",
                                )
                            })?;
                        self.store
                            .publish_legacy_route_identity_after_ack(
                                sandbox_id,
                                fence.execution.generation,
                                route_activation_id,
                                expected_pod_uid,
                                wake_deadline,
                            )
                            .await
                            // The Wake has activated this slot: a retryable
                            // answer would have the create path re-drive it in
                            // place and then claim and activate other slots. A
                            // permanent one ends the adoption, as at base.
                            .map_err(|error| {
                                ControllerError::from(error.demoted_after_side_effect())
                            })?;
                    }
                }
                self.poll_connected_client_until_command_ready(
                    &mut node_api,
                    sandbox_id,
                    metric_identity,
                    wake_deadline
                        .checked_duration_since(Instant::now())
                        .unwrap_or_default()
                        .min(self.budgets.pooled_command_ready),
                    ExecutionBinding {
                        execution_object_id: claim.pod_name.clone(),
                        runtime_endpoint: Self::endpoint_for_pod_ip(
                            pod_ip,
                            self.k8s.sandbox_proxy_port,
                        )
                        .map_err(ControllerError::from)?,
                        execution_generation: claim.execution_generation,
                    },
                    None,
                )
                .await
                .map_err(ControllerError::from)
            }
            .await;
            if let Some(activation_attempt_id) = owned_attempt_id
                && (wake_and_ready.is_ok() || !wake_may_have_landed)
            {
                self.store
                    .release_activation_attempt_best_effort(
                        sandbox_id,
                        fence.execution.generation,
                        activation_attempt_id,
                    )
                    .await;
            }
            let (_, ready_shape) = wake_and_ready?;
            effective_shape = ready_shape.or(effective_shape);
        }

        Ok(effective_shape)
    }
}

/// [`KubernetesSubstrate::slot_forward_rules_node`]'s answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotForwardRulesNode {
    Admits,
    Unlabeled,
    Unknown,
}
