//! `GetNetworkPolicy`, `SetNetworkPolicy`, and `TemplateNetworkPolicyUpdated`
//! RPCs.

use super::*;
use crate::gateway_capabilities::ForwardRulesGate;
use pplx_space_common_grpc::GrpcRetryContext;

/// How a deadline-bounded capability check ended.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PolicyCheck<T> {
    Done(T),
    /// The caller's deadline left no time for the refresh after the check, so
    /// the check did not start.
    TooShort,
    /// The check ran out of time; a replacement it started keeps running.
    TimedOut,
}

/// Reserve time for the synchronous refresh, including time already spent
/// waiting for the wake lock and resolving the effective policy. Timing out
/// the check leaves a drain-tracked replacement running for the next retry.
pub(super) async fn check_before_refresh<T>(
    budget: &GrpcRetryContext,
    check: impl Future<Output = T>,
) -> PolicyCheck<T> {
    let Some(remaining) = budget.remaining() else {
        return PolicyCheck::Done(check.await);
    };
    let Some(available) = remaining
        .checked_sub(NETWORK_POLICY_SYNC_REFRESH_TIMEOUT)
        .filter(|available| !available.is_zero())
    else {
        return PolicyCheck::TooShort;
    };
    match tokio::time::timeout(available, check).await {
        Ok(outcome) => PolicyCheck::Done(outcome),
        Err(_) => PolicyCheck::TimedOut,
    }
}

/// Whether an update without an expected reference reads the template
/// default to tell the store about forward rules. It does when the sandbox
/// inherits the default before or after the update, unless the update leaves
/// the policy in place: a cluster update on a locally owned override, or one
/// at or below the row's cluster generation, which the store keeps or refuses
/// as a conflict, or a local clear of a cluster-owned policy. An orphan
/// inherits deny-all, which has no forward rules. Sandbox Manager reads the
/// default only while it accepts forward rules: until then no default it
/// reads can have them, since every policy decodes through
/// `network_policy_from_proto`.
fn reads_template_default(
    accepts_forward_rules: bool,
    sandbox: &crate::db::SandboxRow,
    requested_authority: crate::db::PolicyAuthority,
    requested_generation: u64,
    installs_override: bool,
) -> bool {
    use crate::db::PolicyAuthority::{Cluster, Local};
    let policy_stays = match (requested_authority, sandbox.network_policy_authority) {
        (Cluster, Local) => true,
        (Local, Cluster) => !installs_override,
        (Cluster, Cluster) => requested_generation <= sandbox.network_policy_generation,
        (Local, Local) => false,
    };
    accepts_forward_rules
        && !policy_stays
        && (!installs_override || sandbox.network_policy_override.is_none())
        && !crate::service::auth_lookup::sandbox_is_orphaned(sandbox)
}

/// Whether an update must first check the template default its sandbox
/// would inherit. A cluster update leaves a locally owned override in place,
/// and so does one older than the row's cluster generation. One at that
/// generation conflicts with the override, which stays too. None of them has
/// a template default to check, so a conflict is answered without waiting on
/// it. A locally owned row without an override inherits the default, which
/// the update must still check. An orphaned sandbox takes deny-all, not its
/// template's default.
fn update_checks_template_default(
    sandbox: &crate::db::SandboxRow,
    req: &SetNetworkPolicyRequest,
    authority: crate::db::PolicyAuthority,
) -> bool {
    let override_stays = authority == crate::db::PolicyAuthority::Cluster
        && sandbox.network_policy_override.is_some()
        && (sandbox.network_policy_authority == crate::db::PolicyAuthority::Local
            || (req.policy_generation != 0
                && req.policy_generation <= sandbox.network_policy_generation));
    req.inherit_template
        && !override_stays
        && !crate::service::auth_lookup::sandbox_is_orphaned(sandbox)
}

/// Whether an update is a cluster clear of an orphan's override that is
/// written only while the sandbox is still orphaned. An orphan inherits
/// deny-all whatever its template, so there is no template default for an
/// expected reference to name, and the clear needs none. `sandbox` is the
/// row the update first read; the write checks again under the connection
/// lock it takes, and refuses the clear if the sandbox is no longer orphaned.
fn is_orphan_only_cluster_clear(
    sandbox: &crate::db::SandboxRow,
    req: &SetNetworkPolicyRequest,
    authority: crate::db::PolicyAuthority,
) -> bool {
    authority == crate::db::PolicyAuthority::Cluster
        && req.inherit_template
        && req.policy.is_none()
        && req.only_if_orphaned
        && crate::service::auth_lookup::sandbox_is_orphaned(sandbox)
}

/// Reject a synchronous refresh for a pool member before any DB mutation or
/// template lookup. Pool members (pre-adoption) intentionally run with no
/// network identity — the reconciler installs no_identity and the async
/// enqueue guard excludes pool_template-set sandboxes. A synchronous refresh
/// would bypass that and push a real policy to the gateway before adoption.
/// Validating before the policy-override write keeps a rejected request from
/// leaving behind mutated desired-policy state.
fn refuse_synchronous_update_of_pool_member(
    sandbox: &crate::db::SandboxRow,
    req: &SetNetworkPolicyRequest,
) -> Result<(), Status> {
    if req.sync_to_gateway && SandboxManagerService::sandbox_is_pool_member(sandbox) {
        return Err(Status::failed_precondition(
            "synchronous network policy update is not valid for a pool member; adopt the sandbox first",
        ));
    }
    Ok(())
}

impl SandboxManagerService {
    /// What an update without an expected reference tells the store about
    /// forward rules: whether the template default it reads has them (see
    /// [`reads_template_default`]). Under the wake lock it reads the default
    /// only from the cache, which
    /// [`Self::prefetch_unguarded_template_default`] filled before the lock,
    /// so nothing waits on Template Manager there. A default the cache no
    /// longer holds refuses the update as aborted with the template-policy
    /// dependency marker, and the next send fetches it again.
    pub(in crate::service) async fn unguarded_forward_rules(
        &self,
        accepts_forward_rules: bool,
        sandbox: &crate::db::SandboxRow,
        requested_authority: crate::db::PolicyAuthority,
        requested_generation: u64,
        installs_override: bool,
        template_default: Option<crate::service::network_policy::EffectiveNetworkPolicy>,
    ) -> Result<crate::db::ForwardRulesWrite, Status> {
        let template_default_has_rules = if reads_template_default(
            accepts_forward_rules,
            sandbox,
            requested_authority,
            requested_generation,
            installs_override,
        ) {
            let default = match template_default {
                Some(default) => default,
                None => self
                    .template_network_policies
                    .cached(&sandbox.template)
                    .await
                    .ok_or_else(|| {
                        pplx_space_sbx_mgr_client::template_policy_dependency_status(
                            Status::aborted(
                                "the template's default isn't cached any more; send the update again",
                            ),
                        )
                    })?,
            };
            default.policy.has_egress_forward_rules()
        } else {
            false
        };
        Ok(crate::db::ForwardRulesWrite::Unguarded {
            template_default_has_rules,
        })
    }

    /// Fetch, before the wake lock, the template default an update without
    /// an expected reference reads under it, so the locked section finds it
    /// in the cache.
    pub(in crate::service) async fn prefetch_unguarded_template_default(
        &self,
        accepts_forward_rules: bool,
        sandbox: &crate::db::SandboxRow,
        requested_authority: crate::db::PolicyAuthority,
        requested_generation: u64,
        installs_override: bool,
    ) -> Result<(), Status> {
        if reads_template_default(
            accepts_forward_rules,
            sandbox,
            requested_authority,
            requested_generation,
            installs_override,
        ) {
            self.template_network_policies
                .get_or_fetch(&sandbox.template)
                .await?;
        }
        Ok(())
    }

    /// An inheriting sandbox keeps its override until the template default
    /// this Manager serves meets the one the caller expects, so it can't take
    /// an older default Template Manager has already replaced. The check reads
    /// the default Template Manager serves now, as Create and pool adoption
    /// do, or the cached default from a Template Manager without that read.
    /// A default older than the expected one, or a fetch a change
    /// notification ended, gets one more check in what is left of the same
    /// five seconds. Refusals carry the
    /// template-policy dependency marker; a malformed hint is invalid. Returns
    /// the served default the hint was checked against, with the change
    /// notifications since the check that passed asked for it, or `None`
    /// without a hint.
    async fn require_expected_template_default(
        &self,
        template: &str,
        req: &SetNetworkPolicyRequest,
    ) -> Result<
        Option<(
            crate::service::network_policy::EffectiveNetworkPolicy,
            crate::service::network_policy::TemplatePolicyChanges,
        )>,
        Status,
    > {
        let Some(expected) = crate::service::network_policy::template_network_policy_from_proto(
            req.template_network_policy.as_ref(),
            req.template_network_policy_generation,
            req.template_network_policy_authority,
        )?
        else {
            return Ok(None);
        };
        let policies = &self.template_network_policies;
        // Both checks share one wait, so a slow Template Manager can't double it.
        let deadline = tokio::time::Instant::now()
            + crate::service::network_policy::TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT;
        match policies.check_hint(template, &expected, deadline).await {
            Err(status) if status.code() == tonic::Code::Unavailable => {
                policies.check_hint(template, &expected, deadline).await
            }
            checked => checked,
        }
        .map(Some)
    }

    pub(in crate::service) async fn get_network_policy(
        &self,
        request: Request<GetNetworkPolicyRequest>,
    ) -> Result<Response<GetNetworkPolicyResponse>, Status> {
        self.authorize_peer(&request, "GetNetworkPolicy", ALLOW_SANDBOX_OBSERVER)?;
        let req = request.get_ref();
        let sandbox_ids = request_sandbox_ids(&req.sandbox_ids);
        let mut response = GetNetworkPolicyResponse::default();

        for sandbox_id in sandbox_ids {
            let sandbox = self.lookup_sandbox(&sandbox_id)?;
            let effective_policy = self.effective_network_policy(&sandbox).await?;
            let detail = NetworkPolicyDetail {
                sandbox_id: sandbox.id.clone(),
                effective_policy: Some(network_policy_to_proto(&effective_policy.policy)),
                inherited: effective_policy.inherited,
                source_template: if effective_policy.inherited {
                    sandbox.template.clone()
                } else {
                    String::new()
                },
                effective_generation: effective_policy.generation,
                applied_generation: sandbox.applied_network_policy_generation,
                applied_source: sandbox.applied_network_policy_source.as_proto(),
                authority: effective_policy.authority.as_proto_i32(),
                applied_policy_ref: sandbox.applied_network_policy_ref.clone(),
                orphaned: crate::service::auth_lookup::sandbox_is_orphaned(&sandbox),
            };
            response.policies.push(detail);
        }

        Ok(Response::new(response))
    }

    pub(in crate::service) async fn set_network_policy(
        &self,
        request: Request<SetNetworkPolicyRequest>,
    ) -> Result<Response<SetNetworkPolicyResponse>, Status> {
        let budget = GrpcRetryContext::none().with_grpc_timeout_metadata(request.metadata());
        let peer = self.authorize_peer(
            &request,
            "SetNetworkPolicy",
            ALLOW_SANDBOX_NETWORK_POLICY_OPERATOR,
        )?;
        let req = request.get_ref();
        let sandbox = self.lookup_sandbox(&req.sandbox_id)?;
        let requested_authority = crate::db::PolicyAuthority::try_from(req.authority)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        require_local_authority_peer(peer.principal(), requested_authority)?;
        let policy_override =
            network_policy_override_from_set_request(req.inherit_template, req.policy.as_ref())?;
        refuse_synchronous_update_of_pool_member(&sandbox, req)?;
        let expected_policy_ref =
            crate::service::network_policy::expected_policy_ref(&req.expected_policy_ref)?;
        // Only an explicit local override is a local write. A clear returns
        // the sandbox to cluster authority and its template's default,
        // whatever authority it names, so it is a cluster write too. An
        // orphan's clear under cluster authority with `only_if_orphaned` is
        // the exception: once applied, the sandbox follows deny-all. A local
        // override, or one at a newer generation, stays, and an override
        // with forward rules is still refused, as for any unguarded clear.
        if self.requires_guarded_cluster_policy_writes
            && expected_policy_ref.is_none()
            && !crate::service::guarded_writes::is_local_write(
                policy_override.is_some(),
                req.authority,
            )
            && !is_orphan_only_cluster_clear(&sandbox, req, requested_authority)
        {
            return Err(crate::service::guarded_writes::guarded_write_required(
                "a SetNetworkPolicy other than a local override",
            ));
        }
        if req.inherit_template
            && let Some(reference) = &expected_policy_ref
        {
            let hint = crate::service::network_policy::template_network_policy_from_proto(
                req.template_network_policy.as_ref(),
                req.template_network_policy_generation,
                req.template_network_policy_authority,
            )?;
            crate::service::network_policy::require_reference_to_hint(
                &sandbox.template,
                hint.as_ref(),
                reference,
            )?;
        }
        // The template check can wait on Template Manager, so it runs before
        // the wake lock instead of holding back a wake. Only the checked
        // default, and the change notifications since it was asked for, cross
        // into the locked section, which decides the update from the row it
        // reads there.
        let template_default_check =
            if update_checks_template_default(&sandbox, req, requested_authority) {
                let checked = self
                    .require_expected_template_default(&sandbox.template, req)
                    .await?;
                Some((sandbox.template.clone(), checked))
            } else {
                None
            };
        // An update without an expected reference may read the template's
        // default under the wake lock. Fetch it now, so the locked section
        // reads the cache instead of waiting on Template Manager. A checked
        // default is passed instead.
        if expected_policy_ref.is_none() && !matches!(template_default_check, Some((_, Some(_)))) {
            self.prefetch_unguarded_template_default(
                crate::service::network_policy::ACCEPTS_EGRESS_FORWARD_RULES,
                &sandbox,
                requested_authority,
                set_network_policy_desired_generation(
                    &sandbox,
                    &policy_override,
                    req.policy_generation,
                ),
                policy_override.is_some(),
            )
            .await?;
        }
        // Serialize against the pre-wake network-policy gate. The resume path
        // holds this sandbox's wake lock across [gate confirm -> VM thaw] and
        // re-reads the desired policy fresh inside the gate. Taking the same
        // lock here forces a policy update to land either before the gate reads
        // it (the gate then confirms and thaws under the new policy) or after
        // the wake fully completes (a legitimate post-resume update the
        // reconciler converges). It can no longer commit inside the
        // confirm->thaw window and leave a live VM running under a stale gateway
        // policy. Lock order matches the wake path -- wake lock before the brief
        // db lock, and this handler never takes the artifact lock -- so it adds
        // no cycle.
        //
        // Key the lock on the canonical `sandbox.id` resolved by the lookup
        // above, not the raw `req.sandbox_id`: `lookup_sandbox` accepts a UUID
        // prefix or short label, and the resume path keys its wake lock on the
        // canonical id. Locking on the request spelling would take a different
        // map entry for the same sandbox and silently lose the mutual exclusion.
        let wake_lock = self.auto_lifecycle.wake_lock(&sandbox.id);
        let _guard = wake_lock.lock().await;
        // Re-read under the lock: an in-flight wake we queued behind may have
        // changed the sandbox state or policy while we waited to acquire it.
        let sandbox = self.lookup_sandbox(&sandbox.id)?;
        // A failed adoption can put a claimed donor back in the pool while the
        // update waited.
        refuse_synchronous_update_of_pool_member(&sandbox, req)?;
        let publish_node_state = !should_skip_node_publish(&request);
        let checked_template_default = if update_checks_template_default(
            &sandbox,
            req,
            requested_authority,
        ) {
            match template_default_check {
                Some((template, checked)) if template == sandbox.template => match checked {
                    Some((policy, mut changes)) => {
                        // The default may have changed while the update
                        // waited: a notification said so, or the cache no
                        // longer holds the one it checked. As with a changed
                        // row, the next send checks the current one.
                        if changes.changed(&template)
                            || !self
                                .template_network_policies
                                .still_holds(&template, &policy)
                                .await
                        {
                            return Err(
                                pplx_space_sbx_mgr_client::template_policy_dependency_status(
                                    Status::aborted(
                                        "the template's default changed while the update waited; send it again",
                                    ),
                                ),
                            );
                        }
                        Some(policy)
                    }
                    None => None,
                },
                // Without an expected default there is nothing to check.
                _ if req.template_network_policy.is_none() => None,
                // The row changed while the update waited for the lock,
                // and now needs a check the update didn't make. The next
                // send makes it. Aborted, not Unavailable: only this
                // sandbox is held back, not its template's other
                // inheritors.
                _ => {
                    return Err(
                        pplx_space_sbx_mgr_client::template_policy_dependency_status(
                            Status::aborted(
                                "the sandbox changed while the update waited; send it again",
                            ),
                        ),
                    );
                }
            }
        } else {
            None
        };
        let desired_generation = set_network_policy_desired_generation(
            &sandbox,
            &policy_override,
            req.policy_generation,
        );
        if let (Some(reference), Some(policy)) = (&expected_policy_ref, &policy_override) {
            // The store keeps a cluster generation as an `i64`, and a reference
            // must name the generation it stores.
            if requested_authority == crate::db::PolicyAuthority::Cluster
                && i64::try_from(desired_generation).is_err()
            {
                return Err(Status::invalid_argument(
                    "policy_generation is beyond the largest generation Sandbox Manager stores",
                ));
            }
            let decoded = crate::service::network_policy::EffectiveNetworkPolicy::new(
                policy.clone(),
                desired_generation,
                requested_authority,
                false,
            );
            if effective_network_policy_ref(&sandbox, &decoded)? != *reference {
                return Err(pplx_space_sbx_mgr_client::policy_ref_mismatch_status(
                    Status::failed_precondition(
                        "network policy doesn't match its expected_policy_ref",
                    ),
                ));
            }
        }
        let event_details = || {
            SandboxEventDetails::default()
                .operation(if policy_override.is_some() {
                    "set_override"
                } else {
                    "inherit_template_default"
                })
                .network_policy_source(if policy_override.is_some() {
                    "override"
                } else {
                    "template"
                })
                .network_policy_authority(requested_authority.as_str())
                .network_policy_generation(desired_generation.to_string())
        };
        // Without an expected reference, a write can't replace or install
        // forward rules. The store refuses, so a request that changes nothing
        // isn't refused.
        let forward_rules = if expected_policy_ref.is_some() {
            crate::db::ForwardRulesWrite::Guarded
        } else {
            self.unguarded_forward_rules(
                crate::service::network_policy::ACCEPTS_EGRESS_FORWARD_RULES,
                &sandbox,
                requested_authority,
                desired_generation,
                policy_override.is_some(),
                checked_template_default.clone(),
            )
            .await?
        };
        let outcome = {
            let db = self.db_conn()?;
            // Decided under the connection lock the write takes, so a sandbox
            // adopted since the update read it keeps its override.
            if req.only_if_orphaned
                && !crate::db::read::sandbox(&db, &sandbox.id)
                    .map_err(|error| Status::internal(format!("db error: {error}")))?
                    .is_some_and(|row| crate::service::auth_lookup::sandbox_is_orphaned(&row))
            {
                return Err(
                    pplx_space_sbx_mgr_client::template_policy_dependency_status(Status::aborted(
                        "the sandbox is no longer orphaned; its template's default needs a check the update didn't make",
                    )),
                );
            }
            if requested_authority == crate::db::PolicyAuthority::Local && policy_override.is_none()
            {
                crate::db::clear_local_network_policy(
                    &db,
                    &sandbox.id,
                    Self::sandbox_has_live_net_gateway(&sandbox),
                    publish_node_state,
                    forward_rules,
                )
            } else {
                crate::db::update_network_policy_override(
                    &db,
                    &sandbox.id,
                    policy_override.as_ref(),
                    desired_generation,
                    requested_authority,
                    Self::sandbox_has_live_net_gateway(&sandbox),
                    publish_node_state,
                    forward_rules,
                )
            }
            .map_err(|e| Status::internal(format!("db network_policy update failed: {e}")))?
        };
        if outcome.decision == crate::db::NetworkPolicyOverrideUpdate::Conflict {
            crate::metrics::reconcile::apply_conflict(FACET_NETWORK_POLICY);
            emit_sandbox_event(
                &sandbox.id,
                SandboxEventType::NetworkPolicyUpdateFailed,
                SandboxEventSource::SbxManager,
                event_details()
                    .error("network policy generation conflict")
                    .routine(),
            );
            return Err(Status::failed_precondition(
                "network policy generation conflict",
            ));
        }
        if outcome.decision == crate::db::NetworkPolicyOverrideUpdate::RefusedUnguarded {
            emit_sandbox_event(
                &sandbox.id,
                SandboxEventType::NetworkPolicyUpdateFailed,
                SandboxEventSource::SbxManager,
                event_details()
                    .error(crate::service::network_policy::UNGUARDED_FORWARD_RULES)
                    .routine(),
            );
            return Err(
                pplx_space_sbx_mgr_client::unguarded_forward_rules_refusal_status(
                    Status::failed_precondition(
                        crate::service::network_policy::UNGUARDED_FORWARD_RULES,
                    ),
                ),
            );
        }
        let sandbox = self.lookup_sandbox(&sandbox.id)?;
        let effective_policy = self
            .effective_network_policy_with_default(&sandbox, checked_template_default)
            .await?;
        // A policy with forward rules reaches only a gateway that enforces
        // them. Otherwise it stays unapplied, the gateway is asked to drop the
        // policy it had, and the reply says UNSUPPORTED.
        // A pool member's policy reaches its gateway only at adoption, which
        // checks again, so its gateway is left alone here.
        let check = async {
            if Self::sandbox_is_pool_member(&sandbox) {
                ForwardRulesGate::Deliver
            } else {
                self.forward_rules_check(&sandbox, &effective_policy.policy)
                    .await
            }
        };
        let gate = if req.sync_to_gateway && effective_policy.policy.has_egress_forward_rules() {
            check_before_refresh(&budget, check).await
        } else {
            PolicyCheck::Done(check.await)
        };
        // An asynchronous caller only queues the policy, and the reconciler
        // checks again before delivering it, so a gateway that didn't answer
        // is an error only for a synchronous caller waiting on delivery.
        let retry_message = match gate {
            PolicyCheck::Done(ForwardRulesGate::Unanswered) if req.sync_to_gateway => {
                Some(crate::gateway_capabilities::FORWARD_RULES_UNANSWERED)
            }
            PolicyCheck::TooShort => Some(crate::gateway_capabilities::FORWARD_RULES_NO_TIME),
            PolicyCheck::TimedOut => {
                Some(crate::gateway_capabilities::FORWARD_RULES_UPGRADE_PENDING)
            }
            PolicyCheck::Done(_) => None,
        };
        if let Some(message) = retry_message {
            // The desired policy is committed; the reconciler checks again.
            crate::metrics::reconcile::apply_failed(FACET_NETWORK_POLICY, "gateway");
            if outcome.queued_live_gateway {
                self.enqueue_network_policy_reconcile(sandbox.id.clone());
            }
            return Err(Status::unavailable(message));
        }
        let unsupported = gate == PolicyCheck::Done(ForwardRulesGate::Unsupported);
        if !unsupported {
            match outcome.decision {
                crate::db::NetworkPolicyOverrideUpdate::Apply => {
                    crate::metrics::reconcile::apply_applied(FACET_NETWORK_POLICY, "apply");
                }
                crate::db::NetworkPolicyOverrideUpdate::Repair => {
                    crate::metrics::reconcile::apply_applied(FACET_NETWORK_POLICY, "repair");
                }
                crate::db::NetworkPolicyOverrideUpdate::Skip => {
                    crate::metrics::reconcile::apply_skipped(FACET_NETWORK_POLICY, "idempotent");
                }
                crate::db::NetworkPolicyOverrideUpdate::Conflict
                | crate::db::NetworkPolicyOverrideUpdate::RefusedUnguarded => {
                    unreachable!("handled above")
                }
            }
        }
        let mut refreshed_sandbox = None;
        if unsupported {
            crate::metrics::reconcile::apply_failed(FACET_NETWORK_POLICY, "unsupported");
            // Only a changed policy is a new failure; resending an unchanged
            // one answers Repair or Skip.
            if outcome.decision == crate::db::NetworkPolicyOverrideUpdate::Apply {
                emit_sandbox_event(
                    &sandbox.id,
                    SandboxEventType::NetworkPolicyUpdateFailed,
                    SandboxEventSource::SbxManager,
                    event_details().error(crate::gateway_capabilities::FORWARD_RULES_UNSUPPORTED),
                );
            }
            // Don't leave the gateway enforcing the policy this one replaces.
            // Done under the wake lock, so a caller's rollback can't land
            // between this policy and the gateway fetching it.
            let mut closed = None;
            if Self::sandbox_has_live_net_gateway(&sandbox)
                && let Ok(refused_ref) = effective_network_policy_ref(&sandbox, &effective_policy)
            {
                use crate::service::grpc_net_gateway::GatewayClose;
                let close = crate::service::grpc_net_gateway::close_gateway_without_forward_rules(
                    &sandbox.id,
                    sandbox.netgtw_pid,
                    &refused_ref,
                );
                let answer = match budget.remaining() {
                    Some(remaining) => tokio::time::timeout(remaining, close)
                        .await
                        .unwrap_or(GatewayClose::Recheck),
                    None => close.await,
                };
                // Queued even when this write was skipped: the close was
                // attempted for the current policy and isn't confirmed.
                if matches!(answer, GatewayClose::Recheck | GatewayClose::Enforces) {
                    self.enqueue_network_policy_reconcile(sandbox.id.clone());
                }
                closed = Some(answer);
            }
            // A synchronous caller treats success as the gateway confirming
            // the policy, so it gets an error: it rolls back, or retries when
            // a gateway that enforces the rules has taken over.
            if req.sync_to_gateway {
                return Err(crate::service::grpc_net_gateway::refusal_for_sync_caller(
                    closed,
                ));
            }
        } else if req.sync_to_gateway {
            // Pool-member rejection happened up front, before the DB mutation.
            if !Self::sandbox_has_live_net_gateway(&sandbox) {
                return Err(Status::unavailable(
                    "synchronous network policy update requires a live net-gateway",
                ));
            }
            let effective_policy_ref = effective_network_policy_ref(&sandbox, &effective_policy)?;
            match tokio::time::timeout(
                NETWORK_POLICY_SYNC_REFRESH_TIMEOUT,
                refresh_network_policy(
                    &self.db,
                    &sandbox.id,
                    Some(&effective_policy_ref),
                    "set-policy-sync",
                ),
            )
            .await
            {
                Ok(Ok(digest)) => {
                    // Record the applied state, mirroring the periodic reconciler
                    // (refresh + mark_network_policy_applied). Without this the
                    // applied_* columns stay stale: the response would misreport
                    // applied_generation/applied_source, and downstream
                    // idempotency/repair logic (keyed off applied_*) would later
                    // conclude the policy isn't applied and redundantly re-push.
                    self.mark_network_policy_applied(
                        &sandbox.id,
                        effective_policy.inherited,
                        effective_policy.generation,
                        effective_policy.authority,
                        sandbox.netgtw_pid,
                        &digest.installed_reference(&effective_policy_ref),
                    )?;
                    // Still hand the sandbox to the in-memory reconciler: it reads
                    // the *latest* desired policy at drain time, so a concurrent
                    // newer update is applied, and an unchanged one finds the
                    // gateway already matching ours (idempotent).
                    if outcome.queued_live_gateway {
                        self.enqueue_network_policy_reconcile(sandbox.id.clone());
                    }
                    refreshed_sandbox = Some(self.lookup_sandbox(&sandbox.id)?);
                }
                Ok(Err(error)) => {
                    // The desired policy is committed but the gateway push
                    // failed. Fall back to the async retry path so a caller that
                    // doesn't tear the sandbox down (or a slow rollback) still
                    // converges, then surface the failure so sync callers can
                    // roll back.
                    if outcome.queued_live_gateway {
                        self.enqueue_network_policy_reconcile(sandbox.id.clone());
                    }
                    return Err(Status::unavailable(format!(
                        "synchronous network policy refresh failed: {error}"
                    )));
                }
                Err(_) => {
                    if outcome.queued_live_gateway {
                        self.enqueue_network_policy_reconcile(sandbox.id.clone());
                    }
                    return Err(Status::unavailable(format!(
                        "synchronous network policy refresh timed out after {}ms",
                        NETWORK_POLICY_SYNC_REFRESH_TIMEOUT.as_millis()
                    )));
                }
            }
        } else if outcome.queued_live_gateway {
            self.enqueue_network_policy_reconcile(sandbox.id.clone());
        }
        let decision = match outcome.decision {
            crate::db::NetworkPolicyOverrideUpdate::Apply => "apply",
            crate::db::NetworkPolicyOverrideUpdate::Repair => "repair",
            crate::db::NetworkPolicyOverrideUpdate::Skip => "skip",
            crate::db::NetworkPolicyOverrideUpdate::Conflict => "conflict",
            crate::db::NetworkPolicyOverrideUpdate::RefusedUnguarded => {
                unreachable!("refused above")
            }
        };
        if outcome.decision != crate::db::NetworkPolicyOverrideUpdate::Skip && !unsupported {
            emit_sandbox_event(
                &sandbox.id,
                SandboxEventType::NetworkPolicyUpdateRequested,
                SandboxEventSource::SbxManager,
                event_details(),
            );

            let mut details = event_details().result(decision);
            if let Ok(effective_policy_ref) =
                effective_network_policy_ref(&sandbox, &effective_policy)
            {
                details = details.expected_network_policy_ref(effective_policy_ref.to_string());
            }
            emit_sandbox_event(
                &sandbox.id,
                SandboxEventType::NetworkPolicyUpdateCompleted,
                SandboxEventSource::SbxManager,
                details,
            );
        }
        let response_sandbox = refreshed_sandbox.as_ref().unwrap_or(&sandbox);

        Ok(Response::new(SetNetworkPolicyResponse {
            effective_policy: Some(network_policy_to_proto(&effective_policy.policy)),
            inherited: effective_policy.inherited,
            source_template: if effective_policy.inherited {
                sandbox.template.clone()
            } else {
                String::new()
            },
            effective_generation: effective_policy.generation,
            applied_generation: response_sandbox.applied_network_policy_generation,
            applied_source: response_sandbox.applied_network_policy_source.as_proto(),
            apply_decision: apply_decision_to_proto(if unsupported {
                ApplyDecisionKind::Unsupported
            } else {
                match outcome.decision {
                    crate::db::NetworkPolicyOverrideUpdate::Apply => ApplyDecisionKind::Apply,
                    crate::db::NetworkPolicyOverrideUpdate::Repair => ApplyDecisionKind::Repair,
                    crate::db::NetworkPolicyOverrideUpdate::Skip => ApplyDecisionKind::Skip,
                    crate::db::NetworkPolicyOverrideUpdate::Conflict => ApplyDecisionKind::Conflict,
                    crate::db::NetworkPolicyOverrideUpdate::RefusedUnguarded => {
                        unreachable!("refused above")
                    }
                }
            }),
            authority: effective_policy.authority.as_proto_i32(),
            applied_policy_ref: response_sandbox.applied_network_policy_ref.clone(),
        }))
    }

    pub(in crate::service) async fn template_network_policy_updated(
        &self,
        request: Request<TemplateNetworkPolicyUpdatedRequest>,
    ) -> Result<Response<TemplateNetworkPolicyUpdatedResponse>, Status> {
        self.authorize_peer(
            &request,
            "TemplateNetworkPolicyUpdated",
            ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR,
        )?;
        let req = request.get_ref();
        // The name is used as Template Manager stores and sends it; it is
        // trimmed only to refuse an empty one.
        let template = req.template.as_str();
        if template.trim().is_empty() {
            return Err(Status::invalid_argument("template is required"));
        }
        let policy = req
            .policy
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("policy is required"))
            .and_then(network_policy_from_proto)?;
        let authority = crate::db::PolicyAuthority::try_from(req.authority)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        // The notification only triggers: the cached default is dropped and
        // the live inheriting gateways are queued, and they read the default
        // again through a checked read. So a reference that doesn't parse or
        // doesn't match the notified policy holds none of that back. It is
        // reported once the work is done, and Template Manager keeps the
        // notification and sends it again.
        let reference_check = (|| {
            if !req.policy_ref.is_empty() {
                req.policy_ref
                    .parse::<pplx_space_net_common::EffectiveNetworkPolicyRef>()
                    .map_err(|error| Status::invalid_argument(format!("policy_ref: {error}")))?;
            }
            crate::service::network_policy::check_template_default_reference(
                template,
                &crate::service::network_policy::EffectiveNetworkPolicy::new(
                    policy,
                    req.generation,
                    authority,
                    true,
                ),
                &req.policy_ref,
            )
        })();
        self.template_network_policies
            .template_changed(template)
            .await;

        let sandboxes = {
            let db = self.db_conn()?;
            crate::db::scan::all_sandboxes(&db, crate::db::scan::StrictRows)
                .map_err(|error| {
                    Status::internal(format!(
                        "db list failed: {}",
                        crate::db::describe_error(&error)
                    ))
                })?
                .into_iter()
                .filter(|sandbox| {
                    sandbox.template == template
                        && !Self::sandbox_is_pool_member(sandbox)
                        && sandbox.network_policy_override.is_none()
                })
                .collect::<Vec<_>>()
        };

        let mut queued_gateways = 0;
        let mut repair_gateways = 0;
        for sandbox in &sandboxes {
            if !Self::sandbox_has_live_net_gateway(sandbox) {
                continue;
            }
            let live = {
                let db = self.db_conn()?;
                crate::db::read::sandbox_view(&db, &sandbox.id)
                    .live_network_policy_gateway()
                    .map_err(|e| Status::internal(format!("db live-gateway check failed: {e}")))?
            };
            if live {
                self.enqueue_network_policy_reconcile(sandbox.id.clone());
                queued_gateways += 1;
                if sandbox.applied_network_policy_source
                    == crate::db::NetworkPolicyAppliedSource::Template
                    && sandbox.applied_network_policy_generation == req.generation
                {
                    repair_gateways += 1;
                }
            }
        }

        reference_check?;
        Ok(Response::new(TemplateNetworkPolicyUpdatedResponse {
            matched_sandboxes: sandboxes.len() as u32,
            notified_gateways: queued_gateways,
            apply_decision: apply_decision_to_proto(if queued_gateways > repair_gateways {
                ApplyDecisionKind::Apply
            } else if repair_gateways > 0 {
                ApplyDecisionKind::Repair
            } else {
                ApplyDecisionKind::Skip
            }),
        }))
    }
}
