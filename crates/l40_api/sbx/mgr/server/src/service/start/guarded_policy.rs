//! A Start's expected policy reference, checked against the policy the
//! sandbox holds before anything launches.

use tonic::Status;

use super::StartSandboxContext;
use crate::service::SandboxManagerService;
use crate::service::network_policy::{
    ACCEPTS_EGRESS_FORWARD_RULES, EffectiveNetworkPolicy, refuse_reference_on_pool_member,
    refuse_unguarded_start, require_start_policy_ref,
};

impl SandboxManagerService {
    /// Boxes [`Self::check_start_policy_ref`] in a frame of its own, so the
    /// start future's frame holds neither the check's future nor a copy of it.
    pub(super) fn boxed_check_start_policy_ref<'a>(
        &'a self,
        sandbox: &'a crate::db::SandboxRow,
        ctx: &'a StartSandboxContext,
    ) -> futures_util::future::BoxFuture<'a, Result<Option<String>, Status>> {
        Box::pin(self.check_start_policy_ref(sandbox, ctx))
    }

    /// Checks `sandbox`'s persisted effective policy against the Start's
    /// expected reference, answering the reference it holds. Without an
    /// expected reference nothing is answered, and the Start RPC is refused
    /// when that policy is a cluster policy with forward rules.
    async fn check_start_policy_ref(
        &self,
        sandbox: &crate::db::SandboxRow,
        ctx: &StartSandboxContext,
    ) -> Result<Option<String>, Status> {
        let Some(reference) = &ctx.expected_policy_ref else {
            if ctx.refuses_unguarded_forward_rules {
                if self.requires_guarded_cluster_policy_writes {
                    self.refuse_unguarded_cluster_start(sandbox).await?;
                }
                self.refuse_unguarded_start_forward_rules(ACCEPTS_EGRESS_FORWARD_RULES, sandbox)
                    .await?;
            }
            return Ok(None);
        };
        refuse_reference_on_pool_member(sandbox, "Start")?;
        let held = self.effective_network_policy(sandbox).await?;
        require_start_policy_ref(sandbox, &held, reference)
            .inspect_err(|refusal| self.policy_refresh.after_refusal(refusal, sandbox))
            .map(|accepted| Some(accepted.to_string()))
    }

    /// Asks node-ctl for `sandbox`'s network policy when the one it holds
    /// doesn't match `reference`, so the policy can arrive while the
    /// sandbox's snapshot downloads. Returns at once: the comparison, which
    /// may read the template's default, and the request run on the task
    /// tracker, and their outcome changes nothing here. The Start compares
    /// the policy again after the download, and only that comparison decides.
    pub(in crate::service) fn request_expected_policy(
        &self,
        sandbox: crate::db::SandboxRow,
        reference: pplx_space_net_common::EffectiveNetworkPolicyRef,
    ) {
        let service = self.clone();
        self.task_tracker.spawn(async move {
            match service.effective_network_policy(&sandbox).await {
                Ok(held) => {
                    if let Err(refusal) = require_start_policy_ref(&sandbox, &held, &reference) {
                        service.policy_refresh.after_refusal(&refusal, &sandbox);
                    }
                }
                Err(error) => tracing::warn!(
                    sandbox_id = %sandbox.id,
                    %error,
                    "could not read the network policy of a restoring sandbox; no refresh was requested"
                ),
            }
        });
    }

    /// Refuses a Start without an expected reference of a sandbox whose
    /// persisted policy, its override or else its template's default, is a
    /// cluster policy. A pool member holds no policy until adoption. A
    /// failed read of the default is returned as is; the check changes nothing.
    pub(in crate::service) async fn refuse_unguarded_cluster_start(
        &self,
        sandbox: &crate::db::SandboxRow,
    ) -> Result<(), Status> {
        if Self::sandbox_is_pool_member(sandbox) {
            return Ok(());
        }
        let authority = match &sandbox.network_policy_override {
            Some(_) => sandbox.network_policy_authority,
            None => {
                self.inherited_network_policy(sandbox, None)
                    .await?
                    .authority
            }
        };
        if authority == crate::db::PolicyAuthority::Cluster {
            return Err(crate::service::guarded_writes::guarded_write_required(
                "starting a sandbox whose network policy is under cluster authority",
            ));
        }
        Ok(())
    }

    /// Refuses a Start without an expected reference of a sandbox whose
    /// persisted cluster policy has forward rules. While Sandbox Manager
    /// doesn't accept forward rules (`accepts_forward_rules`) only a stored
    /// override can have them, so a template default isn't read. A pool
    /// member holds no policy until adoption.
    pub(in crate::service) async fn refuse_unguarded_start_forward_rules(
        &self,
        accepts_forward_rules: bool,
        sandbox: &crate::db::SandboxRow,
    ) -> Result<(), Status> {
        if Self::sandbox_is_pool_member(sandbox) {
            return Ok(());
        }
        let held = match &sandbox.network_policy_override {
            Some(policy) => Some(EffectiveNetworkPolicy::new(
                policy.clone(),
                sandbox.network_policy_generation,
                sandbox.network_policy_authority,
                false,
            )),
            None if accepts_forward_rules => {
                Some(self.inherited_network_policy(sandbox, None).await?)
            }
            None => None,
        };
        refuse_unguarded_start(held.as_ref())
    }
}
