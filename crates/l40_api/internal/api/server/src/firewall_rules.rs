//! `FetchFirewallRules` and `ReportFirewallRules`: node-ctl reads its own
//! worker's firewall assignment and pending round, and records that worker's
//! answer. The caller's reviewed Kubernetes node name must match exactly one
//! live worker registration, whose UID must match too; the address is never
//! used, and the worker must be enrolled. Each RPC needs its own authority,
//! granted by its own setting, and `SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED`
//! enrolls every worker; with none set every caller is refused. Direct
//! workers can't call them: static-token callers are denied and the lookup
//! requires `managed_by = k8s`. A Fetch that finds no assignment, or a stale
//! one, saves the adopted default, if there is one, and reads again.

use std::time::SystemTime;

use pplx_space_accounts::NodeId;
use pplx_space_firewall_rules_model::Enrollment;
use pplx_space_firewall_rules_protocol::encode_revision;
use pplx_space_firewall_rules_store::NodeInstructions;
use pplx_space_node_registration_store::nodes_for_identity;
use pplx_space_postgres_pool::Executor;
use pplx_space_rpc_auth::{
    AuthenticatedKubernetesNode, AuthenticatedNodeIdentity, FirewallRulesFetchAuthority,
    NodeApiAuthenticatedCaller, NodeRole,
};
use tonic::{Request, Response, Status};

use crate::ClusterApiService;
use crate::proto::{
    FetchFirewallRulesRequest, FetchFirewallRulesResponse, FirewallRulesAssignment,
    FirewallRulesPendingRound,
};

mod report;

/// The RPC a refusal answers, which words it.
#[derive(Clone, Copy, Debug)]
enum Call {
    Fetch,
    Report,
}

impl Call {
    /// PERMISSION_DENIED for every caller; only the log has the reason.
    fn denied(self, reason: &'static str) -> Status {
        match self {
            Self::Fetch => {
                tracing::warn!(reason, "refused firewall rules fetch");
                Status::permission_denied("the caller may not fetch firewall rules")
            }
            Self::Report => {
                tracing::warn!(reason, "refused firewall rules report");
                Status::permission_denied("the caller may not report firewall rules")
            }
        }
    }

    fn not_enabled(self, reason: &'static str, node: NodeId, why: &str) -> Status {
        match self {
            Self::Fetch => tracing::warn!(reason, "refused firewall rules fetch"),
            Self::Report => tracing::warn!(reason, "refused firewall rules report"),
        }
        Status::failed_precondition(format!(
            "firewall rules aren't enabled for node {node}: {why}"
        ))
    }
}

/// Off, every worker is refused as before the switch existed.
fn admit(enrollment: Enrollment, node: NodeId, call: Call) -> Result<(), Status> {
    match enrollment {
        Enrollment::Unapproved => Err(call.not_enabled(
            "no_enrollment_predicate",
            node,
            "no enrollment predicate is approved",
        )),
        Enrollment::EveryWorker => Ok(()),
    }
}

/// The caller's reviewed node claims. Missing or malformed claims never fall
/// back to the address.
fn reviewed_node(
    caller: &NodeApiAuthenticatedCaller,
    call: Call,
) -> Result<&AuthenticatedKubernetesNode, Status> {
    match caller.node_identity() {
        AuthenticatedNodeIdentity::Kubernetes(identity) => Ok(identity),
        AuthenticatedNodeIdentity::MalformedKubernetesClaims => {
            Err(call.denied("malformed_node_claims"))
        }
        AuthenticatedNodeIdentity::RemoteAddress
        | AuthenticatedNodeIdentity::MissingKubernetesClaims => {
            Err(call.denied("missing_node_claims"))
        }
    }
}

/// The one live worker registration `identity` names by name and UID.
async fn resolve_worker(
    executor: impl Executor<'_>,
    identity: &AuthenticatedKubernetesNode,
    call: Call,
) -> Result<NodeId, Status> {
    match nodes_for_identity(
        executor,
        identity.name(),
        identity.uid(),
        &[NodeRole::Worker],
    )
    .await
    .map_err(|error| Status::internal(format!("resolve caller node identity: {error}")))?
    .as_slice()
    {
        [(node, Some(true))] => Ok(*node),
        [] => Err(call.denied("no_live_worker")),
        [(_, Some(false))] => Err(call.denied("uid_mismatch")),
        [(_, None)] => Err(call.denied("uid_unsynced")),
        _ => Err(call.denied("ambiguous_name")),
    }
}

impl ClusterApiService {
    pub(crate) async fn fetch_firewall_rules(
        &self,
        request: Request<FetchFirewallRulesRequest>,
    ) -> Result<Response<FetchFirewallRulesResponse>, Status> {
        let call = Call::Fetch;
        let caller = request
            .extensions()
            .get::<NodeApiAuthenticatedCaller>()
            .ok_or_else(|| call.denied("no_fetch_authority"))?;
        if caller.firewall_rules_fetch_authority() != FirewallRulesFetchAuthority::Granted {
            return Err(call.denied("no_fetch_authority"));
        }
        let identity = reviewed_node(caller, call)?;
        let (mut node, mut instructions) = self.read_instructions(identity, call).await?;
        // A first fetch saves the default, and one on a stale assignment, as
        // after a re-registration, moves to it; then it reads again. The
        // first read has committed, so a fetch holds one connection at a time.
        if instructions
            .assignment
            .as_ref()
            .is_none_or(|assignment| assignment.stale)
            && pplx_space_firewall_rules_store::assign_default(&self.db, node)
                .await
                .map_err(|error| Status::internal(format!("save the firewall default: {error}")))?
        {
            (node, instructions) = self.read_instructions(identity, call).await?;
        }
        Ok(Response::new(FetchFirewallRulesResponse {
            node_id: node.to_string(),
            assignment: instructions
                .assignment
                .map(|assignment| FirewallRulesAssignment {
                    generation: assignment.generation,
                    revision_id: assignment.revision_id.to_string(),
                    revision: encode_revision(&assignment.revision),
                }),
            pending_round: instructions
                .pending_round
                .map(|pending| FirewallRulesPendingRound {
                    round: pending.round,
                    issued_at: Some(SystemTime::from(pending.issued_at).into()),
                    assignment_generation: Some(pending.assignment_generation),
                }),
        }))
    }

    /// The caller's worker and its instructions, from one snapshot.
    async fn read_instructions(
        &self,
        identity: &AuthenticatedKubernetesNode,
        call: Call,
    ) -> Result<(NodeId, NodeInstructions), Status> {
        let mut tx =
            self.db.begin_snapshot().await.map_err(|error| {
                Status::internal(format!("begin firewall rules fetch: {error}"))
            })?;
        let node = resolve_worker(&mut tx, identity, call).await?;
        admit(self.firewall_enrollment, node, call)?;
        let instructions = pplx_space_firewall_rules_store::fetch_instructions(&mut tx, node)
            .await
            .map_err(|error| Status::internal(format!("fetch firewall instructions: {error}")))?;
        tx.commit()
            .await
            .map_err(|error| Status::internal(format!("end firewall rules fetch: {error}")))?;
        Ok((node, instructions))
    }
}
