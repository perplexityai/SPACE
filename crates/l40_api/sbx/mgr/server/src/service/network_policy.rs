use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{
    FutureExt,
    future::{BoxFuture, WeakShared},
};
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicy, NetworkPolicyV1,
    network_policy_hash, proto::NetworkPolicyV1 as NetworkPolicyProto,
};
use tonic::Status;

pub(super) const TEMPLATE_NETWORK_POLICY_CACHE_TTL: Duration = Duration::from_secs(30);
const TEMPLATE_NETWORK_POLICY_FETCH_CAPACITY: usize = 32;
pub(super) const TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
// A read ends before an entry written after it asked can expire.
const _: () = assert!(
    TEMPLATE_NETWORK_POLICY_CACHE_TTL.as_nanos() > TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT.as_nanos()
);
/// Change notifications an update's watcher holds before it can no longer
/// tell whether its template's was among them.
const TEMPLATE_NETWORK_POLICY_CHANGES_CAPACITY: usize = 64;
// GetTemplate can materialize artifacts under the server's request budget.
// Reserve the normal connection allowance around it; lazy() does not invoke
// that retry helper, so this bounds connection establishment and RPC together,
// not the connection phase separately. Foreground waits remain short.
const TEMPLATE_NETWORK_POLICY_FETCH_TIMEOUT: Duration =
    pplx_space_template_mgr_client::GRPC_REQUEST_TIMEOUT
        .saturating_add(pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY.max_elapsed);

/// Whether Sandbox Manager accepts network policies with egress forward rules.
/// It refuses them until guarded delivery can carry them, and advertises the
/// capability only while it accepts them.
pub(crate) const ACCEPTS_EGRESS_FORWARD_RULES: bool = false;

/// Every protobuf policy Sandbox Manager receives or reads decodes here.
/// Forward rules are refused while [`ACCEPTS_EGRESS_FORWARD_RULES`] is false.
/// Once it is true, a policy the gateway can't enforce is still stored, and
/// Sandbox Manager answers UNSUPPORTED and keeps that gateway's traffic closed.
pub(crate) fn network_policy_from_proto(
    policy: &NetworkPolicyProto,
) -> Result<NetworkPolicyV1, Status> {
    let policy = NetworkPolicyV1::try_from(policy)
        .map_err(|err| Status::invalid_argument(err.to_string()))?;
    if policy.has_egress_forward_rules() && !ACCEPTS_EGRESS_FORWARD_RULES {
        return Err(Status::invalid_argument(
            pplx_space_net_common::EGRESS_FORWARD_RULES_NOT_SUPPORTED,
        ));
    }
    Ok(policy)
}

pub(crate) fn optional_network_policy_from_proto(
    policy: Option<&NetworkPolicyProto>,
) -> Result<Option<NetworkPolicy>, Status> {
    policy.map(network_policy_from_proto).transpose()
}

pub(crate) fn network_policy_to_proto(policy: &NetworkPolicy) -> NetworkPolicyProto {
    NetworkPolicyProto::from(policy)
}

pub(crate) fn template_network_policy_from_proto(
    policy: Option<&NetworkPolicyProto>,
    generation: u64,
    authority: i32,
) -> Result<Option<EffectiveNetworkPolicy>, Status> {
    let Some(policy) = policy else {
        return Ok(None);
    };
    let policy = network_policy_from_proto(policy)?;
    let authority = crate::db::PolicyAuthority::try_from(authority)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    Ok(Some(EffectiveNetworkPolicy::new(
        policy, generation, authority, true,
    )))
}

#[derive(Clone, Debug)]
pub(crate) struct EffectiveNetworkPolicy {
    pub policy: NetworkPolicy,
    pub generation: u64,
    pub authority: crate::db::PolicyAuthority,
    pub inherited: bool,
    pub policy_hash: String,
}

impl EffectiveNetworkPolicy {
    pub(crate) fn new(
        policy: NetworkPolicy,
        generation: u64,
        authority: crate::db::PolicyAuthority,
        inherited: bool,
    ) -> Self {
        let policy_hash = network_policy_hash(&policy);
        Self {
            policy,
            generation,
            authority,
            inherited,
            policy_hash,
        }
    }
}

pub(crate) fn effective_network_policy_ref(
    sandbox: &crate::db::SandboxRow,
    policy: &EffectiveNetworkPolicy,
) -> Result<EffectiveNetworkPolicyRef, Status> {
    let scope = if policy.inherited {
        EffectiveNetworkPolicyRefScope::Template
    } else {
        EffectiveNetworkPolicyRefScope::Sandbox
    };
    let owner = if policy.inherited {
        sandbox.template.as_str()
    } else {
        sandbox.id.as_str()
    };
    network_policy_ref(scope, owner, policy)
}

fn network_policy_ref(
    scope: EffectiveNetworkPolicyRefScope,
    owner: &str,
    policy: &EffectiveNetworkPolicy,
) -> Result<EffectiveNetworkPolicyRef, Status> {
    let policy_hash = policy.policy_hash.as_str();
    match policy.authority {
        crate::db::PolicyAuthority::Cluster => {
            EffectiveNetworkPolicyRef::cluster(scope, owner, policy.generation, policy_hash)
        }
        crate::db::PolicyAuthority::Local => {
            EffectiveNetworkPolicyRef::local(scope, owner, policy_hash)
        }
    }
    .map_err(|error| {
        Status::internal(format!(
            "effective network policy ref construction failed: {error}"
        ))
    })
}

/// The refusal of a guarded inheriting Create or pool adoption whose
/// template default on this node is under local authority while its hint is
/// a cluster policy.
pub(crate) const LOCAL_TEMPLATE_DEFAULT: &str = "the node's template default network policy is under local authority, so a sandbox inheriting it can't hold the cluster policy the expected policy reference names";

/// Refuses a guarded request that would inherit a template default under
/// local authority while its `hint` is a cluster policy. `checked` is the
/// default the hint was checked against, and `stored` the authority the new
/// row would be stored under; either being local refuses. Such a sandbox
/// would hold the local default, not the cluster policy its reference
/// names, so every later Start with that reference would be refused, and a
/// row stored under local authority takes no later cluster write. The
/// refusal carries no policy reference mismatch marker, so no refresh is
/// sent: refreshing the sandbox's policy can't help while the node's
/// default stays under local authority. A request that doesn't inherit
/// (`checked` is none) or isn't guarded is unchanged.
pub(crate) fn refuse_guarded_local_default(
    guarded: bool,
    checked: Option<&EffectiveNetworkPolicy>,
    stored: crate::db::PolicyAuthority,
    hint: &EffectiveNetworkPolicy,
) -> Result<(), Status> {
    use crate::db::PolicyAuthority::{Cluster, Local};
    match checked {
        Some(checked)
            if guarded
                && hint.authority == Cluster
                && (checked.authority == Local || stored == Local) =>
        {
            Err(Status::failed_precondition(LOCAL_TEMPLATE_DEFAULT))
        }
        _ => Ok(()),
    }
}

/// The refusal of a write involving forward rules from a request without an
/// expected policy reference.
pub(crate) const UNGUARDED_FORWARD_RULES: &str =
    "a network policy change involving forward rules needs an expected policy reference";

/// Refuses an unguarded Create or pool adoption whose override or template
/// hint has forward rules, each checked on its own: nothing vouches that they
/// reached Sandbox Manager whole. Decoding refuses them first while
/// [`ACCEPTS_EGRESS_FORWARD_RULES`] is false. The override is read undecoded,
/// since a requested-ID reuse never applies it.
pub(crate) fn refuse_unguarded_forward_rules(
    guarded: bool,
    policy_override: Option<&NetworkPolicyProto>,
    hint: Option<&EffectiveNetworkPolicy>,
) -> Result<(), Status> {
    let has_rules = policy_override.is_some_and(|policy| !policy.egress_forward_rules.is_empty())
        || hint.is_some_and(|hint| hint.policy.has_egress_forward_rules());
    if !guarded && has_rules {
        return Err(
            pplx_space_sbx_mgr_client::unguarded_forward_rules_refusal_status(
                Status::failed_precondition(UNGUARDED_FORWARD_RULES),
            ),
        );
    }
    Ok(())
}

/// The policy reference a request expects, or `None` for an unguarded
/// request.
pub(crate) fn expected_policy_ref(
    value: &str,
) -> Result<Option<EffectiveNetworkPolicyRef>, Status> {
    if value.is_empty() {
        return Ok(None);
    }
    value
        .parse()
        .map(Some)
        .map_err(|error| Status::invalid_argument(format!("expected_policy_ref: {error}")))
}

/// An inheriting request's expected reference names the template default it
/// was sent as its hint, which the default Sandbox Manager serves is checked
/// against separately. A reference to another default, as when the template
/// changed between the caller's reads of the cluster, is a template-policy
/// dependency status the caller retries.
pub(crate) fn require_reference_to_hint(
    template: &str,
    hint: Option<&EffectiveNetworkPolicy>,
    reference: &EffectiveNetworkPolicyRef,
) -> Result<(), Status> {
    let Some(hint) = hint else {
        return Err(Status::invalid_argument(
            "expected_policy_ref on an inheriting request needs the expected template default",
        ));
    };
    if network_policy_ref(EffectiveNetworkPolicyRefScope::Template, template, hint)? != *reference {
        return Err(
            pplx_space_sbx_mgr_client::template_policy_dependency_status(Status::unavailable(
                "expected_policy_ref doesn't name the expected template default; retry",
            )),
        );
    }
    Ok(())
}

/// The policy digest an adoption expects, in lowercase hex, or `None` for an
/// unguarded adoption.
pub(crate) fn expected_policy_sha256(value: &str) -> Result<Option<String>, Status> {
    if value.is_empty() {
        return Ok(None);
    }
    if value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Ok(Some(value.to_ascii_lowercase()));
    }
    Err(Status::invalid_argument(
        "expected_policy_sha256 is not a hex SHA-256 digest",
    ))
}

/// Refuses a guarded adoption whose network policy isn't the one its
/// expected digest names.
pub(crate) fn require_policy_digest(expected: &str, policy: &NetworkPolicy) -> Result<(), Status> {
    if network_policy_hash(policy) != expected {
        return Err(pplx_space_sbx_mgr_client::policy_ref_mismatch_status(
            Status::failed_precondition(
                "expected_policy_sha256 doesn't match the adoption's network policy",
            ),
        ));
    }
    Ok(())
}

/// A guarded Create's reference names the policy the request carries: its
/// override as the row will store it, owned by the requested sandbox, or the
/// template default it was sent as its hint.
pub(super) fn require_create_policy_ref(
    req: &pplx_space_sbx_mgr_client::proto::CreateRequest,
    requested_id: Option<uuid::Uuid>,
    hint: Option<&EffectiveNetworkPolicy>,
    reference: &EffectiveNetworkPolicyRef,
) -> Result<(), Status> {
    let Some(policy) = optional_network_policy_from_proto(req.network_policy.as_ref())? else {
        return require_reference_to_hint(&req.template, hint, reference);
    };
    let authority = crate::db::PolicyAuthority::try_from(req.network_policy_authority)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let generation = super::network_runtime::create_network_policy_generation(
        Some(&policy),
        req.network_policy_generation,
        authority,
    );
    // The store keeps a cluster generation as an `i64`, and a reference must
    // name the generation it stores.
    if authority == crate::db::PolicyAuthority::Cluster && i64::try_from(generation).is_err() {
        return Err(Status::invalid_argument(
            "network_policy_generation is beyond the largest generation Sandbox Manager stores",
        ));
    }
    let Some(id) = requested_id else {
        return Err(Status::invalid_argument(
            "expected_policy_ref on a create with a network policy needs sandbox_id",
        ));
    };
    let policy = EffectiveNetworkPolicy::new(policy, generation, authority, false);
    let expected = match seed_template_ref(&req.template, &policy, reference)? {
        Some(seed) => seed,
        None => network_policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &id.to_string(),
            &policy,
        )?,
    };
    if expected != *reference {
        return Err(pplx_space_sbx_mgr_client::policy_ref_mismatch_status(
            Status::failed_precondition(
                "expected_policy_ref doesn't name the create's network policy",
            ),
        ));
    }
    Ok(())
}

/// A cluster override at generation 0 seeds the template's effective policy
/// below the sandbox's lineage. A template-scope reference is compared with
/// the seed by digest, since the seed doesn't carry the default's generation
/// or authority: this is the reference to `template`'s default with the
/// seed's digest, or `None` when `policy` isn't a seed or `reference` doesn't
/// name a template.
fn seed_template_ref(
    template: &str,
    policy: &EffectiveNetworkPolicy,
    reference: &EffectiveNetworkPolicyRef,
) -> Result<Option<EffectiveNetworkPolicyRef>, Status> {
    let scope = EffectiveNetworkPolicyRefScope::Template;
    if policy.inherited
        || policy.authority != crate::db::PolicyAuthority::Cluster
        || policy.generation != 0
        || reference.scope() != Some(scope)
    {
        return Ok(None);
    }
    match reference.generation() {
        Some(generation) => {
            EffectiveNetworkPolicyRef::cluster(scope, template, generation, &policy.policy_hash)
        }
        None => EffectiveNetworkPolicyRef::local(scope, template, &policy.policy_hash),
    }
    .map(Some)
    .map_err(|error| Status::invalid_argument(format!("template: {error}")))
}

/// Refuses an expected reference on `rpc` of a pool member, which holds no
/// network policy until adoption.
pub(crate) fn refuse_reference_on_pool_member(
    sandbox: &crate::db::SandboxRow,
    rpc: &str,
) -> Result<(), Status> {
    if sandbox.pool_template.is_some() {
        return Err(Status::invalid_argument(format!(
            "expected_policy_ref on a {rpc} of a pool member, which holds no network policy until adoption"
        )));
    }
    Ok(())
}

/// A guarded Start's reference is checked against the policy `sandbox`
/// holds, `held`, since Start carries none, and the reference `held` has is
/// answered. It passes when the two are equal, when `held` is a cluster
/// policy with the same scope and owner at a newer generation (a later
/// write, which the gateway takes from its own pull), or when `held` is a
/// generation-0 seed of the template default the reference names, compared
/// by digest as on Create.
pub(crate) fn require_start_policy_ref(
    sandbox: &crate::db::SandboxRow,
    held: &EffectiveNetworkPolicy,
    reference: &EffectiveNetworkPolicyRef,
) -> Result<EffectiveNetworkPolicyRef, Status> {
    let accepted = effective_network_policy_ref(sandbox, held)?;
    if accepted == *reference || newer_generation_of(&accepted, held, sandbox, reference) {
        return Ok(accepted);
    }
    if seed_template_ref(&sandbox.template, held, reference)?.as_ref() == Some(reference) {
        return Ok(accepted);
    }
    Err(pplx_space_sbx_mgr_client::policy_ref_mismatch_status(
        Status::failed_precondition(
            "expected_policy_ref doesn't name the sandbox's network policy or an earlier generation of it",
        ),
    ))
}

/// Whether `held`, whose reference is `accepted`, is a later cluster
/// generation of the policy `reference` names: same scope and owner, higher
/// generation, any digest.
fn newer_generation_of(
    accepted: &EffectiveNetworkPolicyRef,
    held: &EffectiveNetworkPolicy,
    sandbox: &crate::db::SandboxRow,
    reference: &EffectiveNetworkPolicyRef,
) -> bool {
    let (Some(scope), Some(held_generation), Some(expected_generation), Some(sha256)) = (
        accepted.scope(),
        accepted.generation(),
        reference.generation(),
        reference.sha256(),
    ) else {
        return false;
    };
    let owner = if held.inherited {
        sandbox.template.as_str()
    } else {
        sandbox.id.as_str()
    };
    held_generation > expected_generation
        && EffectiveNetworkPolicyRef::cluster(scope, owner, expected_generation, sha256)
            .is_ok_and(|same_owner| same_owner == *reference)
}

/// Refuses a Start without an expected reference when `held`, the
/// sandbox's persisted policy, is a cluster policy with forward rules: no
/// reference ties the caller's view of the policy to it.
pub(crate) fn refuse_unguarded_start(held: Option<&EffectiveNetworkPolicy>) -> Result<(), Status> {
    if held.is_some_and(|held| {
        held.authority == crate::db::PolicyAuthority::Cluster
            && held.policy.has_egress_forward_rules()
    }) {
        return Err(
            pplx_space_sbx_mgr_client::unguarded_forward_rules_refusal_status(
                Status::failed_precondition(UNGUARDED_START_FORWARD_RULES),
            ),
        );
    }
    Ok(())
}

/// The refusal of a Start without an expected reference of a sandbox whose
/// persisted cluster policy has forward rules.
pub(crate) const UNGUARDED_START_FORWARD_RULES: &str =
    "starting a sandbox whose network policy has forward rules needs an expected policy reference";

/// Checks `default`, which Template Manager gave as `template`'s default,
/// against the reference it gave with it. A Template Manager that predates
/// references gives none, as does one naming a cluster default at generation
/// 0: a default without forward rules is then used as before, and one with
/// them is refused.
pub(crate) fn check_template_default_reference(
    template: &str,
    default: &EffectiveNetworkPolicy,
    reference: &str,
) -> Result<(), Status> {
    if reference.is_empty() {
        if default.policy.has_egress_forward_rules() {
            return Err(Status::failed_precondition(format!(
                "template-manager's default for {template} has forward rules and no policy reference"
            )));
        }
        return Ok(());
    }
    let reference = reference
        .parse::<EffectiveNetworkPolicyRef>()
        .map_err(|error| {
            Status::failed_precondition(format!(
                "template-manager's policy reference for {template} doesn't parse: {error}"
            ))
        })?;
    if network_policy_ref(EffectiveNetworkPolicyRefScope::Template, template, default)? != reference
    {
        return Err(pplx_space_sbx_mgr_client::policy_ref_mismatch_status(
            Status::failed_precondition(format!(
                "template-manager's default for {template} doesn't match its policy reference"
            )),
        ));
    }
    Ok(())
}

pub(crate) fn network_policy_override_from_set_request(
    inherit_template: bool,
    policy: Option<&NetworkPolicyProto>,
) -> Result<Option<NetworkPolicy>, Status> {
    let policy = optional_network_policy_from_proto(policy)?;
    match (inherit_template, policy) {
        (true, None) => Ok(None),
        (false, Some(policy)) => Ok(Some(policy)),
        (true, Some(_)) => Err(Status::invalid_argument(
            "set either inherit_template or policy, not both",
        )),
        (false, None) => Err(Status::invalid_argument(
            "policy is required unless inherit_template is true",
        )),
    }
}

pub(crate) async fn fetch_template_default_network_policy(
    templates: &dyn crate::template_resolver::TemplateResolver,
    template: &str,
) -> Result<EffectiveNetworkPolicy, Status> {
    let mut request =
        tonic::Request::new(pplx_space_template_mgr_client::proto::GetTemplateRequest {
            caller_org_id: None,
            cached_only: false,
            template: Some(pplx_space_template_mgr_client::proto::TemplateRef {
                name: template.to_string(),
                content_hash: None,
                tag: None,
                environment: None,
            }),
            vcpu: None,
            memory_mib: None,
            environment_required: false,
        });
    let scope = pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution;
    scope.attach(&mut request);
    let response = match templates.get_template_on_shared_channel(request).await {
        Ok(response) => {
            scope.observe_response(&response)?;
            response.into_inner()
        }
        Err(error) => {
            return Err(Status::internal(format!(
                "template-manager GetTemplate({template}) failed: {error}"
            )));
        }
    };
    let policy_proto = response.network_policy.as_ref().ok_or_else(|| {
        Status::internal(format!(
            "template-manager GetTemplate({template}) returned no network policy"
        ))
    })?;
    let policy = network_policy_from_proto(policy_proto)?;
    let authority = crate::db::PolicyAuthority::try_from(response.network_policy_authority)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let default =
        EffectiveNetworkPolicy::new(policy, response.network_policy_generation, authority, true);
    check_template_default_reference(template, &default, &response.network_policy_ref)?;
    Ok(default)
}

/// Template Manager's current default for `template`, read from its
/// settings without resolving a build. `None` from a Template Manager that
/// predates the read or holds no settings for the template, which only
/// GetTemplate answers.
pub(crate) async fn read_template_default_network_policy(
    templates: &dyn crate::template_resolver::TemplateResolver,
    template: &str,
) -> Result<Option<EffectiveNetworkPolicy>, Status> {
    let mut request = tonic::Request::new(
        pplx_space_template_mgr_client::proto::GetTemplateNetworkPolicyRequest {
            template: template.to_string(),
        },
    );
    pplx_space_common_grpc::ExpectedGrpcStatus::new(tonic::Code::Unimplemented).mark(&mut request);
    let response = match templates.get_template_network_policy(request).await {
        Ok(response) => response.into_inner(),
        Err(status)
            if matches!(
                status.code(),
                tonic::Code::Unimplemented | tonic::Code::NotFound
            ) =>
        {
            return Ok(None);
        }
        Err(error) => {
            return Err(Status::internal(format!(
                "template-manager GetTemplateNetworkPolicy({template}) failed: {error}"
            )));
        }
    };
    let default = template_network_policy_from_proto(
        response.network_policy.as_ref(),
        response.network_policy_generation,
        response.network_policy_authority,
    )?
    .ok_or_else(|| {
        Status::internal(format!(
            "template-manager GetTemplateNetworkPolicy({template}) returned no network policy"
        ))
    })?;
    check_template_default_reference(template, &default, &response.network_policy_ref)?;
    Ok(Some(default))
}

#[derive(Clone)]
pub(crate) struct TemplateNetworkPolicyCache {
    inner: Arc<tokio::sync::Mutex<TemplateNetworkPolicyCacheState>>,
    changes: tokio::sync::broadcast::Sender<String>,
    fetch_slots: Arc<tokio::sync::Semaphore>,
    shutdown_token: tokio_util::sync::CancellationToken,
    task_tracker: tokio_util::task::TaskTracker,
    templates: Arc<dyn crate::template_resolver::TemplateResolver>,
}

#[derive(Default)]
struct TemplateNetworkPolicyCacheState {
    // Only owner reads populate this disposable cache. Hints are preconditions,
    // and notifications invalidate; neither creates a retained authority floor.
    cached: BTreeMap<String, CachedTemplateNetworkPolicy>,
    pending_fetches: BTreeMap<String, PendingTemplateNetworkPolicy>,
    /// Writes to `cached` so far. A lookup notes it before asking Template
    /// Manager, to tell whether an entry was written after it asked.
    writes: u64,
    /// The latest write among entries evicted younger than the read wait,
    /// which a read in flight may still need to be ordered against.
    evicted_through: u64,
}

const TEMPLATE_NETWORK_POLICY_CACHE_CAPACITY: usize = 1024;
type PolicyFetch = BoxFuture<'static, Result<EffectiveNetworkPolicy, Status>>;

struct PendingTemplateNetworkPolicy {
    fetch: WeakShared<PolicyFetch>,
    claim: Arc<PolicyFetchClaim>,
}

struct PolicyFetchClaim {
    invalidated: tokio_util::sync::CancellationToken,
    asked_after: u64,
}

struct CachedTemplateNetworkPolicy {
    /// `None` after a change notification, or after overlapping lookups
    /// answered differently: a miss that still orders later answers.
    policy: Option<EffectiveNetworkPolicy>,
    written: u64,
    refresh_after: tokio::time::Instant,
}

impl TemplateNetworkPolicyCache {
    pub(crate) fn new(
        shutdown_token: tokio_util::sync::CancellationToken,
        task_tracker: tokio_util::task::TaskTracker,
        templates: Arc<dyn crate::template_resolver::TemplateResolver>,
    ) -> Self {
        Self {
            inner: Arc::default(),
            changes: tokio::sync::broadcast::channel(TEMPLATE_NETWORK_POLICY_CHANGES_CAPACITY).0,
            fetch_slots: Arc::new(tokio::sync::Semaphore::new(
                TEMPLATE_NETWORK_POLICY_FETCH_CAPACITY,
            )),
            shutdown_token,
            task_tracker,
            templates,
        }
    }

    /// Resolve within five seconds, including capacity admission. A timeout or
    /// caller cancellation leaves an admitted, tracked fetch running.
    pub(crate) async fn get_or_fetch(
        &self,
        template: &str,
    ) -> Result<EffectiveNetworkPolicy, Status> {
        let deadline = tokio::time::Instant::now() + TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT;
        let templates = Arc::clone(&self.templates);
        self.get_or_fetch_with_until(
            template,
            |template| async move {
                // The read needs no build. GetTemplate, which resolves one,
                // answers when the read can't, but not in place of a default
                // that answered and doesn't match its reference.
                match read_template_default_network_policy(templates.as_ref(), &template).await {
                    Ok(Some(policy)) => Ok(policy),
                    Ok(None) => {
                        fetch_template_default_network_policy(templates.as_ref(), &template).await
                    }
                    Err(error) if pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error) => {
                        Err(error)
                    }
                    Err(error) => {
                        tracing::debug!(%error, template, "template policy read failed; asking GetTemplate");
                        fetch_template_default_network_policy(templates.as_ref(), &template).await
                    }
                }
            },
            deadline,
        )
        .await
        .map(|(policy, _changes)| policy)
    }

    /// Create/Adopt may lead the owner's independently reconciled Cluster policy.
    /// Refuse admission until the owner meets the hint instead of installing it.
    /// An inheriting caller gets the owner's policy it was checked against,
    /// which may be newer than the hint. See [`Self::check_hint`].
    pub(crate) async fn require_hint(
        &self,
        template: &str,
        hint: &EffectiveNetworkPolicy,
        inherits_template: bool,
    ) -> Result<Option<EffectiveNetworkPolicy>, Status> {
        if !inherits_template {
            return Ok(None);
        }
        let deadline = tokio::time::Instant::now() + TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT;
        let (policy, _changes) = self.check_hint(template, hint, deadline).await?;
        Ok(Some(policy))
    }

    /// Check `hint` against the policy Template Manager serves now, read
    /// without a build, which becomes the cached default. A Template Manager
    /// without that read is asked through the cache, in what is left of the
    /// wait until `deadline`. Returns the policy the hint was checked against,
    /// with the change notifications since it was asked for.
    pub(crate) async fn check_hint(
        &self,
        template: &str,
        hint: &EffectiveNetworkPolicy,
        deadline: tokio::time::Instant,
    ) -> Result<(EffectiveNetworkPolicy, TemplatePolicyChanges), Status> {
        let (policy, changes, cached) = match self.read_current(template, deadline).await? {
            Some((policy, changes)) => (policy, changes, false),
            None => {
                // The read was just refused, so only GetTemplate is asked.
                let templates = Arc::clone(&self.templates);
                let (policy, changes) = self
                    .get_or_fetch_with_until(
                        template,
                        |template| async move {
                            fetch_template_default_network_policy(templates.as_ref(), &template)
                                .await
                        },
                        deadline,
                    )
                    .await?;
                (policy, changes, true)
            }
        };
        let result = require_template_policy_hint(&policy, hint);
        if cached && result.is_err() {
            // A failed precondition must not pin a stale cache entry until TTL.
            // A fresh read already replaced it.
            self.invalidate(template).await;
        }
        result
            .map(|()| (policy, changes))
            .map_err(pplx_space_sbx_mgr_client::template_policy_dependency_status)
    }

    /// [`read_template_default_network_policy`] until `deadline`, kept as the
    /// cached default as [`TemplateNetworkPolicyCacheState::publish`] allows,
    /// with the change notifications since it was asked for. Errors carry the
    /// template-policy dependency marker.
    async fn read_current(
        &self,
        template: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Option<(EffectiveNetworkPolicy, TemplatePolicyChanges)>, Status> {
        use crate::metrics::reconcile::{NetworkPolicyWaitOutcome, NetworkPolicyWaitPath};
        let mut observation = crate::metrics::reconcile::network_policy_wait();
        observation.set_path(NetworkPolicyWaitPath::Read);
        // A read is kept or dropped before the deadline, which `write` relies
        // on to order it; `timeout_at` alone still accepts an answer ready as
        // the deadline passes. One the cache can't keep may predate a change,
        // so it is read again rather than answered. Each read watches for
        // changes from the write it asks after, so a notification it was read
        // past isn't reported as one it missed.
        let result = tokio::time::timeout_at(deadline, async {
            loop {
                let (asked_after, changes) = {
                    let state = self.inner.lock().await;
                    if tokio::time::Instant::now() >= deadline {
                        return None;
                    }
                    (state.writes, self.watch_changes())
                };
                let read =
                    read_template_default_network_policy(self.templates.as_ref(), template).await;
                // An answer as the wait ends is dropped, so a refusal leaves
                // no fallback to answer from the cache after the wait.
                if tokio::time::Instant::now() >= deadline {
                    return None;
                }
                let read = match read {
                    Ok(Some(read)) => read,
                    Ok(None) => return Some(Ok(None)),
                    Err(error) => return Some(Err(error)),
                };
                let mut state = self.inner.lock().await;
                if tokio::time::Instant::now() >= deadline {
                    return None;
                }
                if state.publish(template, asked_after, read.clone()) {
                    return Some(Ok(Some((read, changes))));
                }
            }
        })
        .await
        .ok()
        .flatten();
        observation.finish(match &result {
            Some(Ok(_)) => NetworkPolicyWaitOutcome::Success,
            Some(Err(_)) => NetworkPolicyWaitOutcome::Error,
            None => NetworkPolicyWaitOutcome::Timeout,
        });
        result
            .unwrap_or_else(|| {
                tracing::warn!(template, "template policy read timed out");
                Err(Status::deadline_exceeded("template policy read timed out"))
            })
            .map_err(pplx_space_sbx_mgr_client::template_policy_dependency_status)
    }

    /// Whether the cache still holds `checked`, which it kept, as
    /// `template`'s default. Only a lookup that asked after `checked` was
    /// kept can replace it, so another default is newer. An emptied, dropped
    /// or expired entry may predate a newer one, so it doesn't count. It
    /// never waits on Template Manager.
    pub(crate) async fn still_holds(
        &self,
        template: &str,
        checked: &EffectiveNetworkPolicy,
    ) -> bool {
        self.cached(template)
            .await
            .is_some_and(|cached| same_default(&cached, checked))
    }

    /// The unexpired default the cache holds for `template`, without waiting
    /// on Template Manager.
    pub(crate) async fn cached(&self, template: &str) -> Option<EffectiveNetworkPolicy> {
        self.inner
            .lock()
            .await
            .cached
            .get(template)
            .filter(|cached| tokio::time::Instant::now() < cached.refresh_after)
            .and_then(|cached| cached.policy.clone())
    }

    /// Change notifications from now on, so an update can tell whether the
    /// default it checked was replaced while it waited.
    fn watch_changes(&self) -> TemplatePolicyChanges {
        TemplatePolicyChanges(self.changes.subscribe())
    }

    /// Template Manager changed `template`'s default: tell watching updates
    /// and drop the cached copy.
    pub(crate) async fn template_changed(&self, template: &str) {
        // One step under the cache lock: a watcher either sees the
        // notification or subscribed after the entry was invalidated.
        let mut state = self.inner.lock().await;
        state.invalidate(template);
        // Without a watcher the send has no receiver, which is fine.
        let _unwatched = self.changes.send(template.to_string());
    }

    #[cfg(test)]
    pub(super) async fn get_or_fetch_with<F, Fut>(
        &self,
        template: &str,
        fetch: F,
    ) -> Result<EffectiveNetworkPolicy, Status>
    where
        F: FnOnce(String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<EffectiveNetworkPolicy, Status>> + Send,
    {
        self.get_or_fetch_with_until(
            template,
            fetch,
            tokio::time::Instant::now() + TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT,
        )
        .await
        .map(|(policy, _changes)| policy)
    }

    /// The cached default for `template`, or `fetch`'s, waiting only until
    /// `deadline`, with the change notifications since the cache answered or
    /// the lookup that answered was joined or started. An answer at or after
    /// `deadline` is refused; a fetch it started still completes and is
    /// cached.
    async fn get_or_fetch_with_until<F, Fut>(
        &self,
        template: &str,
        fetch: F,
        deadline: tokio::time::Instant,
    ) -> Result<(EffectiveNetworkPolicy, TemplatePolicyChanges), Status>
    where
        F: FnOnce(String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<EffectiveNetworkPolicy, Status>> + Send,
    {
        use crate::metrics::reconcile::NetworkPolicyWaitOutcome;
        let mut observation = crate::metrics::reconcile::network_policy_wait();
        // `timeout_at` still accepts an answer ready as the deadline passes,
        // or found ready when the task resumes after it; that one is refused.
        let result = tokio::time::timeout_at(
            deadline,
            self.resolve_with(template, fetch, &mut observation),
        )
        .await
        .ok()
        .filter(|_| tokio::time::Instant::now() < deadline);
        observation.finish(match &result {
            Some(Ok(_)) => NetworkPolicyWaitOutcome::Success,
            Some(Err(_)) => NetworkPolicyWaitOutcome::Error,
            None => NetworkPolicyWaitOutcome::Timeout,
        });
        result
            .unwrap_or_else(|| {
                tracing::warn!(template, "template policy foreground resolution timed out");
                Err(Status::deadline_exceeded("template policy wait timed out"))
            })
            .map_err(|status| {
                // Manager shutdown is still a worker readiness failure. An owner
                // fetch or admission constraint is not worker-health evidence.
                if self.shutdown_token.is_cancelled() {
                    status
                } else {
                    pplx_space_sbx_mgr_client::template_policy_dependency_status(status)
                }
            })
    }

    async fn resolve_with<F, Fut>(
        &self,
        template: &str,
        fetch: F,
        observation: &mut crate::metrics::reconcile::NetworkPolicyWait,
    ) -> Result<(EffectiveNetworkPolicy, TemplatePolicyChanges), Status>
    where
        F: FnOnce(String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<EffectiveNetworkPolicy, Status>> + Send,
    {
        use crate::metrics::reconcile::NetworkPolicyWaitPath;
        let mut permit = None;
        loop {
            let mut state = self.inner.lock().await;
            state
                .pending_fetches
                .retain(|_, pending| pending.fetch.upgrade().is_some());
            if self.shutdown_token.is_cancelled() {
                return Err(Status::unavailable(
                    "template policy cache is shutting down",
                ));
            }
            if let Some(cached) = state.cached.get(template)
                && tokio::time::Instant::now() < cached.refresh_after
                && let Some(policy) = &cached.policy
            {
                observation.set_path(NetworkPolicyWaitPath::Cached);
                return Ok((policy.clone(), self.watch_changes()));
            }
            observation.set_path(NetworkPolicyWaitPath::Fetch);
            // A notification after this ends the lookup, so a watcher
            // subscribed now sees every one its answer could predate.
            if let Some(pending) = state.pending_fetches.get(template)
                && let Some(fetch) = pending.fetch.upgrade()
            {
                let changes = self.watch_changes();
                drop(state);
                drop(permit);
                return fetch.await.map(|policy| (policy, changes));
            }
            let Some(permit) = permit.take() else {
                // Never hold the cache lock while waiting for capacity. Recheck
                // both cache and same-key ownership after acquiring a slot.
                drop(state);
                permit = Some(tokio::select! {
                    biased;
                    _ = self.shutdown_token.cancelled() =>
                        return Err(Status::unavailable("template policy cache is shutting down")),
                    permit = Arc::clone(&self.fetch_slots).acquire_owned() =>
                        permit.map_err(|_| Status::unavailable("template policy capacity closed"))?,
                });
                continue;
            };
            let claim = Arc::new(PolicyFetchClaim {
                invalidated: tokio_util::sync::CancellationToken::new(),
                asked_after: state.writes,
            });
            let owner_claim = Arc::clone(&claim);
            let cache = self.clone();
            let shutdown = self.shutdown_token.clone();
            let fetch_template = template.to_string();
            let pending = async move {
                use crate::metrics::reconcile::NetworkPolicyFetchOutcome;
                let started = std::time::Instant::now();
                let (result, outcome) = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => (
                        Err(Status::unavailable("template policy cache is shutting down")),
                        NetworkPolicyFetchOutcome::Shutdown,
                    ),
                    _ = owner_claim.invalidated.cancelled() => (
                        Err(Status::unavailable("template policy changed during fetch; retry")),
                        NetworkPolicyFetchOutcome::Notification,
                    ),
                    result = tokio::time::timeout(TEMPLATE_NETWORK_POLICY_FETCH_TIMEOUT, fetch(fetch_template.clone())) => {
                        match result {
                            Ok(result) => {
                                let outcome = if result.is_ok() {
                                    NetworkPolicyFetchOutcome::Success
                                } else {
                                    NetworkPolicyFetchOutcome::Error
                                };
                                (result, outcome)
                            }
                            Err(_) => (
                                Err(Status::deadline_exceeded("template policy fetch timed out")),
                                NetworkPolicyFetchOutcome::Timeout,
                            ),
                        }
                    }
                };
                crate::metrics::reconcile::network_policy_fetch(outcome, started);
                cache.complete_fetch(fetch_template, &owner_claim, result).await
            }.boxed().shared();
            let Some(weak) = pending.downgrade() else {
                return Err(Status::internal("template policy fetch already completed"));
            };
            state.pending_fetches.insert(
                template.to_string(),
                PendingTemplateNetworkPolicy { fetch: weak, claim },
            );
            let owner = pending.clone();
            self.task_tracker.spawn(async move {
                // Also bound ready Shared owners waiting for their first poll.
                let _permit = permit;
                if let Err(error) = owner.await {
                    tracing::debug!(%error, "template policy background fetch ended without a policy");
                }
            });
            let changes = self.watch_changes();
            drop(state);
            return pending.await.map(|policy| (policy, changes));
        }
    }

    pub(crate) async fn invalidate(&self, template: &str) {
        self.inner.lock().await.invalidate(template);
    }

    async fn complete_fetch(
        &self,
        template: String,
        claim: &Arc<PolicyFetchClaim>,
        result: Result<EffectiveNetworkPolicy, Status>,
    ) -> Result<EffectiveNetworkPolicy, Status> {
        let mut state = self.inner.lock().await;
        if !state
            .pending_fetches
            .get(&template)
            .is_some_and(|pending| Arc::ptr_eq(&pending.claim, claim))
        {
            return Err(Status::unavailable("template policy fetch superseded"));
        }
        state.pending_fetches.remove(&template);
        if claim.invalidated.is_cancelled() {
            return Err(Status::unavailable(
                "template policy changed during fetch; retry",
            ));
        }
        let policy = result?;
        // `write` keeps this template's entries written since the fetch
        // asked, so a missing one wasn't: unrelated evictions don't order it.
        if !state.publish_since(&template, claim.asked_after, 0, policy.clone()) {
            return Err(Status::unavailable(
                "template policy changed during fetch; retry",
            ));
        }
        Ok(policy)
    }
}

impl TemplateNetworkPolicyCacheState {
    fn invalidate(&mut self, template: &str) {
        self.write(template, None);
        if let Some(pending) = self.pending_fetches.get(template) {
            // Keep identity until completion: eviction cannot mint a parallel
            // owner, and cancelled results cannot reach either cache or callers.
            pending.claim.invalidated.cancel();
        }
    }

    /// Keep `policy`, which Template Manager gave a read that asked after
    /// write `asked_after`, unless `template` was written since. Lookups that
    /// overlapped can be answered in either order, so a matching answer stands
    /// and a differing one leaves nothing cached until a lookup asks again.
    /// Returns whether `policy` is still the newest default known. A read
    /// isn't tracked, so its template's entry may have been evicted since it
    /// asked, as `evicted_through` records.
    fn publish(
        &mut self,
        template: &str,
        asked_after: u64,
        policy: EffectiveNetworkPolicy,
    ) -> bool {
        self.publish_since(template, asked_after, self.evicted_through, policy)
    }

    /// [`Self::publish`] for a lookup whose template may have been written
    /// as late as `written_if_absent` when it has no entry.
    fn publish_since(
        &mut self,
        template: &str,
        asked_after: u64,
        written_if_absent: u64,
        policy: EffectiveNetworkPolicy,
    ) -> bool {
        let current = self.cached.get(template);
        let written = current.map_or(written_if_absent, |cached| cached.written);
        if written <= asked_after {
            self.write(template, Some(policy));
            return true;
        }
        let cached = current.and_then(|cached| cached.policy.as_ref());
        let matches = cached.is_some_and(|cached| same_default(cached, &policy));
        // Clear a differing default. An empty entry already orders later
        // answers; writing it again would refuse other lookups' retries.
        if !matches && cached.is_some() {
            self.write(template, None);
        }
        matches
    }

    /// Record `template`'s default, or that none is known, for the TTL,
    /// making room by evicting the entry closest to expiry.
    ///
    /// An entry stays while a fetch of its template that asked before it was
    /// written is pending, so [`Self::publish`] can order the fetch's answer.
    /// A read is kept or dropped within the read wait, which is shorter than
    /// the TTL. Eviction prefers entries older than that wait; evicting a
    /// younger one raises `evicted_through`, which then orders reads of
    /// templates without an entry.
    fn write(&mut self, template: &str, policy: Option<EffectiveNetworkPolicy>) {
        let now = tokio::time::Instant::now();
        let pending = &self.pending_fetches;
        let orders_a_fetch = |name: &String, cached: &CachedTemplateNetworkPolicy| {
            pending
                .get(name)
                .is_some_and(|pending| pending.claim.asked_after < cached.written)
        };
        self.cached
            .retain(|name, cached| cached.refresh_after > now || orders_a_fetch(name, cached));
        let older_than_a_read =
            now + TEMPLATE_NETWORK_POLICY_CACHE_TTL - TEMPLATE_NETWORK_POLICY_WAIT_TIMEOUT;
        if self.cached.len() >= TEMPLATE_NETWORK_POLICY_CACHE_CAPACITY
            && !self.cached.contains_key(template)
            && let Some((oldest, young)) = self
                .cached
                .iter()
                .filter(|(name, cached)| !orders_a_fetch(name, cached))
                .min_by_key(|(_, cached)| cached.refresh_after)
                .map(|(name, cached)| {
                    let young = cached.refresh_after > older_than_a_read;
                    (name.clone(), young.then_some(cached.written))
                })
        {
            // ponytail: a burst of more distinct templates than the capacity
            // within the read wait makes reads of templates without an entry
            // that asked before it read again.
            self.cached.remove(&oldest);
            if let Some(written) = young {
                self.evicted_through = self.evicted_through.max(written);
            }
        }
        self.writes += 1;
        self.cached.insert(
            template.to_string(),
            CachedTemplateNetworkPolicy {
                policy,
                written: self.writes,
                refresh_after: now + TEMPLATE_NETWORK_POLICY_CACHE_TTL,
            },
        );
    }
}

/// Whether two answers for a template name the same default.
fn same_default(a: &EffectiveNetworkPolicy, b: &EffectiveNetworkPolicy) -> bool {
    a.authority == b.authority && a.generation == b.generation && a.policy_hash == b.policy_hash
}

/// Change notifications since [`TemplateNetworkPolicyCache::watch_changes`].
pub(crate) struct TemplatePolicyChanges(tokio::sync::broadcast::Receiver<String>);

impl TemplatePolicyChanges {
    /// Whether a change notification for `template` arrived. A watcher that
    /// fell too far behind to tell answers yes. It never waits.
    pub(crate) fn changed(&mut self, template: &str) -> bool {
        use tokio::sync::broadcast::error::TryRecvError;
        loop {
            match self.0.try_recv() {
                Ok(changed) if changed == template => return true,
                Ok(_) => {}
                Err(TryRecvError::Lagged(_)) => return true,
                Err(TryRecvError::Empty | TryRecvError::Closed) => return false,
            }
        }
    }
}

fn require_template_policy_hint(
    source: &EffectiveNetworkPolicy,
    hint: &EffectiveNetworkPolicy,
) -> Result<(), Status> {
    use crate::db::PolicyAuthority::{Cluster, Local};
    match (source.authority, hint.authority) {
        (Local, Cluster) => Ok(()),
        (Local, Local) if source.policy_hash == hint.policy_hash => Ok(()),
        (_, Local) => Err(Status::failed_precondition(
            "local template policy hint differs from template-manager; update the owner first",
        )),
        (Cluster, Cluster) if source.generation < hint.generation => Err(Status::unavailable(
            "template-manager has not reconciled the requested template policy generation; retry",
        )),
        (Cluster, Cluster)
            if source.generation == hint.generation && source.policy_hash != hint.policy_hash =>
        {
            Err(Status::failed_precondition(
                "template policy hint conflicts with template-manager at the same generation",
            ))
        }
        (Cluster, Cluster) => Ok(()),
    }
}

#[derive(Clone, Default)]
pub(crate) struct NetworkPolicyReconcileQueue {
    inner: Arc<Mutex<NetworkPolicyReconcileQueueState>>,
    notify: Arc<tokio::sync::Notify>,
}

#[derive(Default)]
struct NetworkPolicyReconcileQueueState {
    pending: VecDeque<String>,
    retry_after: BTreeMap<String, NetworkPolicyRetryEntry>,
    attempts: BTreeMap<String, u32>,
    dead: std::collections::BTreeSet<String>,
    active: BTreeMap<String, uuid::Uuid>,
    /// The latest traced enqueuer's `traceparent` per sandbox, which the next
    /// attempt links to.
    origins: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct NetworkPolicyReconcileAttempt {
    pub sandbox_id: String,
    identity: uuid::Uuid,
}

#[derive(Clone, Copy)]
struct NetworkPolicyRetryEntry {
    deadline: tokio::time::Instant,
}

const NETWORK_POLICY_RECONCILE_MAX_ATTEMPTS: u32 = 16;
const NETWORK_POLICY_RECONCILE_MAX_RETRY_DELAY: Duration = Duration::from_secs(300);
const NETWORK_POLICY_RECONCILE_FACET: &str = "network-policy";

impl NetworkPolicyReconcileQueue {
    #[allow(
        clippy::expect_used,
        reason = "Queue lock protects only owned collections; no caller callbacks run while held"
    )]
    fn state(&self) -> std::sync::MutexGuard<'_, NetworkPolicyReconcileQueueState> {
        self.inner
            .lock()
            .expect("network policy queue invariant mutex poisoned")
    }

    pub(crate) fn retire(&self, sandbox_id: &str) {
        let mut state = self.state();
        state.pending.retain(|pending| pending != sandbox_id);
        state.retry_after.remove(sandbox_id);
        state.attempts.remove(sandbox_id);
        state.dead.remove(sandbox_id);
        state.active.remove(sandbox_id);
        state.origins.remove(sandbox_id);
        drop(state);
        self.emit_metrics();
    }

    /// Coalesced requests share one attempt, which links to the latest,
    /// except that an unsampled request's context never replaces a sampled
    /// one, as a node reconcile ref's does not.
    fn remember_origin(state: &mut NetworkPolicyReconcileQueueState, sandbox_id: &str) {
        let Some(origin) = pplx_space_observability::trace_propagation::current_traceparent()
        else {
            return;
        };
        let kept = match state.origins.get(sandbox_id) {
            Some(saved) => {
                pplx_space_observability::sampled_origins_first([origin.as_str(), saved.as_str()])
                    .first()
                    .map(|kept| (*kept).to_owned())
            }
            None => Some(origin),
        };
        if let Some(kept) = kept {
            state.origins.insert(sandbox_id.to_owned(), kept);
        }
    }

    pub(crate) fn enqueue(&self, sandbox_id: impl Into<String>) -> bool {
        let sandbox_id = sandbox_id.into();
        let inserted = {
            let mut state = self.state();
            Self::remember_origin(&mut state, &sandbox_id);
            state.retry_after.remove(&sandbox_id);
            state.attempts.remove(&sandbox_id);
            state.dead.remove(&sandbox_id);
            if state.pending.contains(&sandbox_id) {
                false
            } else {
                state.pending.push_back(sandbox_id);
                true
            }
        };
        self.emit_metrics();
        self.notify.notify_one();
        inserted
    }

    /// Queue `sandbox_id` for a request that says nothing new about its
    /// desired policy, such as a gateway pull before the gateway confirms.
    /// Unlike [`Self::enqueue`], it keeps the retry count, and it leaves a
    /// sandbox that is already queued, waiting for a retry or dead-lettered
    /// as it is, so a gateway that keeps failing to install doesn't reset the
    /// backoff every time it pulls.
    pub(crate) fn enqueue_keeping_backoff(&self, sandbox_id: impl Into<String>) -> bool {
        let sandbox_id = sandbox_id.into();
        let inserted = {
            let mut state = self.state();
            Self::remember_origin(&mut state, &sandbox_id);
            let waiting = state.pending.contains(&sandbox_id)
                || state.retry_after.contains_key(&sandbox_id)
                || state.dead.contains(&sandbox_id);
            if !waiting {
                state.pending.push_back(sandbox_id);
            }
            !waiting
        };
        if inserted {
            self.emit_metrics();
            self.notify.notify_one();
        }
        inserted
    }

    #[cfg(test)]
    fn enqueue_retry(&self, sandbox_id: String, base_delay: Duration) {
        let should_notify = {
            let mut state = self.state();
            Self::enqueue_retry_locked(&mut state, sandbox_id, base_delay)
        };
        self.emit_metrics();
        if should_notify {
            self.notify.notify_one();
        }
    }

    fn enqueue_retry_locked(
        state: &mut NetworkPolicyReconcileQueueState,
        sandbox_id: String,
        base_delay: Duration,
    ) -> bool {
        state.pending.retain(|pending| pending != &sandbox_id);
        let attempts = state
            .attempts
            .get(&sandbox_id)
            .copied()
            .unwrap_or(0)
            .saturating_add(1);
        if attempts >= NETWORK_POLICY_RECONCILE_MAX_ATTEMPTS {
            state.retry_after.remove(&sandbox_id);
            state.attempts.remove(&sandbox_id);
            state.dead.insert(sandbox_id);
            pplx_space_reconcile_metrics::queue_dead_letter(NETWORK_POLICY_RECONCILE_FACET);
            false
        } else {
            state.attempts.insert(sandbox_id.clone(), attempts);
            let delay = retry_delay(base_delay, attempts);
            let deadline = tokio::time::Instant::now() + delay;
            let next_entry = NetworkPolicyRetryEntry { deadline };
            match state.retry_after.get_mut(&sandbox_id) {
                Some(existing) if deadline < existing.deadline => {
                    *existing = next_entry;
                    true
                }
                Some(_) => false,
                None => {
                    state.retry_after.insert(sandbox_id, next_entry);
                    true
                }
            }
        }
    }

    fn has_pending(&self) -> bool {
        !self.state().pending.is_empty()
    }

    pub(crate) fn take_pending(
        &self,
        in_flight: &std::collections::BTreeSet<&str>,
        limit: usize,
    ) -> Vec<NetworkPolicyReconcileAttempt> {
        let mut state = self.state();
        std::iter::from_fn(|| {
            let index = state
                .pending
                .iter()
                .position(|sandbox_id| !in_flight.contains(sandbox_id.as_str()))?;
            let sandbox_id = state.pending.remove(index)?;
            let identity = uuid::Uuid::now_v7();
            state.active.insert(sandbox_id.clone(), identity);
            Some(NetworkPolicyReconcileAttempt {
                sandbox_id,
                identity,
            })
        })
        .take(limit)
        .collect()
    }

    /// The context of the traced request that last queued this sandbox, if
    /// one did since its previous attempt started.
    pub(crate) fn take_origin(&self, sandbox_id: &str) -> Option<String> {
        self.state().origins.remove(sandbox_id)
    }

    #[cfg(test)]
    pub(crate) fn drain_pending(&self) -> std::collections::BTreeSet<String> {
        let mut state = self.state();
        state.pending.drain(..).collect()
    }

    pub(crate) fn promote_due_retries(&self, now: tokio::time::Instant) -> usize {
        let mut due = Vec::new();
        {
            let state = self.state();
            for (sandbox_id, entry) in &state.retry_after {
                if entry.deadline <= now {
                    due.push(sandbox_id.clone());
                }
            }
        }
        if due.is_empty() {
            return 0;
        }

        let mut state = self.state();
        let mut promoted = 0;
        for sandbox_id in due {
            if state.retry_after.remove(&sandbox_id).is_some() {
                state.pending.push_back(sandbox_id);
                promoted += 1;
            }
        }
        drop(state);
        self.emit_metrics();
        promoted
    }

    fn next_retry_deadline(&self) -> Option<tokio::time::Instant> {
        self.state()
            .retry_after
            .values()
            .map(|entry| entry.deadline)
            .min()
    }

    pub(crate) fn finish_attempt(
        &self,
        attempt: NetworkPolicyReconcileAttempt,
        failure: Option<&str>,
        base_delay: Duration,
    ) {
        let mut state = self.state();
        if state.active.get(&attempt.sandbox_id) != Some(&attempt.identity) {
            return;
        }
        state.active.remove(&attempt.sandbox_id);
        let notify = if failure.is_some() {
            Self::enqueue_retry_locked(&mut state, attempt.sandbox_id, base_delay)
        } else {
            state.retry_after.remove(&attempt.sandbox_id);
            state.attempts.remove(&attempt.sandbox_id);
            false
        };
        drop(state);
        self.emit_metrics();
        if notify {
            self.notify.notify_one();
        }
    }

    pub(crate) async fn wait_for_work_or_retry_deadline(&self) {
        if self.has_pending() {
            return;
        }

        if let Some(deadline) = self.next_retry_deadline() {
            tokio::select! {
                _ = self.notify.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {}
            }
        } else {
            self.notify.notified().await;
        }
    }

    #[cfg(test)]
    fn pending_len(&self) -> usize {
        self.state().pending.len()
    }

    #[cfg(test)]
    fn retry_len(&self) -> usize {
        self.state().retry_after.len()
    }

    #[cfg(test)]
    fn dead_len(&self) -> usize {
        self.state().dead.len()
    }

    fn emit_metrics(&self) {
        let state = self.state();
        pplx_space_reconcile_metrics::queue_depth(
            NETWORK_POLICY_RECONCILE_FACET,
            "ready",
            state.pending.len() as u64,
        );
        pplx_space_reconcile_metrics::queue_depth(
            NETWORK_POLICY_RECONCILE_FACET,
            "retry",
            state.retry_after.len() as u64,
        );
        pplx_space_reconcile_metrics::queue_depth(
            NETWORK_POLICY_RECONCILE_FACET,
            "dead",
            state.dead.len() as u64,
        );
    }
}

fn retry_delay(base_delay: Duration, attempts: u32) -> Duration {
    let multiplier = 1_u32 << attempts.saturating_sub(1).min(16);
    base_delay
        .saturating_mul(multiplier)
        .min(NETWORK_POLICY_RECONCILE_MAX_RETRY_DELAY)
}

#[cfg(test)]
mod tests;
