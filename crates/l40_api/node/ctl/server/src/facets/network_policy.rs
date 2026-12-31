//! The network-policy facet: inbound refresh and apply, and outbound publish.

use super::*;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, NetworkPolicyV1, effective_network_policy_refs_match,
    network_policy_hash,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

#[derive(Debug, Default)]
pub(super) struct LocalSandboxNetworkPolicies {
    pub(super) policies: BTreeMap<SandboxId, NetworkPolicyDetail>,
    pub(super) missing: BTreeSet<SandboxId>,
    /// Sandboxes whose policy Sandbox Manager couldn't read, and why.
    pub(super) failed: BTreeMap<SandboxId, String>,
}

impl LocalSandboxNetworkPolicies {
    pub(super) fn from_policies(policies: BTreeMap<SandboxId, NetworkPolicyDetail>) -> Self {
        Self {
            policies,
            ..Self::default()
        }
    }

    pub(super) fn get(&self, sandbox_id: &SandboxId) -> Option<&NetworkPolicyDetail> {
        self.policies.get(sandbox_id)
    }

    pub(super) fn insert_missing(&mut self, sandbox_id: SandboxId) {
        self.missing.insert(sandbox_id);
    }

    pub(super) fn is_missing(&self, sandbox_id: &SandboxId) -> bool {
        self.missing.contains(sandbox_id)
    }
}

/// Turns on clearing the override of an orphaned sandbox whose cluster record
/// names no template. Off by default; an unrecognized value reads as off.
const CLEAR_ORPHANED_OVERRIDES_ENV: &str = "SPACE_NODECTL_CLEAR_ORPHANED_SANDBOX_OVERRIDES";

/// [`CLEAR_ORPHANED_OVERRIDES_ENV`], read once and logged.
fn clears_orphaned_overrides() -> bool {
    static CLEARS: LazyLock<bool> = LazyLock::new(|| {
        let raw = std::env::var(CLEAR_ORPHANED_OVERRIDES_ENV).ok();
        let clears = pplx_space_env_vars::env_flag(raw.as_deref(), false);
        tracing::info!(
            setting = CLEAR_ORPHANED_OVERRIDES_ENV,
            value = ?raw,
            clears,
            "orphaned sandbox override clears"
        );
        clears
    });
    *CLEARS
}

/// What a pass has done so far, across its batches.
#[derive(Debug, Default)]
pub(super) struct PassRecord {
    /// Every item the pass saw.
    pub(super) seen: BTreeSet<String>,
    /// The default each template took this pass.
    pub(super) template_defaults: BTreeMap<String, AppliedTemplateDefault>,
    /// Template Manager didn't answer within [`TEMPLATE_APPLY_TIMEOUT`], so
    /// the rest of the pass doesn't wait on it again.
    pub(super) template_manager_unanswered: bool,
    /// Time the pass has spent waiting on Template Manager, against
    /// [`TEMPLATE_PASS_BUDGET`].
    pub(super) template_manager_spent: Duration,
    /// Time the pass has spent sending inheriting sandboxes, against
    /// [`INHERITANCE_PASS_BUDGET`].
    pub(super) inheritance_spent: Duration,
    /// Templates a pass didn't get an answer for because Template Manager
    /// had already used the budget or stopped answering, oldest first. The
    /// next pass sends them first in this order, and a template deferred
    /// again keeps its place, so every template in the backlog is reached.
    pub(super) deferred_templates: Vec<String>,
    /// Inheriting sandboxes that waited because their template was deferred
    /// or the pass's inheritance budget was spent, each with its place in the
    /// backlog. The next pass asks for them in its first batch and sends them
    /// oldest first, and one deferred again keeps its place, so every
    /// inheritor in the backlog is reached.
    pub(super) deferred_inheritors: BTreeMap<SandboxId, u64>,
    /// Inheritors whose send was cut off having had the whole
    /// [`INHERITANCE_PASS_BUDGET`]. [`PassRecord::end`] moves them behind
    /// every inheritor deferred during the pass, so one that never answers in
    /// time doesn't take every pass's budget.
    pub(super) cut_off_with_whole_budget: Vec<SandboxId>,
    /// Items the pass didn't get to. The cluster gets their claimed refs back
    /// without an attempt counted against them.
    pub(super) unattempted: BTreeSet<String>,
    /// Templates whose default Sandbox Manager refused to serve this pass.
    /// Their later inheritors aren't sent again, so one refusal costs the pass
    /// once per template, not once per inheritor. A wait that ran out isn't a
    /// refusal: the lookup is still running, and the template's other
    /// inheritors may not need it. Nor is an abort, which is about one
    /// sandbox's row.
    pub(super) templates_not_served: BTreeSet<String>,
    /// The facet run's progress marker, touched after each slow step of a
    /// batch so the watchdog times the gaps between them.
    pub(super) progress: Option<crate::FacetProgress>,
    /// Whether the pass clears the override of an orphaned sandbox whose
    /// record names no template ([`CLEAR_ORPHANED_OVERRIDES_ENV`]).
    pub(super) clears_orphaned_overrides: bool,
}

impl PassRecord {
    /// Defer `sandbox_id` to the next pass at `place`, the place it held when
    /// this pass took it up, or at the back of the backlog.
    fn defer_inheritor(&mut self, sandbox_id: SandboxId, place: Option<u64>) {
        let place = place.unwrap_or_else(|| NEXT_DEFERRAL.fetch_add(1, Ordering::Relaxed));
        self.deferred_inheritors.insert(sandbox_id, place);
    }

    /// End the pass: an inheritor cut off having had the whole budget takes
    /// the back of the backlog, behind the inheritors that waited for it. One
    /// cut off with less keeps its place.
    pub(super) fn end(&mut self) {
        for sandbox_id in std::mem::take(&mut self.cut_off_with_whole_budget) {
            if self.deferred_inheritors.contains_key(&sandbox_id) {
                self.defer_inheritor(sandbox_id, None);
            }
        }
    }

    fn touch(&self) {
        if let Some(progress) = &self.progress {
            progress.touch();
        }
    }

    /// Hand `item` back unattempted, also through the progress marker, so it
    /// goes back even if the watchdog or shutdown ends the pass.
    fn hand_back(&mut self, item: String) {
        if let Some(progress) = &self.progress {
            progress.hand_back(&item);
        }
        self.unattempted.insert(item);
    }
}

/// A pass's record that, when dropped, ends the pass and leaves its backlogs
/// for the next pass. The watchdog or shutdown can drop a pass at any await,
/// and the order it put the backlogs in must still carry over.
pub(super) struct PassRecordGuard(PassRecord);

impl PassRecordGuard {
    /// Start a pass with the backlogs the last pass left.
    pub(super) fn start(progress: Option<crate::FacetProgress>) -> Self {
        let deferred_templates = DEFERRED_TEMPLATES
            .lock()
            .map(|deferred| deferred.clone())
            .unwrap_or_default();
        let deferred_inheritors = DEFERRED_INHERITORS
            .lock()
            .map(|deferred| deferred.clone())
            .unwrap_or_default();
        Self(PassRecord {
            deferred_templates,
            deferred_inheritors,
            progress,
            clears_orphaned_overrides: clears_orphaned_overrides(),
            ..PassRecord::default()
        })
    }
}

impl std::ops::Deref for PassRecordGuard {
    type Target = PassRecord;

    fn deref(&self) -> &PassRecord {
        &self.0
    }
}

impl std::ops::DerefMut for PassRecordGuard {
    fn deref_mut(&mut self) -> &mut PassRecord {
        &mut self.0
    }
}

impl Drop for PassRecordGuard {
    fn drop(&mut self) {
        self.0.end();
        if let Ok(mut deferred) = DEFERRED_TEMPLATES.lock() {
            *deferred = std::mem::take(&mut self.0.deferred_templates);
        }
        if let Ok(mut deferred) = DEFERRED_INHERITORS.lock() {
            *deferred = std::mem::take(&mut self.0.deferred_inheritors);
        }
    }
}

/// A template default Template Manager took this pass. An inheriting sandbox
/// is sent with it, and Sandbox Manager keeps the sandbox's override until the
/// default it serves meets this one.
#[derive(Debug)]
pub(super) struct AppliedTemplateDefault {
    pub(super) policy: ProtoNetworkPolicyV1,
    pub(super) generation: u64,
}

/// How long Template Manager may take to store one template's default. The
/// pass waits once: a Template Manager that accepts connections but doesn't
/// answer must not keep the pass from sandboxes that don't depend on it.
const TEMPLATE_APPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a pass may wait on Template Manager across all its templates.
/// Slow answers that each beat [`TEMPLATE_APPLY_TIMEOUT`] must still leave
/// most of the facet watchdog's time for sandboxes that don't depend on them.
const TEMPLATE_PASS_BUDGET: Duration = Duration::from_secs(30);

/// How long a pass may spend sending inheriting sandboxes, including a send
/// still waiting when it runs out. Sandbox Manager checks each against
/// Template Manager's stored default, which can be as slow as a template
/// write. Templates keep their own budget, so a template backlog can't starve
/// inheritors, and the two together stay well inside the facet watchdog.
const INHERITANCE_PASS_BUDGET: Duration = Duration::from_secs(20);

/// [`PassRecord::deferred_templates`] from the last pass that ended.
static DEFERRED_TEMPLATES: Mutex<Vec<String>> = Mutex::new(Vec::new());
/// [`PassRecord::deferred_inheritors`] from the last pass that ended.
static DEFERRED_INHERITORS: Mutex<BTreeMap<SandboxId, u64>> = Mutex::new(BTreeMap::new());
/// The place the next newly deferred inheritor takes in the backlog.
static NEXT_DEFERRAL: AtomicU64 = AtomicU64::new(0);

/// Add `template` to the back of `deferred` unless it is already waiting.
fn defer(deferred: &mut Vec<String>, template: &str) {
    if !deferred.iter().any(|waiting| waiting == template) {
        deferred.push(template.to_owned());
    }
}

fn budget_spent() -> String {
    format!(
        "template-manager used this pass's {}s budget",
        TEMPLATE_PASS_BUDGET.as_secs()
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SandboxPolicyReconcileAction {
    Apply,
    Skip,
}

pub(super) fn split_network_policy_items(
    items: Vec<String>,
) -> Result<(Vec<String>, Vec<String>), String> {
    let mut templates = Vec::new();
    let mut sandbox_ids = Vec::new();
    for item in util::dedupe_non_empty(items) {
        match item
            .parse::<NetworkPolicyTarget>()
            .map_err(|error| error.to_string())?
        {
            NetworkPolicyTarget::Template(template) => templates.push(template.to_string()),
            NetworkPolicyTarget::Sandbox(sandbox_id) => sandbox_ids.push(sandbox_id.to_string()),
        }
    }
    Ok((
        util::dedupe_non_empty(templates),
        util::dedupe_non_empty(sandbox_ids),
    ))
}

/// Splits one node's network-policy fetch into bounded serial RPCs: templates
/// (few) ride the first request, sandbox ids are batched at `max_batch_size`
/// per request. Serial batches keep at most one in-flight query per node on
/// cluster-api, and each batch is applied as soon as it arrives, so a timeout
/// or error loses only the remaining batches instead of the whole node.
pub(super) fn network_policy_state_requests(
    node_id: &str,
    node_role: Option<NodeRole>,
    templates: Vec<String>,
    sandbox_ids: Vec<String>,
    max_batch_size: usize,
) -> Vec<GetNodeNetworkPolicyStateRequest> {
    let max_batch_size = max_batch_size.max(1);
    let mut batches: Vec<Vec<String>> = sandbox_ids
        .chunks(max_batch_size)
        .map(<[String]>::to_vec)
        .collect();
    if batches.is_empty() {
        batches.push(Vec::new());
    }
    let mut templates = Some(templates);
    batches
        .into_iter()
        .map(|sandbox_ids| {
            network_policy_state_request(
                node_id,
                node_role,
                templates.take().unwrap_or_default(),
                sandbox_ids,
            )
        })
        .collect()
}

/// node-controller carries each sandbox's expected policy reference into
/// `SetNetworkPolicy`, so it reads guarded.
fn network_policy_state_request(
    node_id: &str,
    node_role: Option<NodeRole>,
    templates: Vec<String>,
    sandbox_ids: Vec<String>,
) -> GetNodeNetworkPolicyStateRequest {
    GetNodeNetworkPolicyStateRequest {
        node_id: node_id.to_owned(),
        templates,
        sandbox_ids,
        role: proto_node_role(node_role),
        guarded_read: true,
    }
}

/// Put the inheriting sandboxes in `deferred_inheritors` first, oldest
/// first. In the
/// request, the first batch then fetches their templates: a template only
/// inheritors name comes with its inheritor's batch, and in a later batch it
/// would wait behind the first batch's templates every pass. In a batch's
/// answer, which the cluster returns in no particular order, they then go
/// before the inheritors that could use the pass's budget ahead of them.
pub(super) fn deferred_inheritors_first<T>(
    items: &mut [T],
    deferred_inheritors: &BTreeMap<SandboxId, u64>,
    sandbox_id: impl Fn(&T) -> &str,
) {
    items.sort_by_key(|item| {
        parse_sandbox_id(sandbox_id(item))
            .ok()
            .and_then(|id| deferred_inheritors.get(&id).copied())
            .unwrap_or(u64::MAX)
    });
}

pub(super) async fn refresh_network_policy(
    node_id: &str,
    node_role: Option<NodeRole>,
    scope: FacetScope,
    progress: crate::FacetProgress,
    sandbox_listing: &InboundSandboxListing,
) -> Result<InboundFacetResult, InboundFacetFailure> {
    let full_pass = matches!(scope, FacetScope::Full);
    let (templates, mut sandbox_ids) =
        match resolve_network_policy_scope(scope, sandbox_listing).await {
            Ok(resolved) => resolved,
            Err(error) => {
                finish_forward_rules_pass(None);
                return Err(error.into());
            }
        };
    let mut pass = PassRecordGuard::start(Some(progress.clone()));
    deferred_inheritors_first(&mut sandbox_ids, &pass.deferred_inheritors, String::as_str);
    let mut stats = ReconcileStats {
        templates_seen: templates.len() as u64,
        sandboxes_seen: sandbox_ids.len() as u64,
        ..ReconcileStats::default()
    };
    if templates.is_empty() && sandbox_ids.is_empty() {
        finish_forward_rules_pass(full_pass.then_some(&pass.seen));
        return Ok(InboundFacetResult::from_stats(stats));
    }
    let mut readers = ForwardRuleReaders::new(manager_accepts_forward_rules);
    let mut asked: BTreeSet<String> = templates.iter().cloned().collect();
    let mut element_errors = BTreeMap::new();
    let mut managers = LocalManagers::default();

    let requests = network_policy_state_requests(
        node_id,
        node_role,
        templates,
        sandbox_ids,
        crate::CLUSTER_RPC_MAX_BATCH_SIZE,
    );
    let passed = async {
        let mut client = connect_cluster_api()
            .await
            .map_err(|error| error.to_string())?;
        for request in requests {
            let mut response = client
                .get_node_network_policy_state(request)
                .await
                .map_err(|error| format!("cluster network policy refresh failed: {error}"))?
                .into_inner();
            // Each cluster answer and each applied batch is forward progress.
            // The facet watchdog times the gaps between them, not the whole
            // run, so a slow cluster read, template lookup and Template
            // Manager budget in one batch don't add up against it.
            progress.touch();
            let client = &mut client;
            let added = add_inherited_templates(
                &mut response,
                &mut asked,
                &mut element_errors,
                |templates| async move {
                    let request =
                        network_policy_state_request(node_id, node_role, templates, Vec::new());
                    Ok(client
                        .get_node_network_policy_state(request)
                        .await
                        .map_err(|error| format!("cluster network policy refresh failed: {error}"))?
                        .into_inner()
                        .templates)
                },
            )
            .await;
            progress.touch();
            stats.templates_seen = stats.templates_seen.saturating_add(added);
            apply_network_policy_state(
                response,
                &mut stats,
                node_id,
                &mut managers,
                &mut readers,
                &mut pass,
                &mut element_errors,
            )
            .await?;
            progress.touch();
        }
        Ok::<(), String>(())
    }
    .await;
    // Published after a failed pass too, but only a complete full pass knows
    // which held items are gone.
    finish_forward_rules_pass((full_pass && passed.is_ok()).then_some(&pass.seen));
    if full_pass && passed.is_ok() {
        // A complete full pass saw every item the node still has.
        let record: &mut PassRecord = &mut pass;
        record
            .deferred_templates
            .retain(|template| record.seen.contains(&format!("template:{template}")));
        record.deferred_inheritors.retain(|sandbox_id, _| {
            record
                .seen
                .contains(&NetworkPolicyTarget::sandbox(*sandbox_id).as_element_string())
        });
    }
    let unattempted = std::mem::take(&mut pass.unattempted);
    drop(pass);
    // Elements handed back before a failure still go back unattempted.
    match passed {
        Ok(()) => Ok(InboundFacetResult {
            stats,
            element_errors,
            unattempted,
        }),
        Err(message) => Err(InboundFacetFailure {
            message,
            unattempted,
        }),
    }
}

/// Template Manager's answer to a template default.
#[derive(Clone, Debug)]
pub(super) struct TemplatePolicyAnswer {
    pub(super) decision: NetworkPolicyApplyDecision,
    /// The reference of the default it stores after the call; empty from one
    /// that predates references, or for a default without one.
    pub(super) stored_policy_ref: String,
}

impl From<pplx_space_template_mgr_client::proto::UpdateTemplateSettingsResponse>
    for TemplatePolicyAnswer
{
    fn from(
        response: pplx_space_template_mgr_client::proto::UpdateTemplateSettingsResponse,
    ) -> Self {
        Self {
            decision: apply_decision_from_proto(response.network_policy_apply_decision),
            stored_policy_ref: response.network_policy_ref,
        }
    }
}

/// The calls a pass makes to this node's Managers, so tests can stand in
/// for them.
pub(super) trait PolicyManagers {
    async fn apply_template(
        &mut self,
        template: &str,
        policy: ProtoNetworkPolicyV1,
        generation: u64,
        expected_policy_ref: &str,
    ) -> Result<TemplatePolicyAnswer, String>;

    async fn local_sandbox_policies(
        &mut self,
        sandboxes: &[SandboxNetworkPolicyState],
    ) -> Result<LocalSandboxNetworkPolicies, String>;

    #[allow(
        clippy::too_many_arguments,
        reason = "one SetNetworkPolicy request's fields and its preconditions"
    )]
    async fn apply_sandbox(
        &mut self,
        sandbox_id: &str,
        policy: Option<ProtoNetworkPolicyV1>,
        inherit_template: bool,
        expected_template_default: Option<&AppliedTemplateDefault>,
        generation: u64,
        expected_policy_ref: &str,
        only_if_orphaned: bool,
    ) -> Result<NetworkPolicyApplyDecision, tonic::Status>;
}

/// A connection a pass opens on first use and keeps for the rest of it. A
/// failed connect is kept too: a Manager that is down then costs the pass one
/// connect budget instead of one per item, so the items after it still run
/// within the facet watchdog.
pub(super) struct PassConnection<C>(Option<Result<C, String>>);

impl<C> Default for PassConnection<C> {
    fn default() -> Self {
        Self(None)
    }
}

impl<C> PassConnection<C> {
    pub(super) async fn get(
        &mut self,
        connect: impl Future<Output = Result<C, String>>,
    ) -> Result<&mut C, String> {
        let connection = match self.0.take() {
            Some(connection) => connection,
            None => connect.await,
        };
        self.0
            .insert(connection)
            .as_mut()
            .map_err(|error| error.clone())
    }
}

/// This node's Template Manager and Sandbox Manager, over their sockets, for
/// one pass.
#[derive(Default)]
pub(super) struct LocalManagers {
    template_manager: PassConnection<pplx_space_template_mgr_client::TemplateManagerGrpcClient>,
}

impl PolicyManagers for LocalManagers {
    async fn apply_template(
        &mut self,
        template: &str,
        policy: ProtoNetworkPolicyV1,
        generation: u64,
        expected_policy_ref: &str,
    ) -> Result<TemplatePolicyAnswer, String> {
        let client = self
            .template_manager
            .get(connect_template_manager())
            .await?;
        apply_template_policy(client, template, policy, generation, expected_policy_ref).await
    }

    async fn local_sandbox_policies(
        &mut self,
        sandboxes: &[SandboxNetworkPolicyState],
    ) -> Result<LocalSandboxNetworkPolicies, String> {
        fetch_local_sandbox_network_policies(sandboxes).await
    }

    async fn apply_sandbox(
        &mut self,
        sandbox_id: &str,
        policy: Option<ProtoNetworkPolicyV1>,
        inherit_template: bool,
        expected_template_default: Option<&AppliedTemplateDefault>,
        generation: u64,
        expected_policy_ref: &str,
        only_if_orphaned: bool,
    ) -> Result<NetworkPolicyApplyDecision, tonic::Status> {
        apply_sandbox_policy(
            sandbox_id,
            policy,
            inherit_template,
            expected_template_default,
            generation,
            expected_policy_ref,
            only_if_orphaned,
        )
        .await
    }
}

/// A Manager node-controller hands network policies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Manager {
    Sandbox,
    Template,
}

/// Whether each Manager accepts policies with egress forward rules, asked at
/// most once per pass and only when an item has them. Accepting isn't
/// enforcing: Sandbox Manager answers a policy its gateway can't enforce with
/// UNSUPPORTED and keeps that gateway's traffic closed, so node-controller
/// still sends it the policy.
pub(super) struct ForwardRuleReaders<P> {
    ask: P,
    sandbox_manager: Option<bool>,
    template_manager: Option<bool>,
}

impl<P, Fut> ForwardRuleReaders<P>
where
    P: FnMut(Manager) -> Fut,
    Fut: Future<Output = bool>,
{
    pub(super) fn new(ask: P) -> Self {
        Self {
            ask,
            sandbox_manager: None,
            template_manager: None,
        }
    }

    pub(super) async fn accepts(&mut self, manager: Manager) -> bool {
        let known = match manager {
            Manager::Sandbox => self.sandbox_manager,
            Manager::Template => self.template_manager,
        };
        if let Some(accepts) = known {
            return accepts;
        }
        let accepts = (self.ask)(manager).await;
        match manager {
            Manager::Sandbox => self.sandbox_manager = Some(accepts),
            Manager::Template => self.template_manager = Some(accepts),
        }
        accepts
    }
}

/// How long a Manager may take to say whether it takes forward rules.
const FORWARD_RULES_CAPABILITY_TIMEOUT: Duration = Duration::from_secs(5);

/// Whether `manager` advertises accepting policies with egress forward rules
/// on its health service. No answer reads as no: the item waits for a later
/// pass.
pub(super) async fn manager_accepts_forward_rules(manager: Manager) -> bool {
    use tonic_health::pb::health_check_response::ServingStatus;
    let (name, socket, service) = match manager {
        Manager::Sandbox => (
            "sandbox-manager",
            pplx_space_sbx_mgr_client::SOCKET_PATH,
            pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
        ),
        Manager::Template => (
            "template-manager",
            pplx_space_template_mgr_client::SOCKET_PATH,
            pplx_space_template_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
        ),
    };
    tokio::time::timeout(FORWARD_RULES_CAPABILITY_TIMEOUT, async {
        let channel = pplx_space_common_grpc::connect_uds_channel_with_retry(
            name,
            std::path::Path::new(socket),
            pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY,
        )
        .await
        .ok()?;
        let response = tonic_health::pb::health_client::HealthClient::new(
            pplx_space_common_grpc::trace_grpc_client_transport(channel),
        )
        .check(tonic_health::pb::HealthCheckRequest {
            service: service.to_owned(),
        })
        .await
        .ok()?;
        Some(response.into_inner().status == ServingStatus::Serving as i32)
    })
    .await
    .ok()
    .flatten()
    .unwrap_or(false)
}

/// Why a sandbox item waits rather than being sent this pass.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum SandboxWait {
    /// Held for forward rules a Manager can't take, its own or its
    /// template's.
    Held(&'static str),
    /// Its template's policy didn't apply this pass, or isn't the one the
    /// cluster now gives it.
    TemplateFailed,
}

/// Why a sandbox item waits rather than being sent, if it does. An
/// inheriting sandbox waits while its template's policy didn't apply this
/// pass, or isn't the one the cluster now gives it (`template_failed`), held
/// or not (`template_held`): inheriting would swap its override for an older
/// template default this node still has.
/// Otherwise it is judged by what is sent, its own forward rules, held only
/// when Sandbox Manager doesn't accept them. A policy Sandbox Manager accepts
/// but can't enforce is still sent, so it can answer UNSUPPORTED and keep the
/// gateway's traffic closed.
pub(super) async fn sandbox_hold<P, Fut>(
    policy: Option<&ProtoNetworkPolicyV1>,
    template_failed: bool,
    template_held: bool,
    readers: &mut ForwardRuleReaders<P>,
) -> Option<SandboxWait>
where
    P: FnMut(Manager) -> Fut,
    Fut: Future<Output = bool>,
{
    if template_held {
        return Some(SandboxWait::Held("its template's network policy is held"));
    }
    if template_failed {
        return Some(SandboxWait::TemplateFailed);
    }
    if policy.is_some_and(|policy| !policy.egress_forward_rules.is_empty())
        && !readers.accepts(Manager::Sandbox).await
    {
        return Some(SandboxWait::Held(
            "sandbox-manager doesn't accept forward rules",
        ));
    }
    None
}

/// Network-policy items held back because a Manager can't accept their egress
/// forward rules, or answered UNSUPPORTED for them.
#[derive(Default)]
pub(super) struct HeldForwardRules {
    held: BTreeSet<String>,
}

impl HeldForwardRules {
    /// Record whether `item` is held now; true when it just became held.
    pub(super) fn record(&mut self, item: &str, held: bool) -> bool {
        if held {
            self.held.insert(item.to_owned())
        } else {
            self.held.remove(item);
            false
        }
    }

    /// After a full pass, forget the items it no longer saw.
    pub(super) fn retain_seen(&mut self, seen: &BTreeSet<String>) {
        self.held.retain(|item| seen.contains(item));
    }

    pub(super) fn len(&self) -> usize {
        self.held.len()
    }
}

static HELD_FORWARD_RULES: LazyLock<Mutex<HeldForwardRules>> = LazyLock::new(Mutex::default);

/// Whether `item` is held now, as of this pass or an earlier one.
pub(super) fn forward_rules_held(item: &str) -> bool {
    HELD_FORWARD_RULES
        .lock()
        .is_ok_and(|tracker| tracker.held.contains(item))
}

/// Record whether `item` is held for its forward rules, logging when it
/// becomes held.
fn note_forward_rules(item: &str, held: bool, node_id: &str, generation: u64, reason: &str) {
    let newly_held = HELD_FORWARD_RULES
        .lock()
        .is_ok_and(|mut tracker| tracker.record(item, held));
    if newly_held {
        tracing::warn!(
            node_id,
            item,
            generation,
            reason,
            "holding a network policy with egress forward rules this node can't take; a later pass retries"
        );
    }
}

/// Publish how many items are held, after forgetting those a full pass
/// (`seen` is its items) no longer saw.
fn finish_forward_rules_pass(seen: Option<&BTreeSet<String>>) {
    let held = HELD_FORWARD_RULES.lock().map_or(0, |mut tracker| {
        if let Some(seen) = seen {
            tracker.retain_seen(seen);
        }
        tracker.len()
    });
    crate::metrics::reconcile::forward_rules_held(held);
}

/// Add to `response` the templates its inheriting sandboxes take their
/// policy from that this pass hasn't asked for (`asked`), by `fetch`, and
/// return how many it added. A failed fetch is an item error for each
/// template it asked for. An inheriting sandbox takes whatever default
/// the node has, so its template is applied, or held, before it in the same
/// pass, even in a sandbox-only pass that runs before its template's.
pub(super) async fn add_inherited_templates<F, Fut>(
    response: &mut GetNodeNetworkPolicyStateResponse,
    asked: &mut BTreeSet<String>,
    element_errors: &mut BTreeMap<String, String>,
    fetch: F,
) -> u64
where
    F: FnOnce(Vec<String>) -> Fut,
    Fut: Future<
        Output = Result<Vec<pplx_space_node_api_client::proto::TemplateNetworkPolicyState>, String>,
    >,
{
    let unasked: Vec<String> = response
        .sandboxes
        .iter()
        .filter(|sandbox| sandbox.source == NetworkPolicySource::Template as i32)
        .map(|sandbox| sandbox.template.clone())
        .filter(|template| !template.is_empty() && asked.insert(template.clone()))
        .collect();
    if unasked.is_empty() {
        return 0;
    }
    let templates = match fetch(unasked.clone()).await {
        Ok(templates) => templates,
        Err(error) => {
            for template in unasked {
                record_element_error(element_errors, &format!("template:{template}"), &error);
            }
            return 0;
        }
    };
    let added = templates.len() as u64;
    response.templates.extend(templates);
    added
}

pub(super) async fn apply_network_policy_state<P, Fut>(
    mut response: GetNodeNetworkPolicyStateResponse,
    stats: &mut ReconcileStats,
    node_id: &str,
    managers: &mut impl PolicyManagers,
    readers: &mut ForwardRuleReaders<P>,
    pass: &mut PassRecord,
    element_errors: &mut BTreeMap<String, String>,
) -> Result<(), String>
where
    P: FnMut(Manager) -> Fut,
    Fut: Future<Output = bool>,
{
    response.templates.sort_by_key(|template| {
        pass.deferred_templates
            .iter()
            .position(|deferred| *deferred == template.template)
            .unwrap_or(usize::MAX)
    });
    for template in response.templates {
        let Some(policy) = template.policy else {
            continue;
        };
        let item = format!("template:{}", template.template);
        pass.seen.insert(item.clone());
        // An item that isn't applied is an item error, not a pass error: the
        // rest of this node's pass goes on, and the cluster retries the item.
        // Template Manager stores the default, and Sandbox Manager reads it
        // for every inheriting sandbox, so both must accept it.
        if !policy.egress_forward_rules.is_empty()
            && !(readers.accepts(Manager::Template).await
                && readers.accepts(Manager::Sandbox).await)
        {
            let reason = "a Manager doesn't accept forward rules";
            note_forward_rules(&item, true, node_id, template.generation, reason);
            record_element_error(element_errors, &item, reason);
            continue;
        }
        let applied = if pass.template_manager_unanswered {
            defer(&mut pass.deferred_templates, &template.template);
            Err("template-manager didn't answer earlier in this pass".to_owned())
        } else if pass.template_manager_spent >= TEMPLATE_PASS_BUDGET {
            defer(&mut pass.deferred_templates, &template.template);
            Err(budget_spent())
        } else {
            let wait =
                TEMPLATE_APPLY_TIMEOUT.min(TEMPLATE_PASS_BUDGET - pass.template_manager_spent);
            let started = tokio::time::Instant::now();
            let applied = tokio::time::timeout(
                wait,
                managers.apply_template(
                    &template.template,
                    policy.clone(),
                    template.generation,
                    &template.expected_policy_ref,
                ),
            )
            .await;
            pass.template_manager_spent += started.elapsed();
            match applied {
                Err(_) if wait < TEMPLATE_APPLY_TIMEOUT => {
                    defer(&mut pass.deferred_templates, &template.template);
                    Err(budget_spent())
                }
                Err(_) => {
                    pass.deferred_templates
                        .retain(|waiting| *waiting != template.template);
                    pass.template_manager_unanswered = true;
                    Err(format!(
                        "template-manager didn't answer within {}s",
                        TEMPLATE_APPLY_TIMEOUT.as_secs()
                    ))
                }
                Ok(answer) => {
                    pass.deferred_templates
                        .retain(|waiting| *waiting != template.template);
                    answer
                }
            }
        };
        match applied {
            Ok(answer) => {
                let unsupported = answer.decision == NetworkPolicyApplyDecision::Unsupported;
                let reason = "template-manager answered unsupported";
                note_forward_rules(&item, unsupported, node_id, template.generation, reason);
                let error = template_answer_error(&answer, &template.expected_policy_ref);
                if let Some(error) = &error {
                    record_element_error(element_errors, &item, &error.message);
                } else if apply_decision_counts_as_applied(answer.decision) {
                    stats.templates_applied = stats.templates_applied.saturating_add(1);
                }
                if error.is_none_or(|error| !error.holds_inheritors) {
                    pass.template_defaults.insert(
                        template.template.clone(),
                        AppliedTemplateDefault {
                            policy,
                            generation: template.generation,
                        },
                    );
                }
            }
            Err(error) => {
                note_forward_rules(&item, false, node_id, template.generation, "");
                record_element_error(
                    element_errors,
                    &item,
                    &format!("failed to apply template network policy: {error}"),
                );
            }
        }
    }
    // Template Manager's budget and the local read, which can wait on
    // Sandbox Manager's template fetches, each get their own quiet period.
    pass.touch();
    let mut sandboxes = response.sandboxes;
    deferred_inheritors_first(&mut sandboxes, &pass.deferred_inheritors, |sandbox| {
        &sandbox.sandbox_id
    });
    let local_sandbox_policies = managers.local_sandbox_policies(&sandboxes).await?;
    pass.touch();
    for sandbox in sandboxes {
        let sandbox_id =
            parse_sandbox_id(&sandbox.sandbox_id).map_err(|error| error.to_string())?;
        let item = NetworkPolicyTarget::sandbox(sandbox_id).as_element_string();
        pass.seen.insert(item.clone());
        let deferred_place = pass.deferred_inheritors.remove(&sandbox_id);
        if let Some(error) = local_sandbox_policies.failed.get(&sandbox_id) {
            record_element_error(
                element_errors,
                &item,
                &format!("failed to read the local sandbox network policy: {error}"),
            );
            continue;
        }
        if sandbox_policy_reconcile_action(&sandbox, &sandbox_id, &local_sandbox_policies)
            == SandboxPolicyReconcileAction::Skip
        {
            note_forward_rules(&item, false, node_id, sandbox.generation, "");
            continue;
        }
        let source = NetworkPolicySource::try_from(sandbox.source)
            .unwrap_or(NetworkPolicySource::Unspecified);
        let inherit_template = source == NetworkPolicySource::Template;
        // Without a template there is no default to check the clear against,
        // so the sandbox keeps whatever it has. Switched on, an orphan is
        // cleared: it inherits deny-all whatever its template, so Sandbox
        // Manager checks no default.
        let clears_orphan = inherit_template
            && sandbox.template.is_empty()
            && pass.clears_orphaned_overrides
            && local_sandbox_policies
                .get(&sandbox_id)
                .is_some_and(|local| local.orphaned);
        if inherit_template && sandbox.template.is_empty() && !clears_orphan {
            note_forward_rules(&item, false, node_id, sandbox.generation, "");
            record_element_error(
                element_errors,
                &item,
                "the sandbox has no template to inherit a network policy from",
            );
            continue;
        }
        // Every pass applies or holds an inheriting sandbox's template before
        // the sandbox (`add_inherited_templates`), once. The sandbox takes
        // that default only if it is the one the cluster now gives it: the
        // template can change between this pass's batches.
        let template_item = format!("template:{}", sandbox.template);
        let template_failed = inherit_template
            && !clears_orphan
            && pass
                .template_defaults
                .get(&sandbox.template)
                .is_none_or(|applied| sandbox.policy.as_ref() != Some(&applied.policy));
        let policy = if inherit_template {
            None
        } else {
            sandbox.policy
        };
        let template_held = template_failed && forward_rules_held(&template_item);
        match sandbox_hold(policy.as_ref(), template_failed, template_held, readers).await {
            Some(SandboxWait::Held(reason)) => {
                note_forward_rules(&item, true, node_id, sandbox.generation, reason);
                record_element_error(element_errors, &item, reason);
                continue;
            }
            Some(SandboxWait::TemplateFailed) => {
                if pass.deferred_templates.contains(&sandbox.template) {
                    pass.defer_inheritor(sandbox_id, deferred_place);
                }
                note_forward_rules(&item, false, node_id, sandbox.generation, "");
                record_element_error(
                    element_errors,
                    &item,
                    "its template's network policy didn't apply this pass or has changed since",
                );
                continue;
            }
            None => {}
        }
        if inherit_template && pass.templates_not_served.contains(&sandbox.template) {
            note_forward_rules(&item, false, node_id, sandbox.generation, "");
            record_element_error(
                element_errors,
                &item,
                "sandbox-manager didn't serve the template's default earlier in this pass",
            );
            continue;
        }
        // A deferred inheritor goes in the next pass's first batch, and its
        // own claimed ref, if any, goes back to the cluster unattempted.
        if inherit_template && pass.inheritance_spent >= INHERITANCE_PASS_BUDGET {
            pass.defer_inheritor(sandbox_id, deferred_place);
            note_forward_rules(&item, false, node_id, sandbox.generation, "");
            pass.hand_back(item);
            continue;
        }
        let expected_template_default = inherit_template
            .then(|| pass.template_defaults.get(&sandbox.template))
            .flatten();
        let started = tokio::time::Instant::now();
        let apply = managers.apply_sandbox(
            &sandbox.sandbox_id,
            policy,
            inherit_template,
            expected_template_default,
            sandbox.generation,
            &sandbox.expected_policy_ref,
            clears_orphan,
        );
        let applied = if inherit_template {
            let remaining = INHERITANCE_PASS_BUDGET.saturating_sub(pass.inheritance_spent);
            let applied = tokio::time::timeout(remaining, apply).await;
            pass.inheritance_spent += started.elapsed();
            // The write may have landed, so the sandbox counts as attempted
            // and goes first next pass, which checks it again: ahead of the
            // inheritors that waited if it had only part of the budget, behind
            // them if it had all of it.
            let Ok(applied) = applied else {
                pass.defer_inheritor(sandbox_id, deferred_place);
                if remaining == INHERITANCE_PASS_BUDGET {
                    pass.cut_off_with_whole_budget.push(sandbox_id);
                }
                note_forward_rules(&item, false, node_id, sandbox.generation, "");
                record_element_error(
                    element_errors,
                    &item,
                    "sandbox-manager didn't answer within the pass's inheritance budget",
                );
                continue;
            };
            applied
        } else {
            apply.await
        };
        match applied {
            Ok(decision) => {
                let unsupported = decision == NetworkPolicyApplyDecision::Unsupported;
                let reason = "sandbox-manager answered unsupported: the node's net-gateway can't enforce them";
                note_forward_rules(&item, unsupported, node_id, sandbox.generation, reason);
                if unsupported {
                    record_element_error(element_errors, &item, reason);
                }
                if apply_decision_counts_as_applied(decision) {
                    stats.sandboxes_applied = stats.sandboxes_applied.saturating_add(1);
                }
            }
            // Sandbox Manager couldn't serve the template's default: the
            // sandbox keeps its override, or already inherits and only the
            // reply failed. Either way the cluster retries the item. A wait
            // that ran out holds back only this sandbox: the lookup it waited
            // on keeps running in Sandbox Manager for a later send to use.
            // So does an abort: the sandbox changed while its update waited.
            Err(status) if pplx_space_sbx_mgr_client::is_template_policy_dependency(&status) => {
                if inherit_template
                    && !matches!(
                        status.code(),
                        tonic::Code::DeadlineExceeded | tonic::Code::Aborted
                    )
                {
                    pass.templates_not_served.insert(sandbox.template.clone());
                }
                note_forward_rules(&item, false, node_id, sandbox.generation, "");
                record_element_error(
                    element_errors,
                    &item,
                    &format!(
                        "sandbox-manager doesn't serve the template's default yet: {}",
                        status.message()
                    ),
                );
            }
            // The policy doesn't match the reference the cluster sent with it.
            // The sandbox keeps what it has, and the cluster retries the item.
            Err(status) if pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&status) => {
                note_forward_rules(&item, false, node_id, sandbox.generation, "");
                record_element_error(
                    element_errors,
                    &item,
                    &format!(
                        "sandbox-manager refused the policy against its expected reference: {}",
                        status.message()
                    ),
                );
            }
            // Without an expected reference, the update would replace or
            // install forward rules. The sandbox keeps what it has until the
            // cluster sends the update with one.
            Err(status)
                if pplx_space_sbx_mgr_client::is_unguarded_forward_rules_refusal(&status) =>
            {
                note_forward_rules(&item, false, node_id, sandbox.generation, "");
                record_element_error(
                    element_errors,
                    &item,
                    &format!(
                        "sandbox-manager refused an update without an expected reference over forward rules: {}",
                        status.message()
                    ),
                );
            }
            // The orphan was deleted after the pass read it.
            Err(status) if clears_orphan && status.code() == tonic::Code::NotFound => {
                note_forward_rules(&item, false, node_id, sandbox.generation, "");
                record_element_error(
                    element_errors,
                    &item,
                    &format!(
                        "sandbox-manager no longer has the orphaned sandbox: {}",
                        status.message()
                    ),
                );
            }
            Err(error) => {
                return Err(format!(
                    "failed to apply sandbox network policy {}: {error}",
                    sandbox.sandbox_id
                ));
            }
        }
    }
    Ok(())
}

pub(super) async fn fetch_local_sandbox_network_policies(
    sandboxes: &[SandboxNetworkPolicyState],
) -> Result<LocalSandboxNetworkPolicies, String> {
    if sandboxes.is_empty() {
        return Ok(LocalSandboxNetworkPolicies::default());
    }

    let sandbox_ids = sandboxes
        .iter()
        .map(|sandbox| parse_sandbox_id(&sandbox.sandbox_id))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let mut client = pplx_space_sbx_mgr_client::connect()
        .await
        .map_err(|error| format!("connect sbx-manager: {error}"))?;
    match fetch_sandbox_network_policies(&mut client, &sandbox_ids).await {
        Ok(policies) => Ok(LocalSandboxNetworkPolicies::from_policies(policies)),
        // One sandbox can fail the whole read: one that is gone, or an
        // inheritor whose default Sandbox Manager can't fetch.
        Err(error) => {
            tracing::debug!(
                %error,
                "batched sandbox network policy read failed; reading each sandbox"
            );
            Ok(
                read_each_sandbox_network_policy(&sandbox_ids, |sandbox_id| {
                    let mut client = client.clone();
                    async move {
                        fetch_sandbox_network_policies(&mut client, &[sandbox_id])
                            .await
                            .map(|mut policies| policies.remove(&sandbox_id))
                    }
                })
                .await,
            )
        }
    }
}

/// Read each sandbox's policy with its own `read`, for when the batched read
/// fails. A read that fails is that sandbox's failure, not the batch's. The
/// reads run at once: Sandbox Manager fetches a template's default once for
/// all its inheritors waiting on it, so a slow Template Manager costs the
/// batch one fetch timeout instead of one per inheritor.
pub(super) async fn read_each_sandbox_network_policy<F, Fut>(
    sandbox_ids: &[SandboxId],
    read: F,
) -> LocalSandboxNetworkPolicies
where
    F: Fn(SandboxId) -> Fut,
    Fut: Future<Output = Result<Option<NetworkPolicyDetail>, SandboxInventoryEnrichmentError>>,
{
    let reads = sandbox_ids.iter().map(|&sandbox_id| {
        let read = &read;
        async move { (sandbox_id, read(sandbox_id).await) }
    });
    let mut local = LocalSandboxNetworkPolicies::default();
    for (sandbox_id, read) in futures_util::future::join_all(reads).await {
        match read {
            Ok(Some(policy)) => {
                local.policies.insert(sandbox_id, policy);
            }
            Ok(None) => {
                local.insert_missing(sandbox_id);
            }
            Err(SandboxInventoryEnrichmentError::GetNetworkPolicies(status))
                if status.code() == tonic::Code::NotFound =>
            {
                local.insert_missing(sandbox_id);
            }
            Err(error) => {
                local.failed.insert(sandbox_id, error.to_string());
            }
        }
    }
    local
}

pub(super) fn sandbox_policy_reconcile_action(
    desired: &SandboxNetworkPolicyState,
    sandbox_id: &SandboxId,
    local: &LocalSandboxNetworkPolicies,
) -> SandboxPolicyReconcileAction {
    if local.is_missing(sandbox_id) {
        return SandboxPolicyReconcileAction::Skip;
    }
    if sandbox_policy_needs_apply(desired, local.get(sandbox_id)) {
        SandboxPolicyReconcileAction::Apply
    } else {
        SandboxPolicyReconcileAction::Skip
    }
}

pub(super) fn sandbox_policy_needs_apply(
    desired: &SandboxNetworkPolicyState,
    local: Option<&NetworkPolicyDetail>,
) -> bool {
    let Some(local) = local else {
        return true;
    };
    let source =
        NetworkPolicySource::try_from(desired.source).unwrap_or(NetworkPolicySource::Unspecified);
    let inherit_template = source == NetworkPolicySource::Template;
    // An orphan whose record names no template has the cluster's policy,
    // deny-all, once it holds no cluster override: Sandbox Manager then
    // reports deny-all under local authority. A local override that differs
    // still needs the send, which Sandbox Manager skips: local authority keeps it.
    // Until the gateway applies that deny-all, Sandbox Manager reports the
    // cleared override's generation as applied, or a replacement gateway's
    // reset record (generation 0, no source), and the send asks for a repair.
    // It records the applied deny-all as the sandbox's own policy.
    if inherit_template && desired.template.is_empty() && local.orphaned {
        return local.authority == PolicyAuthority::Cluster.as_proto_i32()
            || desired.policy != local.effective_policy
            || local.applied_generation != local.effective_generation
            || local.applied_source != NetworkPolicySource::Override as i32;
    }
    // Sandbox Manager delivers its stored copy next, so it must match
    // whatever the gateway holds now.
    let stored_differs = local.authority != PolicyAuthority::Cluster.as_proto_i32()
        || local.inherited != inherit_template
        || desired.policy != local.effective_policy;
    // The reference the gateway verifiably installed answers whether it
    // holds the cluster's policy. An older internal API or Sandbox Manager,
    // a gateway that doesn't verify digests, or one replaced since, leaves a
    // side without one, and generations are compared instead.
    if !desired.expected_policy_ref.is_empty() && !local.applied_policy_ref.is_empty() {
        return stored_differs || desired.expected_policy_ref != local.applied_policy_ref;
    }

    let expected_applied_source = if inherit_template {
        NetworkPolicySource::Template
    } else {
        NetworkPolicySource::Override
    };

    // The desired generation is the sandbox's own, but sandbox-manager reports
    // an inherited policy's generations from the template's counter. Comparing
    // the two would re-apply, and refresh the gateway, on every pass whenever
    // the counters differ, so an inherited policy is matched by content and by
    // the gateway having applied the template generation it inherits.
    let generation_drifted = if inherit_template {
        local.applied_generation != local.effective_generation
    } else {
        local.effective_generation != desired.generation
            || local.applied_generation != desired.generation
    };
    stored_differs || generation_drifted || local.applied_source != expected_applied_source as i32
}

pub(super) fn apply_decision_from_proto(value: i32) -> NetworkPolicyApplyDecision {
    NetworkPolicyApplyDecision::try_from(value).unwrap_or(NetworkPolicyApplyDecision::Unspecified)
}

/// Why Template Manager's answer leaves a template's default unapplied, if
/// it does. A skip keeps a default at least as new, or one a local operator
/// owns.
fn template_decision_error(decision: NetworkPolicyApplyDecision) -> Option<&'static str> {
    match decision {
        NetworkPolicyApplyDecision::Apply
        | NetworkPolicyApplyDecision::Repair
        | NetworkPolicyApplyDecision::Skip => None,
        NetworkPolicyApplyDecision::Conflict => {
            Some("template-manager holds a different policy at this generation")
        }
        NetworkPolicyApplyDecision::Unsupported => Some("template-manager answered unsupported"),
        NetworkPolicyApplyDecision::Unspecified => {
            Some("template-manager answered without an apply decision")
        }
    }
}

/// Why Template Manager's answer is a template's item error.
struct TemplateAnswerError {
    message: String,
    /// Whether the template's inheritors wait. They don't when
    /// [`inheritors_can_take`] the stored default: one whose override the
    /// cluster cleared would keep that override by waiting.
    holds_inheritors: bool,
}

/// Whether a template's inheritors can take the `stored` default while the
/// cluster expects another: it is the template's own and either has the
/// expected content, under another authority or generation, or is deny-all,
/// which admits no egress the expected default doesn't. Only
/// [`NetworkPolicyV1::deny_all`] counts as deny-all. A policy that adds
/// fields to it, such as deny rules, has another digest and is other content.
fn inheritors_can_take(
    stored: &EffectiveNetworkPolicyRef,
    expected: &EffectiveNetworkPolicyRef,
) -> bool {
    stored.names_same_content(expected)
        || (stored.names_same_owner(expected)
            && stored.sha256() == Some(network_policy_hash(&NetworkPolicyV1::deny_all()).as_str()))
}

/// The item error in `answer`, if any: its decision, or a stored default
/// other than the one the cluster expects. Unlike an unreferenced skip, a
/// skip that names another stored default is an error. Sandbox Manager
/// accepts a local or newer default whatever its content, so inheritors are
/// held here from one they can't take. A Template Manager that predates
/// references names none, and its decision stands alone.
fn template_answer_error(
    answer: &TemplatePolicyAnswer,
    expected_policy_ref: &str,
) -> Option<TemplateAnswerError> {
    if let Some(error) = template_decision_error(answer.decision) {
        return Some(TemplateAnswerError {
            message: error.to_owned(),
            holds_inheritors: true,
        });
    }
    let stored = answer.stored_policy_ref.as_str();
    if stored.is_empty() || effective_network_policy_refs_match(stored, expected_policy_ref) {
        return None;
    }
    let can_take = match (
        stored.parse::<EffectiveNetworkPolicyRef>(),
        expected_policy_ref.parse::<EffectiveNetworkPolicyRef>(),
    ) {
        (Ok(stored), Ok(expected)) => inheritors_can_take(&stored, &expected),
        _ => false,
    };
    Some(TemplateAnswerError {
        message: format!(
            "template-manager stores {stored}, not the expected {expected_policy_ref}"
        ),
        holds_inheritors: !can_take,
    })
}

pub(super) fn apply_decision_counts_as_applied(decision: NetworkPolicyApplyDecision) -> bool {
    matches!(
        decision,
        NetworkPolicyApplyDecision::Apply | NetworkPolicyApplyDecision::Repair
    )
}

pub(super) async fn publish_network_policy(
    node_id: &str,
    node_role: Option<NodeRole>,
    scope: FacetScope,
    node_status: Option<PublishedNodeStatus>,
) -> Result<ReconcileStats, OutboundError> {
    let (templates, sandbox_ids) = resolve_network_policy_publish_scope(scope)?;
    let (sandboxes, sandboxes_seen) =
        collect_sandbox_states(sandbox_ids, SandboxPublishPayload::NetworkPolicy).await?;
    let (templates, templates_seen) = collect_template_states(templates).await?;
    publish_node_state(
        node_id,
        node_role,
        NodeStatePublish {
            sandbox_inventory_complete: false,
            sandboxes,
            template_inventory_complete: false,
            templates,
            sandboxes_seen,
            templates_seen,
            node_status,
            execution_observation: None,
            auto_lifecycle_delete_completions: Vec::new(),
            pending_local_backups: None,
        },
    )
    .await
}

pub(super) async fn resolve_network_policy_scope(
    scope: FacetScope,
    sandbox_listing: &InboundSandboxListing,
) -> Result<(Vec<String>, Vec<String>), String> {
    match scope {
        FacetScope::Full => {
            let templates = list_local_template_names().await?;
            let sandbox_ids = sandbox_listing.sandbox_ids().await?;
            Ok((templates, sandbox_ids))
        }
        FacetScope::Items(items) => split_network_policy_items(items),
    }
}

pub(super) fn resolve_network_policy_publish_scope(
    scope: FacetScope,
) -> Result<(FacetScope, FacetScope), String> {
    match scope {
        FacetScope::Full => Ok((FacetScope::Full, FacetScope::Full)),
        FacetScope::Items(items) => {
            let (templates, sandbox_ids) = split_network_policy_items(items)?;
            Ok((FacetScope::Items(templates), FacetScope::Items(sandbox_ids)))
        }
    }
}

async fn connect_template_manager()
-> Result<pplx_space_template_mgr_client::TemplateManagerGrpcClient, String> {
    pplx_space_template_mgr_client::connect()
        .await
        .map_err(|error| {
            tracing::warn!(%error, "cannot connect to template-manager");
            format!("connect template-manager: {error}")
        })
}

/// The update that stores a cluster-owned template default, guarded by
/// `expected_policy_ref` when the cluster sent one.
pub(super) fn template_policy_request(
    template: &str,
    policy: ProtoNetworkPolicyV1,
    generation: u64,
    expected_policy_ref: &str,
) -> UpdateTemplateSettingsRequest {
    UpdateTemplateSettingsRequest {
        template: template.to_string(),
        default_auto_lifecycle: None,
        network_policy: Some(policy),
        network_policy_generation: generation,
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        auto_lifecycle_authority: PolicyAuthority::Cluster.as_proto_i32(),
        default_guest_config_json: None,
        expected_policy_ref: expected_policy_ref.to_owned(),
    }
}

async fn apply_template_policy(
    client: &mut pplx_space_template_mgr_client::TemplateManagerGrpcClient,
    template: &str,
    policy: ProtoNetworkPolicyV1,
    generation: u64,
    expected_policy_ref: &str,
) -> Result<TemplatePolicyAnswer, String> {
    match client
        .update_template_settings(local_manager_request(
            template_policy_request(template, policy, generation, expected_policy_ref),
            false,
        ))
        .await
    {
        Ok(response) => Ok(response.into_inner().into()),
        Err(error) => {
            tracing::warn!(
                template,
                generation,
                %error,
                "failed to apply template network policy"
            );
            Err(error.to_string())
        }
    }
}

async fn apply_sandbox_policy(
    sandbox_id: &str,
    policy: Option<ProtoNetworkPolicyV1>,
    inherit_template: bool,
    expected_template_default: Option<&AppliedTemplateDefault>,
    generation: u64,
    expected_policy_ref: &str,
    only_if_orphaned: bool,
) -> Result<NetworkPolicyApplyDecision, tonic::Status> {
    let mut client = match pplx_space_sbx_mgr_client::connect().await {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(sandbox_id, %error, "cannot connect to sbx-manager");
            return Err(tonic::Status::unavailable(format!(
                "connect sbx-manager: {error}"
            )));
        }
    };
    match client
        .set_network_policy(local_manager_request(
            SetNetworkPolicyRequest {
                sandbox_id: sandbox_id.to_string(),
                policy,
                inherit_template,
                policy_generation: generation,
                authority: PolicyAuthority::Cluster.as_proto_i32(),
                sync_to_gateway: false,
                template_network_policy: expected_template_default
                    .map(|default| default.policy.clone()),
                template_network_policy_generation: expected_template_default
                    .map_or(0, |default| default.generation),
                template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                expected_policy_ref: expected_policy_ref.to_owned(),
                only_if_orphaned,
            },
            false,
        ))
        .await
    {
        Ok(response) => Ok(apply_decision_from_proto(
            response.into_inner().apply_decision,
        )),
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                generation,
                %error,
                "failed to apply sandbox network policy"
            );
            Err(error)
        }
    }
}
