use crate::metrics::sandbox::api::{
    ReconnectOutcome, ReconnectReason, ReconnectTerminalPhase, SandboxApiMetricIdentity,
};
use futures_core::Stream;
use pplx_space_accounts::{Email, NodeId, OrgId};
#[cfg(test)]
use pplx_space_auto_lifecycle::AutoLifecycleRuntimeState;
use pplx_space_auto_lifecycle::{AutoLifecyclePolicy, SandboxAutoLifecyclePatch};
use pplx_space_content_digest::DigestPrefixResolveError;
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_guest_process::{EnvMap, EnvSanitizationIssue};
use pplx_space_net_common::{NetworkPolicy, NetworkPolicyV1, proto::NetworkPolicySource};
use pplx_space_node_mgr_client::proto::{AllowPortRequest, ExposePortRequest, NetworkProtocol};
use pplx_space_node_model::NodePoolName;
use pplx_space_policy_authority::PolicyAuthority;
use pplx_space_postgres_pool::{Db, DbError, Tx};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_teardown::observed_states::ObservedSpacedVersion;
use pplx_space_sandbox_teardown::{
    delete_reconcile_state_for_elements, sandbox_reconcile_cleanup_refs,
};
use pplx_space_sbx_mgr_client::operations as spaced_ops;
use pplx_space_sbx_mgr_client::proto::{
    AutoLifecycleTouchResult, CreateSnapshotRequest, KillRequest, PauseRequest, ResumeRequest,
    RollbackRequest as SbxRollbackRequest, SandboxInfo, SnapshotType, SpacedConnectProcessRequest,
    SpacedCreateWatcherRequest, SpacedCreateWatcherResponse, SpacedDisableFileChangesRequest,
    SpacedDisableFileChangesResponse, SpacedEnableFileChangesRequest,
    SpacedEnableFileChangesResponse, SpacedFileChunk, SpacedFileEvent, SpacedFileInfo,
    SpacedGetModifiedFilesRequest, SpacedGetModifiedFilesResponse, SpacedGetWatcherEventsRequest,
    SpacedGetWatcherEventsResponse, SpacedKillProcessRequest, SpacedKillProcessResponse,
    SpacedListProcessesRequest, SpacedListProcessesResponse, SpacedListRequest, SpacedMkdirRequest,
    SpacedMkdirResponse, SpacedNormalizeWatchRootRequest, SpacedNormalizeWatchRootResponse,
    SpacedProcessEvent, SpacedReadRequest, SpacedRemoveRequest, SpacedRemoveResponse,
    SpacedRemoveWatcherRequest, SpacedRemoveWatcherResponse, SpacedRenameRequest,
    SpacedRenameResponse, SpacedSendSignalRequest, SpacedSendSignalResponse,
    SpacedStartProcessRequest, SpacedStatRequest, SpacedStatResponse, SpacedWaitReadyRequest,
    SpacedWaitReadyResponse, SpacedWatchRequest, SpacedWriteBatchRequest, SpacedWriteBatchResponse,
    SpacedWriteRequest, SpacedWriteResponse, StatsRequest, StopRequest, TouchAutoLifecycleRequest,
    TouchAutoLifecycleResponse, UpdateRequest, WakeRequest,
};
use pplx_space_semver::SemVer;
use pplx_space_state_reconciliation::{NetworkPolicyTarget, ReconcileFacet};
use pplx_space_template_model::{
    TemplateDesiredState, TemplateName, TemplateReference, TemplateTag, TemplateVisibility,
};
use std::time::Duration;
use uuid::Uuid;

use super::substrate::{
    ActivationOptions, ActorRef, CreateExecutionRequest, ExecutionActivityKind, NodeApiTarget,
    NodeInventoryEntry, RuntimeClient, SandboxResources, Substrate, SubstrateAdapter,
    SubstrateError, TemplateRef,
};
use super::{ControllerError, ControllerRetryAfterCause, TemplateReleaseMiss, db_contention_error};
use crate::controllers::auto_lifecycle::{
    policy_from_proto, status_from_proto, validate_v1_policy,
};
use crate::models::{
    CreateSandboxRequest, NetworkPolicyCondition, NetworkPolicyStatus, Sandbox,
    SandboxActivationRequest, SandboxNetworkPolicyPatch, SandboxNodeSummary, SandboxPortExposure,
    SandboxPortProtocol, SandboxPortVisibility, SandboxResourceType, SandboxResponse,
    SandboxStateInput, UpdateSandboxRequest, User,
};
use crate::reconcile_queue::{
    FinalizeSandboxDbDeleteError, ReconcileRef, enqueue_node_reconcile_refs_and_trigger_tx,
    enqueue_sandbox_reconcile_and_trigger, enqueue_sandbox_reconcile_and_trigger_tx,
    finalize_sandbox_db_delete_user_initiated,
};
#[derive(Debug, Clone)]
struct SandboxObservedState {
    sandbox_id: SandboxId,
    node_id: Option<NodeId>,
    node_name: Option<String>,
    node_role: Option<String>,
    node_managed_by: Option<String>,
    node_api_endpoint: Option<String>,
    substrate_node_id: Option<String>,
    template: Option<String>,
    status: Option<String>,
    version: ObservedSpacedVersion,
    pid: Option<i32>,
    namespace: Option<String>,
    uptime: Option<String>,
    sandbox_owner: Option<String>,
    image_hash: Option<String>,
    snapshots_enabled: bool,
    disk_usage_bytes: Option<i64>,
    pool_template: Option<String>,
    failure_reason: Option<String>,
    observed_created_at: Option<String>,
    observed_at: time::OffsetDateTime,
    release_tags: Vec<String>,
    observed_network_policy: Option<NetworkPolicy>,
    observed_network_policy_generation: Option<i64>,
    observed_network_policy_source: Option<String>,
    observed_network_policy_authority: Option<String>,
    observed_network_policy_at: Option<time::OffsetDateTime>,
    network_policy_conditions: Vec<NetworkPolicyCondition>,
}

impl From<pplx_space_sandbox_teardown::direct::observed_reads::ObservedStateRow>
    for SandboxObservedState
{
    fn from(row: pplx_space_sandbox_teardown::direct::observed_reads::ObservedStateRow) -> Self {
        Self {
            sandbox_id: row.sandbox_id,
            node_id: row.node_id,
            node_name: row.node_name,
            node_role: row.node_role,
            node_managed_by: row.node_managed_by,
            node_api_endpoint: row.node_api_endpoint,
            substrate_node_id: row.substrate_node_id,
            template: row.template,
            status: row.status,
            version: row.version,
            pid: row.pid,
            namespace: row.namespace,
            uptime: row.uptime,
            sandbox_owner: row.sandbox_owner,
            image_hash: row.image_hash,
            snapshots_enabled: row.snapshots_enabled,
            disk_usage_bytes: row.disk_usage_bytes,
            pool_template: row.pool_template,
            failure_reason: row.failure_reason,
            observed_created_at: row.observed_created_at,
            observed_at: row.observed_at,
            release_tags: row.release_tags,
            observed_network_policy: row.observed_network_policy,
            observed_network_policy_generation: row.observed_network_policy_generation,
            observed_network_policy_source: row.observed_network_policy_source,
            observed_network_policy_authority: row.observed_network_policy_authority,
            observed_network_policy_at: row.observed_network_policy_at,
            network_policy_conditions: row.network_policy_conditions,
        }
    }
}

/// Budget for blocking create/restore/wake/access waits. Sized below the
/// per-request node-RPC channel timeout (see
/// [`super::substrate::NODE_RPC_BLOCKING_BUDGET`]) so SPACE returns a
/// structured, retryable response — with the sandbox id — before tonic severs
/// the channel with a bare `Cancelled` (the opaque 408 cliff).
const DEFAULT_BLOCKING_WAIT_TIMEOUT: Duration = super::substrate::NODE_RPC_BLOCKING_BUDGET;

/// How long after a lifecycle flip a `started` sandbox is still treated as
/// plausibly waking by [`SandboxWakeSignal::is_plausibly_waking`].
///
/// A wake/restore finalization flips the row to `started` while the in-guest
/// dynamic-port listeners are still being re-established, and the same UPDATE
/// clears the restore lease (the `sandboxes_clear_restore_lease` trigger
/// nulls the lease on any write that leaves the row non-`restoring`), so the
/// recency of the flip is the only durable post-flip wake signal. The grace
/// must cover the listener re-arm worst case: the guest normally re-binds
/// within seconds, and the per-node exposure reconciler re-arms a missed
/// listener within one reconcile tick (~60s). Two ticks plus margin keeps a
/// listener that needed the reconciler classified as retryable instead of
/// dead-ending the client's retry budget.
pub(crate) const POST_WAKE_LISTENER_REBIND_GRACE: Duration = Duration::from_secs(150);

fn duration_from_millis(milliseconds: u64) -> prost_types::Duration {
    prost_types::Duration {
        seconds: (milliseconds / 1_000) as i64,
        nanos: ((milliseconds % 1_000) * 1_000_000) as i32,
    }
}

struct ResolvedCreateTemplate {
    template_release_id: Uuid,
    content_hash: String,
    default_auto_lifecycle: AutoLifecyclePolicy,
    default_network_policy: NetworkPolicyV1,
    default_network_policy_generation: u64,
}

#[derive(Debug)]
struct CreateTemplateDefaults {
    network_policy: NetworkPolicy,
    network_policy_generation: i64,
    default_auto_lifecycle: Option<AutoLifecyclePolicy>,
}

/// Builds the not-found error for an unresolvable template reference.
///
/// The create-time authorization gate reuses this for cross-org denials so a
/// denied caller sees byte-identical output to a truly-absent template and
/// cannot probe which template names exist in other orgs.
fn template_release_not_found(
    template: &TemplateReference,
    runtime: RuntimeKind,
) -> ControllerError {
    let template_name = template.name().as_str();
    if let Some(digest) = template.artifact_digest() {
        return ControllerError::not_found(format!(
            "no release found for template '{template_name}' runtime '{}' hash '{digest}'",
            runtime.alias(),
        ));
    }
    if let Some(prefix) = template.artifact_digest_prefix() {
        return ControllerError::not_found(format!(
            "no release found for template '{template_name}' runtime '{}' hash prefix '{prefix}'",
            runtime.alias(),
        ));
    }
    match template.tag() {
        Some(tag) => ControllerError::not_found(format!(
            "no release found for template '{template_name}' runtime '{}' tag '{}'",
            runtime.alias(),
            tag.as_str(),
        )),
        None => ControllerError::bad_request("template must use a tag or full digest"),
    }
}

/// Parses a `templates.visibility` value read from the database.
///
/// The column CHECK keeps stored values inside the enum's vocabulary, so a
/// parse failure means schema/code drift and surfaces as an internal error.
fn parse_stored_visibility(
    template_name: &str,
    visibility: &str,
) -> Result<TemplateVisibility, ControllerError> {
    TemplateVisibility::parse(visibility).map_err(|error| {
        ControllerError::internal(format!(
            "template '{template_name}' has an invalid stored visibility: {error}"
        ))
    })
}

/// Outcome of the template authorization gate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TemplateAccess {
    /// The `templates` row exists and the caller may use it.
    Authorized { visibility: TemplateVisibility },
    /// No `templates` row exists under the requested name.
    Absent,
    /// The row is another org's org-specific template. Callers must surface
    /// this exactly like an unknown template (404, identical message) so the
    /// gate doesn't leak which template names exist in other orgs.
    Denied,
}

/// Gates the `templates` row by name before any release/tag/digest lookup.
///
/// The read is deliberately unfiltered — no org predicate in SQL — so the
/// authorization decision happens in one place, in code, against the parsed
/// [`TemplateVisibility`].
pub(crate) async fn gate_template_access(
    db: &Db,
    template_name: &TemplateName,
    caller_org: OrgId,
) -> Result<TemplateAccess, ControllerError> {
    let template_name = template_name.as_str();
    let Some(pplx_space_template_store::templates::TemplateAccess {
        visibility,
        org_id: owner_org,
        desired_state,
    }) = pplx_space_template_store::templates::access(db, template_name)
        .await
        .map_err(|err| db_contention_error("failed to load template for authorization", &err))?
    else {
        return Ok(TemplateAccess::Absent);
    };

    if desired_state != TemplateDesiredState::Present.as_str() {
        return Ok(TemplateAccess::Absent);
    }

    let visibility = parse_stored_visibility(template_name, &visibility)?;
    if visibility.permits(owner_org.map(OrgId::from_uuid), caller_org) {
        Ok(TemplateAccess::Authorized { visibility })
    } else {
        tracing::warn!(
            template_name,
            caller_org = %caller_org,
            "template authorization denied; reporting not-found",
        );
        Ok(TemplateAccess::Denied)
    }
}

/// How [`resolve_template_release`] reports a reference that matched no
/// release.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReleaseMissReport {
    /// Say whether the template has any release ([`classify_release_miss`]).
    Classified,
    /// The plain not-found, for a caller that may resolve with a runtime
    /// other than the sandbox's, where a classification could be wrong.
    NotFound,
}

/// The release a create of `template` runs: among the releases of the build
/// its tag or digest names ([`resolve_original_release`]), the one
/// `pplx_space_template_release_store::resolved_release_sql` picks: the one
/// bound to the cluster default, else the newest-catalog twin in an allowed,
/// then a deprecated, environment, else the original, never one in a blocked
/// environment. A template's creates move to a twin as the twin appears.
/// When none qualifies, the named release stays, as before twins, and the
/// node's policy decides. Returns the release id and the named release's
/// stored hash.
async fn resolve_template_release(
    db: &Db,
    template: &TemplateReference,
    runtime: RuntimeKind,
    caller_org: OrgId,
    miss_report: ReleaseMissReport,
) -> Result<(Uuid, String), ControllerError> {
    let (original, hash) =
        resolve_original_release(db, template, runtime, caller_org, miss_report).await?;
    let resolved =
        crate::controllers::resolved_create_release(db, template.name().as_str(), &hash, true)
            .await?;
    Ok((resolved.unwrap_or(original), hash))
}

/// The release a create of `template` runs and claims the slots of. A create
/// runs a twin only where it boots the twin's environment
/// (`boots_template_twins`, [`super::substrate::Substrate::boots_template_twins`]):
/// then [`resolve_template_release`]; anywhere else the release its tag or
/// digest names, whose build the worker boots.
async fn resolve_create_release(
    db: &Db,
    template: &TemplateReference,
    runtime: RuntimeKind,
    caller_org: OrgId,
    miss_report: ReleaseMissReport,
    boots_template_twins: bool,
) -> Result<(Uuid, String), ControllerError> {
    if boots_template_twins {
        resolve_template_release(db, template, runtime, caller_org, miss_report).await
    } else {
        resolve_original_release(db, template, runtime, caller_org, miss_report).await
    }
}

/// The release `template`'s tag or digest names: the tagged release, or a
/// digest's original release, never a twin.
async fn resolve_original_release(
    db: &Db,
    template: &TemplateReference,
    runtime: RuntimeKind,
    caller_org: OrgId,
    miss_report: ReleaseMissReport,
) -> Result<(Uuid, String), ControllerError> {
    let template_name = template.name().as_str();

    let access = gate_template_access(db, template.name(), caller_org).await?;
    if access == TemplateAccess::Denied {
        return Err(template_release_not_found(template, runtime));
    }

    // The release lookups repeat the gate's visibility predicate in SQL:
    // the gate and the lookups are separate READ COMMITTED statements, so a
    // template published or flipped to org_specific in between must still
    // not resolve cross-org at read time.
    let digest = match template.artifact_digest_prefix() {
        Some(prefix) => {
            let candidates = crate::template_releases_store::template_release_digests_with_prefix(
                db,
                template.name(),
                prefix,
                runtime,
                caller_org,
            )
            .await
            .map_err(|err| {
                db_contention_error("failed to resolve template release by hash prefix", &err)
            })?;
            match prefix.resolve_unique(candidates) {
                Ok(digest) => Some(digest),
                Err(DigestPrefixResolveError::NoMatch(_)) => {
                    return Err(release_miss(
                        db,
                        template,
                        runtime,
                        caller_org,
                        access,
                        miss_report,
                    )
                    .await?);
                }
                Err(DigestPrefixResolveError::Ambiguous(_)) => {
                    return Err(ControllerError::bad_request(format!(
                        "template digest prefix '{prefix}' matches more than one release of \
                         template '{template_name}'; use a longer prefix or the full digest"
                    )));
                }
            }
        }
        None => template.artifact_digest(),
    };
    if let Some(digest) = digest {
        let resolved = pplx_space_template_release_store::lookup::resolve_by_digest(
            db,
            template.name(),
            digest,
            runtime,
            caller_org,
        )
        .await
        .map_err(|err| db_contention_error("failed to resolve template release by hash", &err))?;

        return match resolved {
            Some(release) => Ok(release),
            None => {
                Err(release_miss(db, template, runtime, caller_org, access, miss_report).await?)
            }
        };
    }

    let tag = template
        .tag()
        .ok_or_else(|| ControllerError::bad_request("template must use a tag or full digest"))?;
    // An unknown tag is a miss, never another tag's release: running `latest`
    // in its place would boot something the caller did not ask for.
    if let Some(release) =
        resolve_template_release_by_tag(db, template.name(), tag, runtime, caller_org).await?
    {
        return Ok(release);
    }

    Err(release_miss(db, template, runtime, caller_org, access, miss_report).await?)
}

async fn release_miss(
    db: &Db,
    template: &TemplateReference,
    runtime: RuntimeKind,
    caller_org: OrgId,
    access: TemplateAccess,
    miss_report: ReleaseMissReport,
) -> Result<ControllerError, ControllerError> {
    match miss_report {
        ReleaseMissReport::Classified => {
            classify_release_miss(db, template, runtime, caller_org, access).await
        }
        ReleaseMissReport::NotFound => Ok(template_release_not_found(template, runtime)),
    }
}

/// The error for a template reference whose lookups matched no release.
///
/// Status and message are the same whatever the cause, so a synchronous
/// surface cannot tell the cases apart. Only for a template the gate
/// authorized does the kind say whether the template has any release at all;
/// an absent or denied template stays the plain not-found, and the existence
/// check that tells the two apart runs only then, on the failure path.
async fn classify_release_miss(
    db: &Db,
    template: &TemplateReference,
    runtime: RuntimeKind,
    caller_org: OrgId,
    access: TemplateAccess,
) -> Result<ControllerError, ControllerError> {
    let not_found = template_release_not_found(template, runtime);
    if !matches!(access, TemplateAccess::Authorized { .. }) {
        return Ok(not_found);
    }
    let has_release = pplx_space_template_release_store::lookup::template_has_visible_release(
        db,
        template.name(),
        caller_org,
    )
    .await
    .map_err(|err| db_contention_error("failed to check template releases", &err))?;
    Ok(not_found.with_template_release_miss(if has_release {
        TemplateReleaseMiss::NoMatchingRelease
    } else {
        TemplateReleaseMiss::NoRelease
    }))
}

pub(crate) async fn resolve_template_release_by_tag(
    db: &Db,
    template_name: &TemplateName,
    tag: &TemplateTag,
    runtime: RuntimeKind,
    caller_org: OrgId,
) -> Result<Option<(Uuid, String)>, ControllerError> {
    pplx_space_template_release_store::lookup::resolve_by_tag(
        db,
        template_name,
        tag,
        runtime,
        caller_org,
    )
    .await
    .map_err(|err| db_contention_error("failed to resolve template release by tag", &err))
}

async fn load_create_template_defaults(
    db: &Db,
    template_name: &str,
    content_hash: &str,
    runtime: &str,
) -> Result<CreateTemplateDefaults, ControllerError> {
    let (network_policy, network_policy_generation) =
        pplx_space_template_store::templates::present_network_policy(db, template_name)
            .await
            .map_err(|err| db_contention_error("failed to load template network policy", &err))?
            .map(|row| (row.network_policy_json, row.network_policy_generation))
            .unwrap_or_else(|| (NetworkPolicyV1::deny_all(), 0));

    let default_auto_lifecycle =
        pplx_space_template_store::default_auto_lifecycle_policies::for_create(
            db,
            template_name,
            content_hash,
            runtime,
        )
        .await
        .map_err(|err| db_contention_error("failed to load template auto lifecycle", &err))?;

    Ok(CreateTemplateDefaults {
        network_policy,
        network_policy_generation,
        default_auto_lifecycle,
    })
}

fn create_auto_lifecycle_policy(
    policy: Option<AutoLifecyclePolicy>,
) -> Result<AutoLifecyclePolicy, ControllerError> {
    let mut policy = policy.unwrap_or_else(AutoLifecyclePolicy::disabled);
    validate_v1_policy(&policy).map_err(|error| {
        ControllerError::bad_request(format!("invalid auto_lifecycle: {error}"))
    })?;
    policy.normalize_in_place();
    Ok(policy)
}

/// Whether a native create may be admitted against a warm-pool slot; see
/// [`SandboxController::plan_admission_pool_claim`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionPoolPlan {
    /// Claim a ready slot of this template release.
    Eligible { template_release_id: Uuid },
    /// The request cannot adopt a slot, or something the decision needs is
    /// unknown at admission.
    Ineligible,
    /// The template did not resolve to a release. The create's own
    /// execution reports why.
    TemplateMiss,
}

#[derive(Clone)]
pub struct SandboxController {
    pub(crate) egress_profiles: crate::egress_profiles::EgressProfilesHandle,
    /// Whether federated ECW forks may add egress profiles.
    pub(crate) fork_egress_profile_additions: bool,
    tls_interception_exemptions:
        Option<crate::tls_interception_exemptions::TlsInterceptionExemptions>,
    federated_grant_audience: pplx_space_accounts::FederatedGrantAudience,
    substrate: Substrate,
    twin_worker_reader: super::substrate::TwinWorkerReader,
    feature_flags: pplx_space_feature_flags::FeatureFlagClient,
    cluster_admission: Option<std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
    route_ed25519_authority:
        Option<std::sync::Arc<pplx_space_api_route::ed25519::SpaceApiRouteEd25519Authority>>,
    /// Estimated bytes after which a sandbox list page stops:
    /// [`list_page::MAX_SANDBOX_LIST_PAGE_BYTES`]. Tests shrink it to page
    /// KiB rows, as the walk only compares running sizes against it.
    pub(crate) list_page_max_bytes: i64,
}

impl SandboxController {
    pub fn with_tls_interception_exemptions(
        mut self,
        exemptions: Option<crate::tls_interception_exemptions::TlsInterceptionExemptions>,
    ) -> Self {
        self.tls_interception_exemptions = exemptions;
        self
    }

    pub fn with_egress_profiles(mut self, egress: crate::egress_profiles::EgressProfiles) -> Self {
        self.egress_profiles = egress.into();
        self
    }

    pub fn with_fork_egress_profile_additions(mut self, enabled: bool) -> Self {
        self.fork_egress_profile_additions = enabled;
        self
    }

    pub fn with_federated_grant_audience(
        mut self,
        audience: pplx_space_accounts::FederatedGrantAudience,
    ) -> Self {
        self.federated_grant_audience = audience;
        self
    }

    pub fn new(substrate: Substrate) -> Self {
        let twin_worker_reader = substrate.twin_worker_reader();
        Self {
            egress_profiles: Default::default(),
            fork_egress_profile_additions: false,
            tls_interception_exemptions: None,
            federated_grant_audience: crate::federated_identity::FederatedIdentityPolicy::default()
                .grant_audience,
            substrate,
            twin_worker_reader,
            feature_flags: pplx_space_feature_flags::FeatureFlagClient::disabled(),
            cluster_admission: None,
            route_ed25519_authority: None,
            list_page_max_bytes: list_page::MAX_SANDBOX_LIST_PAGE_BYTES,
        }
    }

    pub fn with_cluster_admission(
        substrate: Substrate,
        cluster_admission: crate::cluster_admission::ClusterSandboxAdmission,
    ) -> Self {
        let mut controller = Self::new(substrate);
        controller.cluster_admission = Some(std::sync::Arc::new(cluster_admission));
        controller
    }

    pub fn with_feature_flags(
        mut self,
        flags: pplx_space_feature_flags::FeatureFlagClient,
    ) -> Self {
        self.feature_flags = flags;
        self
    }

    pub fn with_route_ed25519_authority(
        mut self,
        authority: Option<
            std::sync::Arc<pplx_space_api_route::ed25519::SpaceApiRouteEd25519Authority>,
        >,
    ) -> Self {
        self.route_ed25519_authority = authority;
        self
    }

    pub fn managed_by(&self) -> &'static str {
        self.substrate.managed_by()
    }

    /// The substrate this controller drives.
    pub fn substrate(&self) -> &Substrate {
        &self.substrate
    }

    pub fn substrate_capabilities(&self) -> super::substrate::SubstrateCapabilities {
        self.substrate.capabilities()
    }

    /// [`super::substrate::Substrate::boots_template_twins`].
    pub fn boots_template_twins(&self) -> bool {
        self.substrate.boots_template_twins()
    }

    /// Which of this substrate's workers hold template campaigns from creating
    /// twins ([`super::substrate::TwinWorkerReader::read`]).
    pub async fn workers_not_reading_twins(
        &self,
        db: &Db,
    ) -> Result<
        pplx_space_runtime_upgrade_campaign_store::TwinReaders,
        pplx_space_postgres_pool::DbError,
    > {
        self.twin_worker_reader.read(db).await
    }

    /// Whether the substrate accepts a create pinned to a node pool (see
    /// [`SubstrateAdapter::check_node_pool_placement`]).
    pub fn check_node_pool_placement(
        &self,
        node_pool: &NodePoolName,
    ) -> Result<(), SubstrateError> {
        self.substrate.check_node_pool_placement(node_pool)
    }

    /// Whether this deployment records activating clients (see
    /// [`super::substrate::ActivationClientAttribution`]).
    pub fn activation_client_attribution(&self) -> super::substrate::ActivationClientAttribution {
        self.substrate.activation_client_attribution()
    }

    pub async fn set_node_schedulability(
        &self,
        request: super::substrate::NodeSchedulabilityRequest<'_>,
        desired: super::substrate::NodeSchedulability,
    ) -> Result<(), SubstrateError> {
        self.substrate
            .set_node_schedulability(request, desired)
            .await
    }

    pub fn node_cordon_states(&self) -> Option<std::collections::HashMap<String, bool>> {
        self.substrate.node_cordon_states()
    }

    pub async fn resolve_node_api_endpoint(
        &self,
        target: &NodeApiTarget<'_>,
    ) -> Result<String, SubstrateError> {
        self.substrate.resolve_node_api_endpoint(target).await
    }

    /// Used by the admin `:force-upload-local-snapshots` endpoint to
    /// trigger an on-node S3 upload for an already-suspended sandbox
    /// whose snapshot is still pinned to local disk. Returns once the
    /// on-node sbx-mgr has enqueued the upload on its durable worker.
    pub async fn enqueue_suspended_snapshot_backup(
        &self,
        sandbox_id: SandboxId,
        target: &NodeApiTarget<'_>,
    ) -> Result<(), SubstrateError> {
        self.substrate
            .enqueue_artifact_backup(
                sandbox_id,
                pplx_space_snapshot_model::ArtifactKind::Full,
                pplx_space_snapshot_model::BackupSource::CurrentInstance,
                target,
            )
            .await
            .map(|_| ())
    }

    pub async fn list_inventory_nodes(
        &self,
        role_filter: Option<&str>,
    ) -> Result<Option<Vec<NodeInventoryEntry>>, SubstrateError> {
        self.substrate.list_inventory_nodes(role_filter).await
    }

    /// Read the sandbox's wake-convergence signal fresh from Postgres.
    ///
    /// Used by data-plane failure handlers to decide whether an upstream
    /// connect failure happened while the sandbox was plausibly mid-wake. The
    /// sandbox row a request loaded at admission can be stale by the time the
    /// upstream connect fails, so this is a deliberate re-read at failure
    /// time — a single primary-key point lookup on a path that is rare by
    /// construction (it only runs after a proxied request already failed).
    pub async fn sandbox_wake_signal(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) -> Result<Option<SandboxWakeSignal>, ControllerError> {
        fetch_sandbox_wake_signal(db, sandbox_id)
            .await
            .map_err(|err| db_contention_error("failed to fetch sandbox wake signal", &err))
    }
}

/// The [`DbError`] a sandbox-store verb failed with: the store's error wraps
/// exactly one, so its classification reaches the caller unchanged.
fn sandbox_store_db_error(error: pplx_space_sandbox_store::SandboxStoreError) -> DbError {
    let pplx_space_sandbox_store::SandboxStoreError::Database(error) = error;
    error
}

/// Fetch a [`SandboxWakeSignal`] with a single primary-key point read.
///
/// The signal is the lifecycle plus the recency of the last lifecycle flip
/// (`lifecycle_changed_at`, maintained by the `sandboxes_lifecycle_changed_at`
/// trigger). The restore lease is deliberately not read: the
/// `sandboxes_clear_restore_lease` trigger nulls the lease inside the same
/// UPDATE that flips the row out of `restoring`, so an active lease can only
/// ever be observed together with `lifecycle = 'restoring'` — which already
/// classifies as waking on its own. The recency comparison runs in SQL
/// against the database's `NOW()` so it uses the same clock that wrote
/// `lifecycle_changed_at`.
pub(crate) async fn fetch_sandbox_wake_signal(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<Option<SandboxWakeSignal>, DbError> {
    let row = pplx_space_sandbox_store::runtime_access::runtime_access(
        db,
        sandbox_id,
        POST_WAKE_LISTENER_REBIND_GRACE.as_secs_f64(),
    )
    .await?;
    Ok(row.map(|row| {
        SandboxWakeSignal {
            // Normalize before parsing: the lifecycle column is fed from
            // substrate-reported status, so tolerate casing/whitespace
            // rather than silently treating `Restoring` as unknown.
            lifecycle: row
                .lifecycle
                .trim()
                .to_ascii_lowercase()
                .parse::<SandboxLifecycle>()
                .ok(),
            lifecycle_changed_recently: row.lifecycle_changed_recently,
        }
    }))
}

/// Wake-convergence signal for a sandbox, read fresh from the `sandboxes` row
/// at data-plane failure time (see [`SandboxController::sandbox_wake_signal`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SandboxWakeSignal {
    /// `None` when the stored lifecycle string didn't parse as a known state.
    pub lifecycle: Option<SandboxLifecycle>,
    /// Whether `lifecycle_changed_at` was within
    /// [`POST_WAKE_LISTENER_REBIND_GRACE`] of the database's `NOW()` at read
    /// time.
    pub lifecycle_changed_recently: bool,
}

impl SandboxWakeSignal {
    /// Whether an upstream connect failure observed *now* is plausibly the
    /// sandbox still waking rather than a genuine fault.
    ///
    /// True when the lifecycle is mid-wake — the suspend/restore cycle, or
    /// `starting`, which also covers the initial-create boot, where the guest
    /// equally hasn't bound its listeners yet and a bounded retryable shape
    /// converges — or when the row says `started` but the flip is recent: the
    /// post-wake listener-rebind window (see
    /// [`POST_WAKE_LISTENER_REBIND_GRACE`]). The recency arm also matches a
    /// sandbox that finished its *first* boot within the grace; that is the
    /// same tradeoff as `starting`, a retryable shape for a window bounded by
    /// the grace instead of a dead-end for a sandbox that is converging.
    ///
    /// Kept exhaustive (no `_` wildcard) so a future lifecycle forces a
    /// conscious decision here.
    pub fn is_plausibly_waking(self) -> bool {
        match self.lifecycle {
            Some(
                SandboxLifecycle::Suspended
                | SandboxLifecycle::Suspending
                | SandboxLifecycle::Pausing
                | SandboxLifecycle::Paused
                | SandboxLifecycle::Restoring
                | SandboxLifecycle::Resuming
                | SandboxLifecycle::Starting,
            ) => true,
            // The post-wake flip already landed but the guest may still be
            // re-establishing dynamic-port listeners; the restore lease was
            // trigger-cleared by the same UPDATE, so flip recency is the only
            // remaining wake evidence.
            Some(SandboxLifecycle::Started) => self.lifecycle_changed_recently,
            Some(
                SandboxLifecycle::Created
                | SandboxLifecycle::Creating
                | SandboxLifecycle::Stopping
                | SandboxLifecycle::Stopped
                | SandboxLifecycle::Deleting
                | SandboxLifecycle::Checkpointing
                | SandboxLifecycle::Quarantined
                | SandboxLifecycle::Failed,
            )
            | None => false,
        }
    }

    /// Whether the sandbox is gone for good (`failed` / `stopped`): retrying
    /// the data-plane request can never succeed. Checked *before*
    /// [`Self::is_plausibly_waking`] by the failure-shape mapper so terminal
    /// truth can never be masked by a waking signal.
    pub fn is_terminal(self) -> bool {
        matches!(
            self.lifecycle,
            Some(
                SandboxLifecycle::Failed
                    | SandboxLifecycle::Quarantined
                    | SandboxLifecycle::Stopped
            )
        )
    }
}

mod ingress;
pub(crate) mod lifecycle;
pub(crate) mod list_page;
mod org;
mod ports;
mod queries;
mod requested_size_metrics;
mod responses;
pub(crate) mod spaced;
pub(crate) use ingress::ingress_activation;
pub(crate) use lifecycle::reconnect::record_reconnect_attempt;
mod wake_completion;
pub use spaced::{
    SpacedFileChunkStream, SpacedFileEventStream, SpacedFileInfoStream, SpacedListOptions,
    SpacedProcessEventStream,
};
#[cfg(test)]
mod tests;
mod update_request;
mod updates;

use responses::*;

pub(crate) use org::sandbox_matches_federated_owner;
pub use org::{SandboxAccessScope, SandboxPageCursor};
pub use pplx_space_substrate::fetch_sandbox;
pub(crate) use queries::org_byok_enabled;
#[cfg(all(test, feature = "kubernetes"))]
pub(crate) use queries::pooled_prepare_error_is_reclaimable;
pub use queries::{FederatedSandboxCreateContext, RestoreForkDiskAsNewContext};
pub use responses::{sandbox_to_response, update_and_fetch_post_wake_sandbox};
pub(crate) use updates::{AccessIdleTimeoutOutcome, AutoLifecycleTouchOutcome};
