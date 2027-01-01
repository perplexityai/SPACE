use super::activation_support::{
    IdentityFreeDirectActivationAuthority, internal_request, sandbox_event_trigger,
    wake_target_state_from_proto,
};
use super::cleanup::{AsyncCleanupRequest, SynchronousCleanupRequest};
use super::cleanup_support::{CleanupCompletion, CleanupLockTryResult};
use super::create_support::*;
use super::network_policy::template_network_policy_from_proto;
use super::network_runtime::require_local_authority_peer;
use super::start_support::SandboxStartPath;
use super::tail_support::*;
use super::validation::{
    canonical_batched_sandbox_ids, reject_incompatible_template_arch,
    reject_incompatible_template_spaced_compatibility,
};
use super::*;

use pplx_space_events::{
    SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
    emit_sandbox_event,
};
use pplx_space_node_mgr_client::proto::{
    GetDiskUsageRequest as NodeGetDiskUsageRequest,
    MissingDiskUsageReason as NodeMissingDiskUsageReason,
};

/// Refuses a guarded lifecycle request whose `expected_policy_ref` is empty.
fn require_expected_policy_ref(method: &str, expected_policy_ref: &str) -> Result<(), Status> {
    if expected_policy_ref.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{method} requires expected_policy_ref"
        )));
    }
    Ok(())
}

/// Set in a request's extensions by `GuardedCreate` and `GuardedWake`: the
/// handler they run compares the pod UID the request names with the one a
/// STARTED or PAUSED sandbox's route names (see
/// [`super::create_support::refuse_another_live_pod`]). `Create` and `Wake`
/// requests don't carry it.
#[derive(Clone, Copy, Debug)]
pub(super) struct ComparesLivePodUid;

/// A guarded method's answer from the handler it runs. `Unimplemented` from
/// a guarded method means only that the method isn't served, so a handler's
/// own `Unimplemented` is answered as `FailedPrecondition`, with the same
/// message, details and metadata. Every other answer is returned unchanged.
pub(super) fn guarded_handler_status(status: Status) -> Status {
    if status.code() != tonic::Code::Unimplemented {
        return status;
    }
    Status::with_details_and_metadata(
        tonic::Code::FailedPrecondition,
        status.message().to_owned(),
        status.details().to_vec().into(),
        status.metadata().clone(),
    )
}

/// Project an on-node sandbox row onto the cheap wire inventory shape shared by
/// `list` and `list_build_referencing_sandboxes`. Keeping one projection means
/// a new `SandboxListElement` field is wired in both RPCs at once.
fn sandbox_list_element(row: &crate::db::SandboxListRow) -> SandboxListElement {
    SandboxListElement {
        sandbox_id: row.id.clone(),
        template: Some(row.template.clone()),
        lifecycle: Some(crate::proto::SandboxLifecycleState::from(row.state.lifecycle()) as i32),
        image_hash: row.template_hash.clone(),
        pool_template: row.pool_template.clone(),
        runtime: Some(row.runtime.clone()),
        created_at: Some(row.created_at.clone()),
        owner: Some(row.user.to_string()),
        cleanup: super::grpc_state_snapshot::cleanup_observation(
            super::grpc_state_snapshot::cleanup_owner(row.state),
            row.cleanup_completion,
        ),
    }
}

/// Bounds the opaque List cursor, which carries one sandbox ID.
const MAX_LIST_PAGE_TOKEN_BYTES: usize = 256;

/// List page size when the request leaves `page_size` unset (zero).
const DEFAULT_LIST_PAGE_SIZE: usize = pplx_space_rpc_contracts::inventory::READ_BATCH_ITEMS;

/// Assemble one List page within the encoded budget. A page that fits
/// continues where the store's page did; one the budget splits continues after
/// the last row it accounts for, including rows the owner filter hides, in
/// place of the store's cursor. Either way a page may be empty yet still
/// continue the scan.
fn list_page_response(
    page: crate::db::inventory_read::ListPage,
    template_manager_peer: bool,
) -> Result<Response<ListResponse>, Status> {
    use crate::db::inventory_read::ListPageRow;
    use pplx_space_rpc_contracts::inventory::{InventoryLimitExceeded, MAX_ENCODED_BYTES};

    // Leave room for the cursor field beside the elements.
    let element_budget = MAX_ENCODED_BYTES - (MAX_LIST_PAGE_TOKEN_BYTES + 8);
    let mut sandboxes = Vec::new();
    let mut encoded = 0usize;
    let mut cursor: Option<&str> = None;
    let mut next_after = page.next_after.as_deref();
    for row in &page.rows {
        let element = match row {
            ListPageRow::Decoded(row) => {
                if template_manager_peer && row.user.kind() != SandboxOwnerKind::TemplateManager {
                    cursor = Some(&row.id);
                    continue;
                }
                sandbox_list_element(row)
            }
            // Owner filtering must not treat an undecodable row as another
            // owner's; other observers see its identity instead.
            ListPageRow::Undecodable { error, .. } if template_manager_peer => {
                return Err(Status::internal(format!(
                    "db list failed: {}",
                    crate::db::describe_error(error)
                )));
            }
            ListPageRow::Undecodable {
                id,
                lifecycle,
                cleanup_state,
                error,
            } => {
                tracing::warn!(
                    sandbox_id = %id,
                    error = %crate::db::describe_error(error),
                    "listing sandbox identity after a row decode failure"
                );
                // The lifecycle and cleanup read apart from the fields that
                // failed, so they publish as a decoded row's would; only the
                // cleanup's completion is unknown.
                let status = match (lifecycle.as_deref(), cleanup_state.as_ref()) {
                    (Some(lifecycle), Ok(cleanup)) => {
                        SandboxStatus::from_columns(lifecycle, cleanup.as_deref())
                    }
                    _ => None,
                };
                let published = status.map(|status| status.lifecycle());
                SandboxListElement {
                    sandbox_id: id.clone(),
                    lifecycle: Some(published.map_or(
                        crate::proto::SandboxLifecycleState::Unspecified,
                        crate::proto::SandboxLifecycleState::from,
                    ) as i32),
                    cleanup: status.and_then(|status| {
                        super::grpc_state_snapshot::cleanup_observation(
                            super::grpc_state_snapshot::cleanup_owner(status),
                            None,
                        )
                    }),
                    ..SandboxListElement::default()
                }
            }
        };
        let len = prost::Message::encoded_len(&element);
        let framed = 1 + prost::length_delimiter_len(len) + len;
        if encoded + framed > element_budget {
            if cursor.is_none() {
                return Err(crate::inventory_budget::exceeded(InventoryLimitExceeded));
            }
            next_after = cursor;
            break;
        }
        encoded += framed;
        sandboxes.push(element);
        cursor = Some(row.id());
    }
    crate::inventory_budget::response(ListResponse {
        sandboxes,
        next_page_token: next_after.unwrap_or_default().to_owned(),
    })
}

pub(super) fn resumed_pool_create_response(
    (sandbox, resumed): (crate::db::SandboxRow, ResumeResponse),
    effective_mode: BootMode,
) -> CreateResponse {
    CreateResponse {
        log_path: Some(format!("{RUN_DIR}/{}/fc.log", sandbox.id)),
        sandbox_id: sandbox.id,
        pid: sandbox.pid,
        guest_ip: Some("169.254.0.21".to_string()),
        namespace: Some(format!("sns-{}", sandbox.uuid8)),
        vsock_uds_path: sandbox.vsock_uds_path,
        boot_mode_used: effective_mode.into(),
        route_identity: resumed.route_identity,
        effective_shape: resumed.effective_shape,
        ..Default::default()
    }
}

pub(super) fn pool_adoption_request(
    req: &CreateRequest,
    expected_policy_ref: Option<&pplx_space_net_common::EffectiveNetworkPolicyRef>,
    template: String,
    owner: String,
    auto_lifecycle: crate::proto::AutoLifecyclePolicy,
    auto_lifecycle_authority: i32,
    content_hash: Option<String>,
) -> AdoptPoolSandboxRequest {
    AdoptPoolSandboxRequest {
        expected_policy_sha256: expected_policy_ref
            .and_then(|reference| reference.sha256())
            .unwrap_or_default()
            .to_owned(),
        template,
        owner,
        env: req.env.clone(),
        auto_lifecycle: Some(auto_lifecycle),
        network_policy: req.network_policy.clone(),
        network_policy_generation: req.network_policy_generation,
        network_policy_authority: req.network_policy_authority,
        auto_lifecycle_authority,
        content_hash,
        template_network_policy: req.template_network_policy.clone(),
        template_network_policy_generation: req.template_network_policy_generation,
        template_network_policy_authority: req.template_network_policy_authority,
        route_identity: req.route_identity.clone(),
    }
}

impl SandboxManagerService {
    pub(super) fn finish_unpersisted_delete_cleanup(
        &self,
        sandbox_id: &str,
        persistence_error: Option<String>,
    ) -> Result<(), Status> {
        self.auto_lifecycle.remove_sandbox(sandbox_id);
        if let Some(error) = persistence_error {
            return Err(Status::internal(format!(
                "runtime cleanup completed but deleting transition could not be persisted for sandbox {sandbox_id}: {error}"
            )));
        }
        Ok(())
    }

    /// Resolve and verify the exact environment within 30 seconds, including connect.
    pub(super) async fn resolve_create_environment(
        &self,
        reference: pplx_space_execution_spec::EnvironmentReference,
        boot_component: Option<&pplx_space_execution_spec::ArtifactComponentMetadata>,
    ) -> Result<pplx_space_node_mgr_client::environment_selection::SelectedEnvironment, Status>
    {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut node = connect_node(&self.node_manager)
                .await
                .map_err(|error| Status::unavailable(error.to_string()))?;
            super::environment_selection::resolve_exact(&mut node, reference, boot_component).await
        })
        .await
        .map_err(|_| Status::deadline_exceeded("environment admission timed out"))?
    }

    pub(super) async fn create(
        &self,
        request: Request<CreateRequest>,
    ) -> Result<Response<CreateResponse>, Status> {
        let peer = self.authorize_peer(&request, "Create", ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR)?;
        let mut request = request;
        let environment = super::validation::normalize_environment_input(request.get_mut())?;
        let required_environment =
            super::validation::required_environment(request.get_ref(), environment)?;
        let span = tracing::info_span!("sbxmgr.create", template = %request.get_ref().template);
        let publish_node_state = !should_skip_node_publish(&request);
        let guarded = !request.get_ref().expected_policy_ref.is_empty();
        let compares_live_pod_uid = request.extensions().get::<ComparesLivePodUid>().is_some();
        // The default the template hint was checked against, which a guarded
        // Create answers for a new inheriting sandbox without asking again.
        let mut checked_default = None;
        let checked_default_slot = &mut checked_default;
        let mut result = async move {
            let req = request.get_ref();
            let sandbox_owner = Self::authorize_create_sandbox_owner(&peer, req)?;
            // A selected or required environment names the runtime, which
            // the create fills in once it knows the environment's binding.
            let (requested_boot_mode, requested_id) = if environment.is_some() {
                super::validation::validate_selected_create_fields(req)?;
                validate_create_request_fields(req)?
            } else if required_environment.is_some() {
                validate_create_request_fields(req)?
            } else {
                validate_create_request(req)?
            };
            if req.network_policy.is_some() {
                let authority = crate::db::PolicyAuthority::try_from(
                    req.network_policy_authority,
                )
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
                require_local_authority_peer(peer.principal(), authority)?;
            }
            // A requested-ID reuse returns before the policy decodes, so the
            // forward-rule refusal runs here, ahead of every path.
            if !super::network_policy::ACCEPTS_EGRESS_FORWARD_RULES
                && req
                    .network_policy
                    .as_ref()
                    .is_some_and(|policy| !policy.egress_forward_rules.is_empty())
            {
                return Err(Status::invalid_argument(
                    pplx_space_net_common::EGRESS_FORWARD_RULES_NOT_SUPPORTED,
                ));
            }
            let expected_policy_ref =
                super::network_policy::expected_policy_ref(&req.expected_policy_ref)?;
            super::guarded_writes::refuse_unguarded_create(
                self.requires_guarded_cluster_policy_writes,
                &peer,
                &sandbox_owner,
                req,
            )?;
            if req.auto_lifecycle.is_some() {
                let authority =
                    crate::db::PolicyAuthority::try_from(req.auto_lifecycle_authority)
                        .map_err(|error| Status::invalid_argument(error.to_string()))?;
                require_local_authority_peer(peer.principal(), authority)?;
            }
            // The reference is checked from the request alone, before any
            // node-manager or Template Manager call.
            if let Some(reference) = &expected_policy_ref {
                super::network_policy::require_create_policy_ref(
                    req,
                    requested_id,
                    template_network_policy_from_proto(
                        req.template_network_policy.as_ref(),
                        req.template_network_policy_generation,
                        req.template_network_policy_authority,
                    )?
                    .as_ref(),
                    reference,
                )?;
            }
            let preflight = match environment {
                Some(r) => Some(self.preflight_create_env(r, &mut request.get_mut().runtime).await?),
                None => None,
            };
            let req = request.get_ref();
            let template = &req.template;

            use pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope;
            let mut scope = template_lookup_scope(&sandbox_owner, req.sandbox_id.as_deref())?;
            if peer.principal() == UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI) {
                scope = match (scope, TemplateLookupScope::from_request(&request)?) {
                    (TemplateLookupScope::Sandbox { id, .. }, Some(TemplateLookupScope::Node(address))) =>
                        TemplateLookupScope::Sandbox { id, caller_node: Some(address) },
                    (scope @ TemplateLookupScope::Sandbox { .. }, Some(TemplateLookupScope::Cluster)) => scope,
                    (_, Some(scope @ (TemplateLookupScope::Node(_) | TemplateLookupScope::Cluster))) => scope,
                    (scope, None) => {
                        pplx_space_template_mgr_client::lookup_scope::metrics::template_lookup_compatibility("missing_scope");
                        scope
                    }
                    _ => return Err(Status::permission_denied("invalid remote template caller scope")),
                };
            }

            // Resolve template to content-addressed paths via template-manager.
            // If caller pinned a content_hash, use it; otherwise resolve newest.
            // A selected or required environment prefers its own build of the
            // rootfs, so a twin bound to it boots instead of its sibling;
            // otherwise any compatible build of the digest is checked below.
            let mut resolved_template = super::create_support::resolve_template_paths_requiring(
                self.template_resolver.as_ref(),
                pplx_space_template_mgr_client::proto::TemplateRef {
                    name: template.to_string(),
                    content_hash: req.content_hash.clone(),
                    tag: None,
                    environment: environment
                        .or(required_environment)
                        .map(|reference| reference.to_string()),
                },
                scope,
                required_environment.is_some(),
            )
            .await?;
            if let Some(required) = required_environment {
                super::validation::require_environment_partition(
                    required,
                    &resolved_template.execution,
                )?;
                let runtime = resolved_template.execution.runtime().kind;
                require_lifecycle_adapter(runtime)?;
                request.get_mut().runtime = runtime.alias().to_owned();
            }
            if let Some(p) = preflight {
                let rt = &mut request.get_mut().runtime;
                self.finish_create_env(p, rt, &mut resolved_template.execution).await?;
            }
            let req = request.get_ref();
            let template = &req.template;
            let runtime = &req.runtime;
            super::validation::validate_environment_create(
                req, environment, &resolved_template.execution,
            )?;
            let template_hint = template_network_policy_from_proto(
                req.template_network_policy.as_ref(),
                req.template_network_policy_generation,
                req.template_network_policy_authority,
            )?;
            super::network_policy::refuse_unguarded_forward_rules(
                expected_policy_ref.is_some(),
                req.network_policy.as_ref(),
                template_hint.as_ref(),
            )?;
            if let Some(policy) = &template_hint {
                *checked_default_slot = self
                    .template_network_policies
                    .require_hint(template, policy, req.network_policy.is_none())
                    .await?;
            }
            reject_incompatible_template_arch(
                template,
                resolved_template
                    .content_hash
                    .as_deref()
                    .unwrap_or("<unhashed>"),
                &resolved_template.arch,
            )?;
            let image = resolved_template.guest_image;
            if image.expects_agent() {
                reject_incompatible_template_spaced_compatibility(
                template,
                resolved_template
                    .content_hash
                    .as_deref()
                    .unwrap_or("<unhashed>"),
                resolved_template.spaced_version.as_deref(),
                    resolved_template.spaced_compatibility_family.as_deref(),
                )?;
            }

            let target = super::create_support::CreateTarget {
                snapshot_dir: resolved_template.snapshot_dir.as_deref(),
                execution: &resolved_template.execution,
                selected: environment.is_some(),
            };
            let (mut effective_mode, mut intent) =
                self.resolve_create_intent(req, requested_boot_mode, requested_id, target)?;
            if effective_mode == BootMode::BaseSnapshot {
                self.ensure_snapshot_restore_supported("create_base_snapshot")?;
            }
            let pool_template = req
                .pool_template
                .as_deref()
                .filter(|value| !value.is_empty());
            let auto_lifecycle =
                self.resolve_create_auto_lifecycle_policy(req, &resolved_template, pool_template)?;
            super::validation::validate_runtime_lifecycle_policy(resolved_template.execution.runtime().kind, &auto_lifecycle)?;
            let auto_lifecycle_authority = if req.auto_lifecycle.is_some() {
                crate::db::PolicyAuthority::try_from(req.auto_lifecycle_authority)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?
            } else {
                resolved_template.default_auto_lifecycle_authority
            };

            // A guarded inheriting Create under a cluster hint is refused
            // when the default it checked, or the one resolved with the
            // template whose authority a new row would store, is under local
            // authority. It runs before the pool path and before a cold
            // Create's first write; the adoption repeats it with the
            // default it reads.
            let refuse_local_default = || match &template_hint {
                Some(hint) => super::network_policy::refuse_guarded_local_default(
                    expected_policy_ref.is_some(),
                    checked_default_slot.as_ref(),
                    resolved_template.default_network_policy_authority,
                    hint,
                ),
                None => Ok(()),
            };

            // Pool path: adopt a paused pool sandbox
            let mut resp_from_pool = None;
            if matches!(intent, SandboxCreateIntent::AdoptPool) {
                refuse_local_default()?;
                super::validation::validate_execution_lifecycle_policy(Some(&resolved_template.execution), &auto_lifecycle)?;
                let adopt_req = internal_request(pool_adoption_request(
                    req,
                    expected_policy_ref.as_ref(),
                    template.clone(),
                    sandbox_owner.to_string(),
                    policy_to_proto(&auto_lifecycle),
                    auto_lifecycle_authority.as_proto_i32(),
                    resolved_template.content_hash.clone(),
                ));
                resp_from_pool = match self.adopt_pool_sandbox_outcome(adopt_req).await? {
                    super::grpc_pool_wait_clone::PoolAdoption::Adopted(resp) => Some(resp),
                    // Pool is an optimization: a donor the node won't run is
                    // skipped like any other ineligible donor.
                    super::grpc_pool_wait_clone::PoolAdoption::NoUsableDonor(status) => {
                        tracing::info!(template = %template, %status, "pool donor refused; creating without the pool");
                        (effective_mode, intent) = self.resolve_create_intent(
                            req,
                            BootMode::BaseSnapshot,
                            requested_id,
                            target,
                        )?;
                        if effective_mode == BootMode::BaseSnapshot {
                            self.ensure_snapshot_restore_supported("create_base_snapshot")?;
                        }
                        None
                    }
                };
            }
            if let Some(resp) = resp_from_pool {
                let adopted = resp.into_inner();

                let mut response = if req.autostart {
                    // Pool members were fully started and paused after readiness before
                    // adoption. Do not spend create --blocking latency on a fresh guest
                    // probe here; resume_sandbox is the handoff point.
                    let resumed = self.resume_with_row(internal_request(ResumeRequest {
                        activation_auto_lifecycle: None,
                        expected_execution_generation: None,
                        sandbox_id: adopted.sandbox_id,
                        blocking: false,
                        ready_timeout_secs: None,
                    }))
                    .await?;
                    resumed_pool_create_response(resumed, effective_mode)
                } else {
                    CreateResponse {
                        sandbox_id: adopted.sandbox_id,
                        boot_mode_used: effective_mode.into(),
                        ..Default::default()
                    }
                };
                // The adoption checked the default itself, which may be newer
                // than the one this Create checked.
                response.accepted_policy_ref = adopted.accepted_policy_ref;
                return Ok(Response::new(response));
            }

            let SandboxCreateIntent::Create { requested_id } = intent else {
                return Err(Status::internal("pool adoption did not complete"));
            };
            if let Some(requested_id) = requested_id {
                let template_hash = template_create_hash(
                    &resolved_template.template_dir,
                    resolved_template.content_hash.as_deref(),
                )?;
                let mut receipt_guard = self.write_gate.try_lock_for_read(
                    &requested_id.to_string(), super::write_gate::Reader::ActivationReceipt,
                );
                if let Some(mut existing) = self.lookup_requested_sandbox(requested_id)? {
                    let identity = super::activation_support::space_api_route_identity_from_create_request(req)?;
                    super::activation_support::validate_route_identity_sandbox(&identity, &existing.id)?;
                    // GuardedCreate: the pod UID the request names, compared
                    // with a STARTED or PAUSED row's on every read below.
                    let live_pod_uid = compares_live_pod_uid.then_some(identity.pod_uid.as_ref());
                    if let Some(pod_uid) = live_pod_uid {
                        refuse_another_live_pod("GuardedCreate", &existing, pod_uid)?;
                    }
                    let requested = RequestedSandboxCreateSpec {
                        template,
                        template_hash: &template_hash,
                        user: &sandbox_owner,
                        runtime,
                        rootfs_size_mb: req.rootfs_size_mb,
                        pool_template,
                        volume_encryption: req.volume_encryption,
                        auto_lifecycle: &auto_lifecycle,
                        environment,
                        required_environment,
                    };
                    let mut auto_lifecycle_changed =
                        requested_sandbox_create_auto_lifecycle_changed(&existing, &requested);
                    check_requested_reuse(&existing, &requested)?;
                    // A reuse writes no policy, so its reference is compared
                    // with the policy the sandbox holds, as a Start's is,
                    // before the reuse writes anything. An inheriting
                    // sandbox's template default may wait on Template
                    // Manager, so it is fetched without the artifact lock;
                    // the lock is then taken again, the row read again and
                    // checked again, and the reference compared with that
                    // row's policy. The read under the wake lock must
                    // still hold the override, generation and authority
                    // compared. A policy written after that read shows in
                    // the answer, which the caller compares.
                    let mut compared = None;
                    if let Some(reference) = &expected_policy_ref {
                        super::network_policy::refuse_reference_on_pool_member(
                            &existing, "Create",
                        )?;
                        let mut fetched_default = None;
                        if existing.network_policy_override.is_none()
                            && !super::auth_lookup::sandbox_is_orphaned(&existing)
                        {
                            drop(receipt_guard.take());
                            fetched_default = Some(
                                self.template_network_policies
                                    .get_or_fetch(&existing.template)
                                    .await,
                            );
                            receipt_guard = self.write_gate.try_lock_for_read(
                                &existing.id, super::write_gate::Reader::ActivationReceipt,
                            );
                            existing = self
                                .lookup_requested_sandbox(requested_id)?
                                .ok_or_else(|| {
                                    Status::not_found(format!(
                                        "requested sandbox {} disappeared",
                                        existing.id
                                    ))
                                })?;
                            check_requested_reuse(&existing, &requested)?;
                            if let Some(pod_uid) = live_pod_uid {
                                refuse_another_live_pod("GuardedCreate", &existing, pod_uid)?;
                            }
                            super::network_policy::refuse_reference_on_pool_member(
                                &existing, "Create",
                            )?;
                            auto_lifecycle_changed =
                                requested_sandbox_create_auto_lifecycle_changed(&existing, &requested);
                        }
                        let held = self
                            .reused_sandbox_policy(&existing, fetched_default)
                            .await?;
                        super::network_policy::require_start_policy_ref(
                            &existing, &held, reference,
                        )
                        .inspect_err(|refusal| {
                            self.policy_refresh.after_refusal(refusal, &existing);
                        })?;
                        compared = Some(super::create_support::ComparedPolicy::of(&existing));
                    }

                    if auto_lifecycle_changed {
                        drop(receipt_guard);
                        let sandbox_id = existing.id.clone();
                        let wake_lock = self.auto_lifecycle.wake_lock(&sandbox_id);
                        let _guard = wake_lock.lock().await;
                        receipt_guard = self.write_gate.try_lock_for_read(
                            &sandbox_id, super::write_gate::Reader::ActivationReceipt,
                        );
                        {
                            let db = self.db_conn()?;
                            existing = crate::db::read::sandbox(&db, &sandbox_id)
                                .map_err(|e| Status::internal(format!("db lookup failed: {e}")))?
                                .ok_or_else(|| {
                                    Status::not_found(format!(
                                        "requested sandbox {sandbox_id} disappeared"
                                    ))
                                })?;
                            let mismatches =
                                requested_sandbox_create_mismatches(&existing, &requested);
                            if !mismatches.is_empty() {
                                return Err(Status::already_exists(format!(
                                    "requested sandbox {} exists with incompatible create parameters: {}",
                                    existing.id,
                                    mismatches.join(", ")
                                )));
                            }
                            if existing.state.is_cleanup_owned() {
                                return Err(Status::unavailable(format!(
                                    "requested sandbox {} is still completing activation cleanup; retry",
                                    existing.id
                                )));
                            }
                            if !requested_create_reuse_state(existing.state) {
                                return Err(Status::already_exists(format!(
                                    "requested sandbox {} already exists in state {}",
                                    existing.id, existing.state
                                )));
                            }
                            if let Some(pod_uid) = live_pod_uid {
                                refuse_another_live_pod("GuardedCreate", &existing, pod_uid)?;
                            }
                            if let Some(compared) = &compared {
                                super::create_support::require_compared_policy(compared, &existing)?;
                            }
                            super::validation::validate_execution_lifecycle_policy(existing.execution_metadata.as_ref(), &auto_lifecycle)?;
                            if existing.auto_lifecycle != auto_lifecycle {
                                update_existing_sandbox_create_auto_lifecycle(
                                    &db,
                                    &sandbox_id,
                                    existing.state,
                                    &auto_lifecycle,
                                    live_pod_uid,
                                )?;
                                existing = crate::db::read::sandbox(&db, &sandbox_id)
                                    .map_err(|e| {
                                        Status::internal(format!("db lookup failed: {e}"))
                                    })?
                                    .ok_or_else(|| {
                                        Status::not_found(format!(
                                            "requested sandbox {sandbox_id} disappeared"
                                        ))
                                    })?;
                            }
                        }
                    }

                    // req.env is neither validated nor applied on reuse: the
                    // row's env is authoritative (warm-pool adoption and the
                    // Update RPC rewrite it after create) and a restore pod's
                    // request env is a lossy reconstruction. See the doc
                    // comment on requested_sandbox_create_mismatches. Counts
                    // only — env values are sensitive.
                    let request_env_differs = req.env.len() != existing.process_env.len()
                        || req
                            .env
                            .iter()
                            .any(|(k, v)| existing.process_env.get(k) != Some(v));
                    if request_env_differs {
                        tracing::info!(
                            sandbox_id = %existing.id,
                            row_env_count = existing.process_env.len(),
                            request_env_count = req.env.len(),
                            "request env differs from sandbox row env on requested-id reuse; keeping row env"
                        );
                    }

                    return Ok(Response::new(create_response_for_existing_sandbox(
                        &existing,
                        effective_mode,
                        receipt_guard,
                    )));
                }
            }

            // A new sandbox only: a reused row is compared with the
            // reference above, by the policy it holds.
            refuse_local_default()?;

            // Reused IDs return above before selection. Cluster placement and
            // pool identity keep their exact environment, which the node must
            // still admit before the row is persisted.
            if environment.is_none() && resolved_template.execution.environment().is_some() {
                if super::validation::allows_node_local_environment_selection(req) {
                    resolved_template.execution = self.select_compatible_execution(
                        &resolved_template.execution,
                        pplx_space_node_mgr_client::proto::ExecutionEnvironmentSelection::ColdBoot,
                    ).await?;
                } else {
                    self.admit_exact_execution(&resolved_template.execution).await?;
                }
            }

            super::validation::validate_execution_lifecycle_policy(Some(&resolved_template.execution), &auto_lifecycle)?;

            self.create_with_id(CreateWithIdArgs {
                guest_image: resolved_template.guest_image,
                req,
                sandbox_owner: &sandbox_owner,
                effective_mode,
                id: requested_id.unwrap_or_else(Uuid::now_v7).to_string(),
                template_dir: &resolved_template.template_dir,
                execution: resolved_template
                    .execution
                    .environment()
                    .map(|_| &resolved_template.execution),
                snapshot_dir_resolved: resolved_template.snapshot_dir.as_deref(),
                snapshot_vcpu: resolved_template.snapshot_vcpu,
                content_hash_resolved: resolved_template.content_hash.as_deref(),
                auto_lifecycle: &auto_lifecycle,
                auto_lifecycle_authority,
                default_network_policy_authority: resolved_template.default_network_policy_authority,
            })
            .await
        }
        .instrument(span)
        .await;
        // What Create committed is published even when its guarded answer
        // can't be read below.
        if publish_node_state && let Ok(response) = result.as_ref() {
            mark_sandbox_dirty(&self.db, &response.get_ref().sandbox_id);
        }
        if guarded
            && let Ok(response) = result.as_ref()
            && response.get_ref().accepted_policy_ref.is_empty()
        {
            // A reuse answers the default its sandbox holds now: the one the
            // hint check read can be older after the wake-lock wait.
            let response = response.get_ref();
            let template_default = (!response.reused_existing)
                .then_some(checked_default)
                .flatten();
            let accepted = self
                .held_policy_ref(&response.sandbox_id, template_default)
                .await;
            result = result.and_then(|mut response| {
                response.get_mut().accepted_policy_ref = accepted?;
                Ok(response)
            });
        }
        if let Ok(response) = result.as_mut() {
            response.get_mut().environment = environment.map(|reference| reference.to_string());
        }
        result
    }

    /// The reference of the effective policy `sandbox_id` holds, taking
    /// `template_default`, when given, as its template's default.
    async fn held_policy_ref(
        &self,
        sandbox_id: &str,
        template_default: Option<super::network_policy::EffectiveNetworkPolicy>,
    ) -> Result<String, Status> {
        let sandbox = self.lookup_sandbox(sandbox_id)?;
        let policy = self
            .effective_network_policy_with_default(&sandbox, template_default)
            .await?;
        Ok(super::network_policy::effective_network_policy_ref(&sandbox, &policy)?.to_string())
    }

    pub(super) async fn start(
        &self,
        request: Request<StartRequest>,
    ) -> Result<Response<StartResponse>, Status> {
        self.start_with_runtime_upgrade(
            request,
            super::start::StartAdmission {
                refuses_unguarded_forward_rules: true,
                ..Default::default()
            },
        )
        .await
    }

    /// `GuardedCreate`: [`Self::create`] for a caller that always carries
    /// `expected_policy_ref`. An empty reference is refused with
    /// `InvalidArgument` before any row or node call; otherwise the request
    /// runs as `Create`, and a handler's `Unimplemented` is answered as
    /// `FailedPrecondition` (see [`guarded_handler_status`]).
    pub(super) async fn guarded_create(
        &self,
        request: Request<CreateRequest>,
    ) -> Result<Response<CreateResponse>, Status> {
        self.authorize_peer(&request, "GuardedCreate", ALLOW_SANDBOX_GUARDED_LIFECYCLE)?;
        require_expected_policy_ref("GuardedCreate", &request.get_ref().expected_policy_ref)?;
        let mut request = request;
        request.extensions_mut().insert(ComparesLivePodUid);
        self.create(request).await.map_err(guarded_handler_status)
    }

    /// `GuardedWake`: [`Self::wake`] for the pod named in
    /// `start_context.route_identity.pod_uid`. Only root may send it. A
    /// request without that pod UID, with `target_state` STOPPED, or with
    /// `suspend_restore_storage_uri`, `suspend_restore_source_node`,
    /// `expected_local_artifact_id` or `runtime_upgrade` is refused with
    /// `InvalidArgument` before any row or node call, and a sandbox with no
    /// row with `NotFound`.
    /// Otherwise the request runs as `Wake`. A blocking call with
    /// `implicit_wake_source` that the sandbox's wake policy refuses is
    /// answered without the wait below, as `Wake` answers it. Under the wake
    /// lock it waits while a transition moves the row, a cleanup owns it or an
    /// activation is armed on it (a non-blocking one answers
    /// `WAKE_TRANSITION_WAIT` and starts nothing), then refuses a STARTED or
    /// PAUSED sandbox whose route names another pod, or none, with
    /// `FailedPrecondition` before it adopts, resumes or starts anything, and
    /// goes on from the row it compared. Start's first read, each read after a
    /// lock wait, the reads before and after a restore adopts a local
    /// checkpoint, and the read after route adoption compare the row and its
    /// state again. While the row has no running guest they also compare the
    /// node execution of the row the Wake decided from, as Start's claim and
    /// the resume write do. When one of them or the activity timer write finds
    /// the row moving, settled in another state or on another node execution,
    /// or a transition or a cleanup that owns the row refuses the route
    /// adoption, the Wake reads the row again and decides from it, or answers
    /// `WAKE_TRANSITION_WAIT` when non-blocking. A route adoption refused for
    /// any other reason is answered as it is. Under the activation lock,
    /// before a start or restore claims the row, the route's generation and
    /// open claim, and the wake policy of a blocking call with
    /// `implicit_wake_source`, are checked again with the same answers. The
    /// resume write compares the pod UID again in its own transaction. Route
    /// adoption compares the pod UID again on the row it reads, also when it
    /// has nothing to write, and inside the adoption write's own transaction.
    /// The row the answer is built from is compared too: a STARTED or PAUSED
    /// row that names another pod or none, and for an answer other than a
    /// non-blocking `WAKE_TRANSITION_WAIT` a row in any state that names
    /// another pod, is answered with `FailedPrecondition` after the Wake's own
    /// writes, which stay. A non-blocking `WAKE_TRANSITION_WAIT` carries the
    /// route only when it names the requested pod. The row can still change
    /// once the answer is sent, so the caller checks the route it gets back. A
    /// handler's `Unimplemented` is answered as `FailedPrecondition` (see
    /// [`guarded_handler_status`]).
    pub(super) async fn guarded_wake(
        &self,
        request: Request<WakeRequest>,
    ) -> Result<Response<WakeResponse>, Status> {
        self.authorize_peer(&request, "GuardedWake", ALLOW_SANDBOX_GUARDED_WAKE)?;
        let start = request.get_ref().start_context.as_ref();
        let names_pod = start
            .and_then(|start| start.route_identity.as_ref())
            .and_then(|identity| identity.pod_uid.as_deref())
            .is_some_and(|pod_uid| !pod_uid.is_empty());
        if !names_pod {
            return Err(Status::invalid_argument(
                "GuardedWake requires start_context.route_identity.pod_uid",
            ));
        }
        if request.get_ref().target_state == crate::proto::WakeTargetState::Stopped as i32 {
            return Err(Status::invalid_argument(
                "GuardedWake doesn't take target_state STOPPED",
            ));
        }
        if start.is_some_and(|start| {
            start.suspend_restore_storage_uri.is_some()
                || start.suspend_restore_source_node.is_some()
                || start.expected_local_artifact_id.is_some()
        }) {
            return Err(Status::invalid_argument(
                "GuardedWake doesn't take suspend_restore_storage_uri, \
                 suspend_restore_source_node or expected_local_artifact_id",
            ));
        }
        if request.get_ref().runtime_upgrade.is_some() {
            return Err(Status::invalid_argument(
                "GuardedWake doesn't take runtime_upgrade",
            ));
        }
        let mut request = request;
        request.extensions_mut().insert(ComparesLivePodUid);
        self.wake(request).await.map_err(guarded_handler_status)
    }

    /// `GuardedStart`: [`Self::start`] for a caller that always carries
    /// `expected_policy_ref`. An empty reference is refused with
    /// `InvalidArgument` before any row or node call; otherwise the request
    /// runs as `Start`, and a handler's `Unimplemented` is answered as
    /// `FailedPrecondition` (see [`guarded_handler_status`]).
    pub(super) async fn guarded_start(
        &self,
        request: Request<StartRequest>,
    ) -> Result<Response<StartResponse>, Status> {
        self.authorize_peer(&request, "GuardedStart", ALLOW_SANDBOX_GUARDED_LIFECYCLE)?;
        require_expected_policy_ref("GuardedStart", &request.get_ref().expected_policy_ref)?;
        self.start(request).await.map_err(guarded_handler_status)
    }

    /// [`Self::start`] with what sandbox-manager's own caller may claim
    /// beyond the wire request: the cold boot of a runtime upgrade, which may
    /// pass that upgrade's activation fence, or the node execution the start
    /// was decided on. The caller's authorization is checked exactly as for
    /// any Start.
    pub(super) async fn start_with_runtime_upgrade(
        &self,
        request: Request<StartRequest>,
        admission: super::start::StartAdmission,
    ) -> Result<Response<StartResponse>, Status> {
        let peer = self.authorize_peer(&request, "Start", ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR)?;
        let req = request.get_ref().clone();
        if req.activation_auto_lifecycle.is_some() {
            self.authorize_peer(
                &request,
                "Start.activation_auto_lifecycle",
                ALLOW_SANDBOX_START_CONTEXT,
            )?;
        }
        let target_state = wake_target_state_from_proto(req.target_state)?;
        self.authorize_netns_start_context(&request, "Start.netns_path", &req.netns_path)?;
        if let Some(context) = &req.restore_artifact_as_new {
            self.authorize_peer(
                &request,
                "Start.restore_artifact_as_new",
                ALLOW_SANDBOX_START_CONTEXT,
            )?;
            Self::authorize_sandbox_owner_label(&peer, &context.target_owner)?;
        }
        if req.operation_activation_attempt_id.is_some() {
            self.authorize_peer(
                &request,
                "Start.operation_activation_attempt_id",
                ALLOW_SANDBOX_START_CONTEXT,
            )?;
        }
        if req.cold_boot_target_environment.is_some()
            || req.checkpoint.as_deref()
                == Some(cold_boot_restore_intent::SUSPEND_COLD_BOOT_CHECKPOINT)
        {
            self.authorize_peer(
                &request,
                "Start.cold_boot_target_environment",
                ALLOW_SANDBOX_START_CONTEXT,
            )?;
        }
        // Nothing here can run a cold-boot restore yet, so a well-formed one
        // is refused before any lookup, staging or launch.
        if let Some(intent) = cold_boot_restore_intent::decode_cold_boot_restore_intent(&req)? {
            return Err(cold_boot_restore_intent::refuse_unsupported(&intent));
        }
        // Restores may target a sandbox that does not have a local row yet;
        // start_sandbox stages the durable artifact and inserts it.
        let checkpoint = req.checkpoint.as_deref().unwrap_or("");
        let identity_free_direct_authority = match self.lookup_sandbox(&req.sandbox_id) {
            Ok(sandbox) => {
                self.authorize_template_manager_sandbox(&peer, &sandbox, "Start")?;
                let authority = Self::identity_free_start_authority(&peer, &sandbox);
                if req.route_identity.is_none()
                    && true
                    && authority == IdentityFreeDirectActivationAuthority::Denied
                {
                    return Err(Status::failed_precondition(
                        "identity-free operator Start/Restore cannot advance a control-plane-owned sandbox under strict route identity enforcement; use the SPACE API",
                    ));
                }
                authority
            }
            Err(status)
                if status.code() == tonic::Code::NotFound
                    && Self::start_can_materialize_missing_sandbox(&req) =>
            {
                IdentityFreeDirectActivationAuthority::Denied
            }
            Err(status) => return Err(status),
        };
        let restrict_to_template_manager_owned = Self::is_template_manager_peer(&peer);
        let span = tracing::info_span!(
            "sbxmgr.start",
            sandbox_id = %req.sandbox_id,
            blocking = req.blocking,
            from_warm = req.from_warm,
            start_path = SandboxStartPath::from_request(&req).as_str(),
            start_execution_path = tracing::field::Empty,
            checkpoint_present = !checkpoint.is_empty(),
            target_state = %target_state,
            template = tracing::field::Empty,
            content_hash = tracing::field::Empty,
            runtime = tracing::field::Empty,
            initial_state = tracing::field::Empty,
            has_rootfs = tracing::field::Empty,
            has_snapshot = tracing::field::Empty,
        );
        let sandbox_id = req.sandbox_id.clone();
        let publish_node_state = !should_skip_node_publish(&request);
        let result = async move {
            self.start_sandbox_with_upgrade_authority(
                req,
                restrict_to_template_manager_owned,
                identity_free_direct_authority,
                admission,
            )
            .await
        }
        .instrument(span)
        .await;
        if publish_node_state && result.is_ok() {
            mark_sandbox_dirty(&self.db, &sandbox_id);
        }
        result
    }

    pub(super) fn start_can_materialize_missing_sandbox(req: &StartRequest) -> bool {
        req.checkpoint
            .as_deref()
            .is_some_and(|checkpoint| !checkpoint.is_empty())
            || req.restore_artifact_as_new.is_some()
    }

    pub(super) async fn stop(
        &self,
        request: Request<StopRequest>,
    ) -> Result<Response<StopResponse>, Status> {
        self.stop_of_execution(request, None).await
    }

    /// `StopExecution`: [`Self::stop`] of one sandbox, admitted only while
    /// its row holds the execution `expected_execution` names. Every refusal
    /// before admission carries the not-admitted trailer, as `Stop`'s do. A
    /// handler's `Unimplemented` is answered as `FailedPrecondition` (see
    /// [`guarded_handler_status`]).
    pub(super) async fn stop_execution(
        &self,
        request: Request<StopExecutionRequest>,
    ) -> Result<Response<StopResponse>, Status> {
        use pplx_space_sbx_mgr_client::stop_not_admitted_status as not_admitted;
        self.authorize_peer(&request, "StopExecution", ALLOW_SANDBOX_GUARDED_LIFECYCLE)
            .map_err(not_admitted)?;
        let (metadata, extensions, req) = request.into_parts();
        let expected = super::cleanup::ExpectedExecution::from_wire(
            "StopExecution",
            &req.sandbox_id,
            req.expected_execution.as_ref(),
        )
        .map_err(not_admitted)?;
        let request = Request::from_parts(
            metadata,
            extensions,
            StopRequest {
                sandbox_id: req.sandbox_id,
                template_filter: None,
                blocking: req.blocking,
                immediate_kill: req.immediate_kill,
            },
        );
        self.stop_of_execution(request, Some(expected))
            .await
            .map_err(guarded_handler_status)
    }

    async fn stop_of_execution(
        &self,
        request: Request<StopRequest>,
        expected_execution: Option<super::cleanup::ExpectedExecution>,
    ) -> Result<Response<StopResponse>, Status> {
        // Mark every refusal before admission: `Unavailable` alone can't tell
        // one from a connection that dropped after admission.
        use pplx_space_sbx_mgr_client::stop_not_admitted_status as not_admitted;
        let names_execution = expected_execution.is_some();
        let peer = self
            .authorize_peer(&request, "Stop", ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR)
            .map_err(not_admitted)?;
        let _request_permit = self.cleanup_request_permit().await.map_err(not_admitted)?;
        let publish_node_state = !should_skip_node_publish(&request);
        let req = request.get_ref();
        let requested_id = req.sandbox_id.parse::<SandboxId>().map_err(|error| {
            not_admitted(Status::invalid_argument(format!(
                "Stop requires one exact sandbox UUID: {error}"
            )))
        })?;
        let template_filter = req.template_filter.as_deref().filter(|s| !s.is_empty());
        let blocking = req.blocking;
        let immediate_kill = req.immediate_kill;

        // `StopExecution` selects any row; its admission then decides, under
        // the cleanup fence, from the runtime and the row as they are there.
        let to_stop = match &expected_execution {
            Some(_) => self
                .resolve_lifecycle_target(requested_id, None, false, false)
                .await
                .map_err(not_admitted)?,
            None => self
                .resolve_lifecycle_target(
                    requested_id,
                    template_filter,
                    Self::is_template_manager_peer(&peer),
                    true,
                )
                .await
                .map_err(not_admitted)?,
        };
        // With no row and no sandbox cache directory, `StopExecution` answers
        // OK with no IDs only once no registered runtime is running.
        if names_execution && to_stop.is_none() {
            self.unselected_execution_stop_look(requested_id)
                .await
                .map_err(not_admitted)?;
        }

        let mut stopped_ids: Vec<String> = Vec::new();
        if let Some((id, runtime_label)) = &to_stop {
            let emit_stop_requested = || {
                let mut details = SandboxEventDetails::default();
                if let Some(trigger) = sandbox_event_trigger(&request) {
                    details = details.trigger(trigger);
                }
                emit_sandbox_event(
                    id,
                    SandboxEventType::StopRequested,
                    SandboxEventSource::SbxManager,
                    details,
                );
            };
            // `StopExecution` reports a request only once its admission
            // finds something to stop.
            if !names_execution {
                emit_stop_requested();
            }
            let (sandbox_id, uuid8) =
                Self::cleanup_identity(id, runtime_label.as_ref()).map_err(not_admitted)?;
            let completion = CleanupCompletion::MarkStopped;
            // Admission decides from the state it supersedes, under its fence.
            let guest_flush = if immediate_kill {
                crate::db::cleanup_jobs::GuestFlush::Forbidden
            } else {
                crate::db::cleanup_jobs::GuestFlush::BeforeTermination
            };
            let admission = match self
                .admit_selected_cleanup_of_execution(
                    sandbox_id,
                    completion,
                    immediate_kill,
                    !blocking,
                    template_filter,
                    Self::is_template_manager_peer(&peer),
                    expected_execution,
                )
                .await
            {
                Ok(admission) => admission,
                // No registered runtime running and nothing holding the row:
                // nothing was compared or written, and nothing is stopped.
                Err(super::cleanup::CleanupAdmissionError::NothingToStop) => {
                    return Ok(Response::new(StopResponse {
                        stopped_ids: Vec::new(),
                    }));
                }
                // A `StopExecution` whose admission may have committed
                // returns its error unmarked; a plain `Stop` marks it.
                Err(error) if names_execution && error.outcome_unknown() => {
                    return Err(error.into_status());
                }
                Err(error) => return Err(not_admitted(error.into_status())),
            };
            if names_execution {
                emit_stop_requested();
            }

            // Stop sidecar monitoring and snapshot scheduling
            self.watchdog.remove_sandbox(id).await;
            self.snapshot_scheduler.remove_sandbox(id).await;

            if admission.is_unpersisted_for_sandbox(sandbox_id)? {
                let persistence_error = self
                    .run_cleanup_after_persistence_failure(
                        SynchronousCleanupRequest {
                            sandbox_id: id,
                            uuid8: uuid8.as_str(),
                            keep_filesystem: true,
                            context: "cleanup after unpersisted stop",
                            completion,
                            published_artifact: None,
                            immediate_kill,
                            guest_flush,
                        },
                        admission,
                    )
                    .await?;
                if let Some(error) = persistence_error {
                    return Err(Status::internal(format!(
                        "runtime cleanup completed but stopping transition could not be persisted for sandbox {id}: {error}"
                    )));
                }
            } else if blocking {
                self.run_admitted_stop_to_completion(
                    SynchronousCleanupRequest {
                        sandbox_id: id,
                        uuid8: uuid8.as_str(),
                        keep_filesystem: true,
                        context: "cleanup after stop",
                        completion,
                        published_artifact: None,
                        immediate_kill,
                        // Admission persisted the stop's decision; this asks nothing.
                        guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                    },
                    admission,
                )
                .await?;
            } else {
                self.schedule_admitted_async_cleanup(
                    AsyncCleanupRequest {
                        sandbox_id,
                        uuid8,
                        keep_filesystem: true,
                        context: "cleanup after stop",
                        completion,
                        immediate_kill,
                        // Admission persisted the stop's decision; this asks nothing.
                        guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                        persist_intent: false,
                        cleanup_id: None,
                    },
                    admission,
                )
                .await;
            }

            stopped_ids.push(id.to_string());
        }

        if publish_node_state {
            mark_sandboxes_dirty(&self.db, stopped_ids.clone());
        }
        Ok(Response::new(StopResponse { stopped_ids }))
    }

    pub(super) async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        self.delete_with_auto_lifecycle_expectation(request, None)
            .await
    }

    /// `DeleteExecution`: [`Self::delete`] of one sandbox, admitted only
    /// while its row holds the execution `expected_execution` names. Every
    /// refusal before admission carries the not-admitted trailer `Stop` uses.
    /// A handler's `Unimplemented` is answered as `FailedPrecondition` (see
    /// [`guarded_handler_status`]).
    pub(super) async fn delete_execution(
        &self,
        request: Request<DeleteExecutionRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        use pplx_space_sbx_mgr_client::stop_not_admitted_status as not_admitted;
        self.authorize_peer(&request, "DeleteExecution", ALLOW_SANDBOX_GUARDED_LIFECYCLE)
            .map_err(not_admitted)?;
        let (metadata, extensions, req) = request.into_parts();
        let expected = super::cleanup::ExpectedExecution::from_wire(
            "DeleteExecution",
            &req.sandbox_id,
            req.expected_execution.as_ref(),
        )
        .map_err(not_admitted)?;
        let request = Request::from_parts(
            metadata,
            extensions,
            DeleteRequest {
                sandbox_id: req.sandbox_id,
                template_filter: None,
                blocking: req.blocking,
                discard_retained_filesystem_reason: None,
            },
        );
        self.delete_of_execution(request, None, Some(expected))
            .await
            .map_err(guarded_handler_status)
    }

    pub(super) async fn delete_with_auto_lifecycle_expectation(
        &self,
        request: Request<DeleteRequest>,
        expectation: Option<crate::auto_lifecycle_delete_receipts::AutoLifecycleDeleteExpectation>,
    ) -> Result<Response<DeleteResponse>, Status> {
        self.delete_of_execution(request, expectation, None).await
    }

    async fn delete_of_execution(
        &self,
        request: Request<DeleteRequest>,
        expectation: Option<crate::auto_lifecycle_delete_receipts::AutoLifecycleDeleteExpectation>,
        expected_execution: Option<super::cleanup::ExpectedExecution>,
    ) -> Result<Response<DeleteResponse>, Status> {
        // A `DeleteExecution` marks every refusal before admission, as `Stop`
        // does; a plain `Delete` returns them unchanged.
        let names_execution = expected_execution.is_some();
        let pre = |status: Status| {
            if names_execution {
                pplx_space_sbx_mgr_client::stop_not_admitted_status(status)
            } else {
                status
            }
        };
        let peer = self
            .authorize_peer(&request, "Delete", ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR)
            .map_err(pre)?;
        let _request_permit = self.cleanup_request_permit().await.map_err(pre)?;
        let publish_node_state = !should_skip_node_publish(&request);
        let req = request.get_ref();
        let requested_id = req.sandbox_id.parse::<SandboxId>().map_err(|error| {
            pre(Status::invalid_argument(format!(
                "Delete requires one exact sandbox UUID: {error}"
            )))
        })?;
        let template_filter = req.template_filter.as_deref().filter(|s| !s.is_empty());
        let blocking = req.blocking;
        if expectation.is_some() && template_filter.is_some() {
            return Err(Status::internal(
                "auto-lifecycle delete requires one exact sandbox id",
            ));
        }
        if expectation.is_some() && requested_id.to_string() != req.sandbox_id {
            return Err(Status::internal(
                "auto-lifecycle delete requires a canonical sandbox id",
            ));
        }
        let discard = match req.discard_retained_filesystem_reason.as_deref() {
            Some(raw) => {
                self.authorize_peer(
                    &request,
                    "Delete.discard_retained_filesystem",
                    ALLOW_RETAINED_FILESYSTEM_DISCARD,
                )?;
                if expectation.is_some() || template_filter.is_some() {
                    return Err(Status::invalid_argument(
                        "a discard delete names one sandbox and takes no template filter",
                    ));
                }
                Some(
                    super::retained_filesystem_discard::DiscardReason::parse(raw)
                        .map_err(|error| Status::invalid_argument(error.to_string()))?,
                )
            }
            None => None,
        };

        let to_delete = self
            .resolve_lifecycle_target(
                requested_id,
                template_filter,
                Self::is_template_manager_peer(&peer),
                false,
            )
            .await
            .map_err(pre)?;

        if discard.is_some() && to_delete.is_none() {
            // A discard names the row the operator inspected; one that isn't
            // here is the wrong target, not a delete that already happened.
            return Err(Status::not_found(format!(
                "no sandbox {requested_id} on this node to discard"
            )));
        }
        let mut deleted_ids: Vec<String> = Vec::new();

        for (id, runtime_label) in to_delete.iter() {
            let (sandbox_id, uuid8) =
                Self::cleanup_identity(id, runtime_label.as_ref()).map_err(pre)?;
            let (clone_disposal, quarantined) = {
                let db = self
                    .db
                    .lock()
                    .map_err(|_| pre(Status::internal("sandbox database mutex poisoned")))?;
                let episode = crate::db::read::sandbox_view(&db, id)
                    .cleanup_episode()
                    .strict()
                    .map_err(|e| pre(Status::internal(format!("read clone disposal: {e}"))))?
                    .filter(|episode| episode.completion == CleanupCompletion::DeletePoolClone);
                let quarantined = episode.is_some()
                    && crate::db::read::sandbox_view(&db, id)
                        .current_status()
                        .map_err(|e| {
                            pre(Status::internal(format!("read clone disposal state: {e}")))
                        })?
                        .and_then(Result::ok)
                        .is_some_and(|status| status.is_unowned(SandboxState::Quarantined));
                (episode, quarantined)
            };
            if names_execution && clone_disposal.is_some() {
                // A pool clone's disposal is not an execution a caller named.
                return Err(pre(Status::failed_precondition(
                    "prepared clone disposal owns this sandbox",
                )));
            }
            if discard.is_some() && clone_disposal.is_some() {
                return Err(
                    super::cleanup::CleanupAdmissionError::DiscardNotApplicable { sandbox_id }
                        .into_status(),
                );
            }
            if let Some(episode) = clone_disposal {
                if episode.requested_at.is_none() && !quarantined {
                    return Err(Status::failed_precondition(
                        "pool clone publication still owns this sandbox",
                    ));
                }
                if quarantined {
                    if Self::is_template_manager_peer(&peer) || expectation.is_some() {
                        return Err(Status::failed_precondition(
                            "clone disposal hold requires an explicit operator delete after repair",
                        ));
                    }
                    let CleanupLockTryResult::Acquired(_guard) = self.try_cleanup_fence(id) else {
                        return Err(Status::unavailable("clone disposal is busy"));
                    };
                    let db = self
                        .db
                        .lock()
                        .map_err(|_| Status::internal("sandbox database mutex poisoned"))?;
                    if let Some(template) = template_filter {
                        Self::check_cleanup_selection(&db, id, Some(template), false)?;
                    }
                    if !crate::db::rearm_prepared_clone_disposal(&db, id, episode.id)
                        .map_err(|e| Status::internal(format!("rearm clone disposal: {e}")))?
                    {
                        return Err(Status::aborted("clone disposal hold changed"));
                    }
                }
                if blocking {
                    self.run_cleanup_episode_to_completion(
                        SynchronousCleanupRequest {
                            sandbox_id: id,
                            uuid8: uuid8.as_str(),
                            keep_filesystem: false,
                            context: "explicit prepared clone disposal",
                            completion: CleanupCompletion::DeletePoolClone,
                            published_artifact: None,
                            immediate_kill: false,
                            guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                        },
                        episode.id,
                    )
                    .await?;
                } else {
                    self.schedule_async_cleanup(AsyncCleanupRequest {
                        sandbox_id,
                        uuid8,
                        keep_filesystem: false,
                        context: "explicit prepared clone disposal",
                        completion: CleanupCompletion::DeletePoolClone,
                        immediate_kill: false,
                        guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                        persist_intent: false,
                        cleanup_id: Some(episode.id),
                    });
                }
                mark_sandbox_dirty(&self.db, id);
                deleted_ids.push(id.clone());
                continue;
            }
            let completion = CleanupCompletion::DeleteRow;
            if let Some(reason) = &discard {
                // Logged before admission: admission commits the row's
                // `deleting` state, which startup recovery finishes as a
                // delete after a restart, so the reason is on record first.
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    discard_reason = %reason,
                    "operator discard delete requested: erasing a retained filesystem that may \
                     be the sandbox's only copy, if admitted"
                );
            }
            let admission = match (expectation, &discard) {
                (Some(expectation), _) => {
                    self.admit_auto_lifecycle_delete(sandbox_id, expectation)
                        .await
                }
                (None, Some(_)) => {
                    self.admit_retained_filesystem_discard(sandbox_id, !blocking)
                        .await
                }
                (None, None) => {
                    self.admit_selected_cleanup_of_execution(
                        sandbox_id,
                        completion,
                        false,
                        !blocking,
                        template_filter,
                        Self::is_template_manager_peer(&peer),
                        expected_execution.clone(),
                    )
                    .await
                }
            }
            .map_err(|error| {
                // Admission that may have committed is not a refusal.
                if error.outcome_unknown() {
                    error.into_status()
                } else {
                    pre(error.into_status())
                }
            })?;
            if let Some(reason) = &discard {
                emit_sandbox_event(
                    id,
                    SandboxEventType::DeleteRequested,
                    SandboxEventSource::SbxManager,
                    SandboxEventDetails::default()
                        .trigger(SandboxEventTrigger::User)
                        .operation(super::retained_filesystem_discard::DISCARD_OPERATION)
                        .reason(reason.as_str()),
                );
            }

            // Admission owns the authoritative lifecycle row under the
            // per-sandbox cleanup lock. Monitoring is removed only after that
            // claim succeeds, so a deferred delete leaves the sandbox intact.
            self.watchdog.remove_sandbox(id).await;
            self.snapshot_scheduler.remove_sandbox(id).await;

            if admission.is_unpersisted_for_sandbox(sandbox_id)? {
                let persistence_error = self
                    .run_cleanup_after_persistence_failure(
                        SynchronousCleanupRequest {
                            sandbox_id: id,
                            uuid8: uuid8.as_str(),
                            keep_filesystem: false,
                            context: "cleanup after unpersisted delete",
                            completion,
                            published_artifact: None,
                            immediate_kill: Self::cleanup_immediate_kill(completion),
                            guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                        },
                        admission,
                    )
                    .await?;
                self.finish_unpersisted_delete_cleanup(id, persistence_error)?;
            } else if blocking {
                self.run_admitted_cleanup_to_completion(
                    SynchronousCleanupRequest {
                        sandbox_id: id,
                        uuid8: uuid8.as_str(),
                        keep_filesystem: false,
                        context: "cleanup after delete",
                        completion,
                        published_artifact: None,
                        immediate_kill: Self::cleanup_immediate_kill(completion),
                        guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                    },
                    admission,
                )
                .await?;
            } else {
                self.schedule_admitted_async_cleanup(
                    AsyncCleanupRequest {
                        sandbox_id,
                        uuid8,
                        keep_filesystem: false,
                        context: "cleanup after delete",
                        completion,
                        immediate_kill: Self::cleanup_immediate_kill(completion),
                        guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
                        persist_intent: false,
                        cleanup_id: None,
                    },
                    admission,
                )
                .await;
            }
            self.auto_lifecycle.remove_sandbox(id);

            deleted_ids.push(id.to_string());
            if publish_node_state {
                mark_sandbox_dirty(&self.db, id);
            }
        }
        Ok(Response::new(DeleteResponse { deleted_ids }))
    }

    pub(super) async fn list(
        &self,
        request: Request<ListRequest>,
    ) -> Result<Response<ListResponse>, Status> {
        let peer = self.authorize_peer(&request, "List", ALLOW_SANDBOX_OBSERVER_OR_TMPLMGR)?;
        let template_manager_peer = Self::is_template_manager_peer(&peer);
        let ListRequest {
            page_size,
            page_token,
            pool_members_only,
        } = request.into_inner();
        if page_token.len() > MAX_LIST_PAGE_TOKEN_BYTES {
            return Err(Status::invalid_argument("page_token is invalid"));
        }
        let limit = match page_size {
            0 => DEFAULT_LIST_PAGE_SIZE,
            size => usize::try_from(size)
                .unwrap_or(usize::MAX)
                .min(pplx_space_rpc_contracts::inventory::MAX_ITEMS),
        };
        let scope = if pool_members_only {
            crate::db::inventory_read::ListPageScope::PoolMembers
        } else {
            crate::db::inventory_read::ListPageScope::All
        };
        let page = self
            .storage(move |db| {
                crate::db::scan::list_page(db, &page_token, limit, scope)
                    .map_err(|error| error.into_status())
            })
            .await?;
        list_page_response(page, template_manager_peer)
    }

    pub(super) async fn list_build_referencing_sandboxes(
        &self,
        request: Request<ListBuildReferencingSandboxesRequest>,
    ) -> Result<Response<ListBuildReferencingSandboxesResponse>, Status> {
        self.authorize_peer(
            &request,
            "ListBuildReferencingSandboxes",
            ALLOW_SANDBOX_OBSERVER_OR_TMPLMGR,
        )?;
        let db_rows = self
            .storage(|db| {
                crate::db::scan::all_sandboxes(
                    db,
                    crate::db::scan::RpcListRows {
                        rpc: "ListBuildReferencingSandboxes",
                    },
                )
                .map_err(|error| error.into_status())
            })
            .await?;

        // Deliberately NOT filtered by owner — an adopted pool sandbox is
        // user-owned yet still references its parent build. The only filter is
        // the state scope: rows whose `instance` subvolume is being torn down
        // (`Deleting`) no longer pin the parent.
        let sandboxes = db_rows
            .iter()
            .filter(|row| row.state.holds_parent_referencing_instance_subvolume())
            .map(sandbox_list_element)
            .collect();

        Ok(crate::inventory_budget::unary_list_response(
            "ListBuildReferencingSandboxes",
            ListBuildReferencingSandboxesResponse { sandboxes },
        ))
    }

    pub(super) async fn get_disk_usage(
        &self,
        request: Request<GetDiskUsageRequest>,
    ) -> Result<Response<GetDiskUsageResponse>, Status> {
        self.authorize_peer(&request, "GetDiskUsage", ALLOW_SANDBOX_OBSERVER)?;
        let sandbox_ids = canonical_batched_sandbox_ids(&request.get_ref().sandbox_ids)?;
        if sandbox_ids.is_empty() {
            return Err(Status::invalid_argument("sandbox_ids is required"));
        }

        let mut response = GetDiskUsageResponse::default();
        for batch in sandbox_ids.chunks(pplx_space_rpc_contracts::inventory::READ_BATCH_ITEMS) {
            let batch = self.disk_usage_batch(batch.to_vec()).await?;
            response.usage_bytes.extend(batch.usage_bytes);
            response.missing_ids.extend(batch.missing_ids);
        }
        crate::inventory_budget::response(response)
    }

    async fn disk_usage_batch(
        &self,
        sandbox_ids: Vec<String>,
    ) -> Result<GetDiskUsageResponse, Status> {
        let (resolved_ids, mut missing_ids) = self
            .storage(move |db| {
                let mut resolved_ids = Vec::with_capacity(sandbox_ids.len());
                let mut missing_ids = Vec::new();
                for id in sandbox_ids {
                    if crate::db::read::sandbox_view(db, &id)
                        .exists()
                        .map_err(|error| {
                            Status::internal(format!("read sandbox identity: {error}"))
                        })?
                    {
                        resolved_ids.push(id);
                    } else {
                        missing_ids.push(SbxMissingDiskUsageId {
                            id,
                            reason: SbxMissingDiskUsageReason::SandboxNotFound as i32,
                        });
                    }
                }
                Ok((resolved_ids, missing_ids))
            })
            .await?;

        let mut usage_bytes = std::collections::HashMap::new();
        if !resolved_ids.is_empty() {
            let mut client = connect_node(&self.node_manager)
                .await
                .map_err(|e| Status::unavailable(format!("cannot connect to node-manager: {e}")))?;
            let response = client
                .get_disk_usage(NodeGetDiskUsageRequest {
                    sandbox_ids: resolved_ids,
                })
                .await
                .map_err(|error| {
                    Status::new(
                        error.code(),
                        format!("node-manager GetDiskUsage failed: {error}"),
                    )
                })?
                .into_inner();
            usage_bytes = response.usage_bytes;
            missing_ids.extend(response.missing_ids.into_iter().map(|missing| {
                let reason = match NodeMissingDiskUsageReason::try_from(missing.reason)
                    .unwrap_or(NodeMissingDiskUsageReason::Unspecified)
                {
                    NodeMissingDiskUsageReason::InstancePathMissing
                    | NodeMissingDiskUsageReason::Unspecified => {
                        SbxMissingDiskUsageReason::InstancePathMissing
                    }
                };
                SbxMissingDiskUsageId {
                    id: missing.id,
                    reason: reason as i32,
                }
            }));
        }

        Ok(GetDiskUsageResponse {
            usage_bytes,
            missing_ids,
        })
    }
}

#[cfg(test)]
mod create_after_lookup_tests;
#[cfg(test)]
mod create_environment_tests;
#[cfg(test)]
mod create_required_environment_tests;
#[cfg(test)]
mod create_template_lookup_tests;
#[cfg(test)]
mod guarded_create_tests;
#[cfg(test)]
mod guarded_live_pod_tests;
#[cfg(test)]
mod guarded_methods_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod unpersisted_cleanup_tests;
#[cfg(test)]
mod warm_slot_create_tests;
