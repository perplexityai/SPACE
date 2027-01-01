//! Warm-pool adoption: pooled wake and route-identity requests, split-receipt
//! capability waits, placement re-admission, and per-sandbox setup applied to
//! an adopted pod.

use super::*;
use crate::SandboxPodKey;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_net_common::{EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope};
use pplx_space_policy_authority::expected_cluster_policy_ref;
use pplx_space_substrate_placement::environment_placement::{
    BoundEnvironmentError, pool_pod_environment,
};

pub(crate) fn pooled_route_identity_adoption_request(
    claim: &PooledExecutionClaim,
) -> Result<pplx_space_sbx_mgr_client::proto::WakeRequest, ControllerError> {
    let pool_slot_id = pooled_route_activation_id(claim)?;
    pooled_wake_request(
        claim,
        pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(pool_slot_id),
        pplx_space_sbx_mgr_client::proto::WakeTargetState::Paused,
    )
}

pub(super) fn pooled_wake_request(
    claim: &PooledExecutionClaim,
    activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    target_state: pplx_space_sbx_mgr_client::proto::WakeTargetState,
) -> Result<pplx_space_sbx_mgr_client::proto::WakeRequest, ControllerError> {
    let pod_uid = claim.pod_uid.as_ref().ok_or_else(|| {
        ControllerError::internal("Kubernetes pooled claim is missing its pod UID route")
    })?;
    Ok(pplx_space_sbx_mgr_client::proto::WakeRequest {
        implicit_wake_source: 0,
        sandbox_id: claim.sandbox_id.to_string(),
        blocking: true,
        start_context: Some(pplx_space_sbx_mgr_client::proto::WakeStartContext {
            memory_declared: false,
            activation_auto_lifecycle: None,
            expected_execution_generation: None,
            operation_activation_attempt_id: None,
            vcpu: claim.vcpu,
            memory_mib: claim.memory_mib,
            netns_path: None,
            suspend_restore_storage_uri: None,
            suspend_restore_source_node: None,
            expected_local_artifact_id: None,
            route_identity: Some(pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                sandbox_id: None,
                route_generation: Some(claim.execution_generation),
                current_node_id: claim.active_node_id.map(|node_id| node_id.to_string()),
                execution_generation: i64::try_from(claim.execution_generation).ok(),
                pod_uid: Some(pod_uid.to_string()),
                activation_attempt_id: Some(activation_attempt_id.to_string()),
                substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Kubernetes
                    as i32,
            }),
        }),
        // A ready pool member is Paused, so this adopts route identity without
        // resuming it. If the invariant is violated and the VM is already
        // Started, Wake preserves Started rather than pausing a live VM.
        target_state: target_state as i32,
        runtime_upgrade: None,
    })
}

pub(super) async fn wait_for_pooled_split_receipt_capability(
    node_api: &mut NodeApiClient,
    deadline: Instant,
) -> Result<(), ControllerError> {
    let mut last_error = "worker did not advertise split operation receipts".to_string();
    loop {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return Err(ControllerError::service_unavailable(format!(
                "pooled sandbox operation-receipt capability was not ready before split activation: {last_error}"
            )));
        };
        match node_api
            .health_service_serving(
                pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
                remaining.min(START_WAIT_CONNECT_TIMEOUT),
            )
            .await
        {
            Ok(true) => return Ok(()),
            Ok(false) => {
                last_error =
                    "worker node-api reported operation receipts as NOT_SERVING".to_string();
            }
            Err(error) => last_error = error.to_string(),
        }
        if tokio::time::timeout_at(deadline, tokio::time::sleep(START_WAIT_FAST_POLL_INTERVAL))
            .await
            .is_err()
        {
            return Err(ControllerError::service_unavailable(format!(
                "pooled sandbox operation-receipt capability was not ready before split activation: {last_error}"
            )));
        }
    }
}

pub(super) fn pooled_metadata_update_error_is_reclaimable(status: &tonic::Status) -> bool {
    status.code() == Code::DeadlineExceeded
        || pplx_space_common_grpc::is_temporary_tcp_failure(status)
}

pub(super) enum AdmittedPoolPodPlacement {
    Adopt,
    Transient,
    Invalidate,
}

impl KubernetesSubstrate {
    /// Whether an admitted warm pod's node is somewhere this sandbox may run,
    /// by the same rules `claim_pooled_execution` admits a claim under. Only
    /// the outcomes that claim path *adopts* answer
    /// [`AdmittedPoolPodPlacement::Adopt`]; a transient catalog failure
    /// answers [`AdmittedPoolPodPlacement::Transient`] so the admitted claim
    /// can be retried, and every other outcome answers
    /// [`AdmittedPoolPodPlacement::Invalidate`]. Metrics stay with the
    /// ordinary claim path, which owns the placement-admission series.
    pub(super) async fn admitted_pool_pod_placement_admits(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
        pod: Option<&SandboxPodView>,
    ) -> AdmittedPoolPodPlacement {
        let resolved = match self
            .node_group_placement
            .resolve(
                NodeGroupResolvePath::PoolClaim,
                PlacementSubject::Sandbox(request.actor.org_id),
                request.template,
            )
            .await
        {
            Ok(resolved) => resolved,
            Err(error @ NodeGroupPlacementResolveError::Catalog(_)) => {
                tracing::warn!(
                    template = request.template,
                    %error,
                    "failed transiently to resolve node-group placement for an admitted warm-pool slot; keeping claim for retry"
                );
                return AdmittedPoolPodPlacement::Transient;
            }
            Err(error) => {
                tracing::info!(
                    template = request.template,
                    %error,
                    "could not resolve node-group placement for an admitted warm-pool slot"
                );
                return AdmittedPoolPodPlacement::Invalidate;
            }
        };
        let admits = match resolved.placement() {
            None => match resolved {
                ResolvedPlacement::Unprovisioned => matches!(
                    pooled_pod_node_group(&self.k8s.caches, pod),
                    PooledPodNodeGroup::Unlabeled
                ),
                ResolvedPlacement::Disabled | ResolvedPlacement::Placed(_) => true,
            },
            Some(placement) => {
                placement.admits_shared_capacity()
                    && matches!(
                        pooled_pod_node_admission(&self.k8s.caches, placement, pod),
                        PooledPodAdmission::Admitted
                    )
            }
        };
        if admits {
            AdmittedPoolPodPlacement::Adopt
        } else {
            AdmittedPoolPodPlacement::Invalidate
        }
    }
}

impl KubernetesSubstrate {
    /// With the environment placement gate on, whether warm pod `pod`'s node
    /// publishes the environment `claim`'s slot runs under: its pool's
    /// release's binding, which the pool rendered the pod for
    /// ([`pool_pod_environment`]), not the release a create resolves to now,
    /// which a default move can change after the claim. A claim with no
    /// slot release reads the binding of the build of `template` at its
    /// content hash, as a cold-built pod would require. A pod built while the
    /// gate was off or shadow carries no requirement, and node affinity is
    /// ignored once a pod runs, so a node can lose the label under a pod it
    /// already holds. Unbound work, and every mode but on, admits. A node the
    /// cache doesn't have is [`PooledPodEnvironment::Unknown`], as for the
    /// node-group check: a cold Node reflector says nothing about the node.
    pub(crate) async fn pooled_pod_environment(
        &self,
        template: &str,
        claim: &PooledExecutionClaim,
        pod: Option<&SandboxPodView>,
    ) -> Result<PooledPodEnvironment, SubstrateError> {
        let gate = self.k8s.environment_placement;
        if !gate.refuses() {
            return Ok(PooledPodEnvironment::Admitted);
        }
        let environment = match claim.template_release_id {
            Some(release_id) => match pool_pod_environment(
                gate,
                self.store.pool(),
                release_id,
                template,
                &claim.content_hash,
            )
            .await
            {
                Ok(env) => env,
                Err(BoundEnvironmentError::Database(err)) => {
                    return Err(err).db_context("failed to read warm-pool pod environment");
                }
                Err(error) => {
                    return Err(SubstrateError::Failed {
                        message: error.to_string(),
                    });
                }
            },
            None => {
                self.template_pod_environment(template, &claim.content_hash)
                    .await?
            }
        };
        let Some(environment) = environment else {
            return Ok(PooledPodEnvironment::Admitted);
        };
        // The node's labels say where the pod may run, not what its worker
        // booted: a pod warmed before the gate went `on` carries no
        // requirement, so its worker booted what it would with the gate off.
        if environment.required
            && pod.is_some_and(|pod| !pod_boots_environment(pod, &environment.reference))
        {
            return Ok(PooledPodEnvironment::NotBooted);
        }
        let Some(node) = pod
            .and_then(SandboxPodView::node_name)
            .and_then(|name| self.k8s.caches.node_by_name(name))
        else {
            return Ok(PooledPodEnvironment::Unknown);
        };
        let published = node.metadata.labels.as_ref().is_some_and(|labels| {
            pplx_space_sandbox_pod::node_publishes_environment(labels, &environment.reference)
        });
        Ok(if published {
            PooledPodEnvironment::Admitted
        } else {
            PooledPodEnvironment::NotPublished
        })
    }
}

/// Whether warm pod `pod`'s worker booted a build of `environment`: the pod
/// records it as its environment and tells the shim to require it
/// (`CreateRequest.required_environment`), as a pod rendered with the gate
/// `on` does. A pod without the requirement booted what the worker boots with
/// the gate off.
fn pod_boots_environment(pod: &SandboxPodView, environment: &EnvironmentReference) -> bool {
    pod.annotation(SandboxPodKey::EnvironmentRequired)
        == Some(pplx_space_sandbox_pod::ENVIRONMENT_REQUIRED_ANNOTATION_VALUE)
        && pod.annotation(SandboxPodKey::Environment) == Some(environment.to_string().as_str())
}

/// What [`KubernetesSubstrate::pooled_pod_environment`] says of a warm pod's
/// worker and node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PooledPodEnvironment {
    /// The node publishes the work's environment, or nothing is gated.
    Admitted,
    /// The node's labels don't publish the work's environment.
    NotPublished,
    /// The pod's worker wasn't told to boot the work's environment: the pod
    /// carries no requirement, as one warmed before the gate went `on` does,
    /// or requires another environment.
    NotBooted,
    /// The cache doesn't have the pod's node.
    Unknown,
}

impl KubernetesSubstrate {
    async fn apply_pooled_execution_auto_lifecycle_with_client(
        client: &mut RetryingWorkerApiClient<'_>,
        claim: &PooledExecutionClaim,
        policy: &AutoLifecyclePolicy,
    ) -> Result<(), ControllerError> {
        client
            .set_sandbox_auto_lifecycle_policy(
                pplx_space_sbx_mgr_client::proto::SetAutoLifecyclePolicyRequest {
                    sandbox_id: claim.sandbox_id.to_string(),
                    policy: Some(
                        pplx_space_sbx_mgr_client::auto_lifecycle::policy::policy_to_proto(policy),
                    ),
                    authority: PolicyAuthority::Cluster.as_proto_i32(),
                },
                WARM_POOL_SETUP_RPC_TIMEOUT,
            )
            .await
            .map_err(|err| {
                ControllerError::service_unavailable(format!(
                    "pooled sandbox data-plane auto lifecycle policy update failed: {err}"
                ))
            })?;

        Ok(())
    }

    /// Apply every per-sandbox setup step to an already-booted warm-pool pod via
    /// gRPC, mirroring what a cold create bakes into the pod spec.
    ///
    /// This is the warm-pool consumer of [`PerSandboxSetup`]; the cold consumer
    /// is [`PerSandboxSetup::into_cold_pod_metadata`]. `setup` is consumed by an
    /// exhaustive destructure so a new setup field fails to compile here until it
    /// is handled — the structural guarantee that adoption can't silently skip a
    /// cold-path setup step.
    pub(super) async fn apply_adopted_per_sandbox_setup(
        &self,
        client: &mut NodeApiClient,
        claim: &PooledExecutionClaim,
        setup: PerSandboxSetup,
        network_policy_generation: u64,
        expected_network_policy_ref: Option<EffectiveNetworkPolicyRef>,
        template_default: (&pplx_space_net_common::NetworkPolicyV1, u64),
    ) -> Result<(), ControllerError> {
        let mut client = RetryingWorkerApiClient::new(client);
        let sandbox_id = claim.sandbox_id;
        let PerSandboxSetup {
            sandbox_owner,
            user_id,
            org_id,
            process_env,
            auto_lifecycle,
            network_policy,
            node_fs,
            // Always false for adoption (pool members are plaintext by
            // construction and encrypted creates bypass the pool); nothing to
            // apply to the already-booted pod.
            volume_encryption: _,
            disk_io_limits: _,
            // Labeled by `label_adopted_execution` before the adoption
            // committed.
            client_id: _,
        } = setup;
        // The pool pod's user_id/org_id annotations carry the pool's identity;
        // adoption conveys the adopter's identity through the owner update below
        // (the owner encodes the user). Those pod annotations are cold-boot
        // metadata and are not rewritten here. If they ever become load-bearing
        // post-adoption, patch them alongside the network-policy annotation.
        let _ = (user_id, org_id);
        // Node-fs permissions can't be applied from the API process (node-mgr is
        // only reachable via sbx-mgr). They are ensured eagerly by sbx-mgr's
        // shared resume path before the VM resumes (`resume_after_wake_lock`),
        // which every adoption wake funnels through. Listed here so a future
        // node-fs requirement is surfaced at this destructure. (Irrefutable
        // today; adding a `NodeFilesystemSetup` variant makes this a compile
        // error until handled.)
        let NodeFilesystemSetup::EnsureArtifactDirPermissions = node_fs;

        // Step: sandbox metadata. Flip the sandbox from the pool's root owner
        // to the adopter and replace process env before wake.
        let env_count = process_env.as_map().len();
        let process_env = std::collections::HashMap::<String, String>::from(process_env);
        client
            .update_sandbox(
                pplx_space_sbx_mgr_client::proto::UpdateRequest {
                    sandbox_id: claim.sandbox_id.to_string(),
                    vcpu: None,
                    memory_mib: None,
                    pids_max: None,
                    expected_current_owner: Some(
                        pplx_space_accounts::ROOT_SANDBOX_OWNER.as_str().to_string(),
                    ),
                    owner: Some(sandbox_owner.as_str().to_string()),
                    process_env,
                    replace_process_env: true,
                },
                WARM_POOL_SETUP_RPC_TIMEOUT,
            )
            .instrument(tracing::info_span!(
                "substrate.k8s.pool.update_sandbox_metadata.client",
                sandbox_id = %sandbox_id,
                env_count,
            ))
            .await
            .map_err(|err| {
                if err.code() == Code::FailedPrecondition {
                    ControllerError::conflict(format!(
                        "pooled sandbox metadata update failed: {err}"
                    ))
                } else if pooled_metadata_update_error_is_reclaimable(&err) {
                    ControllerError::service_unavailable(format!(
                        "pooled sandbox metadata update failed: {err}"
                    ))
                } else if err.code() == Code::Cancelled {
                    ControllerError::new(
                        axum::http::StatusCode::REQUEST_TIMEOUT,
                        format!("pooled sandbox metadata update failed: {err}"),
                    )
                } else {
                    ControllerError::internal(format!(
                        "pooled sandbox metadata update failed: {err}"
                    ))
                }
            })?;

        // Step: network policy. Apply the effective policy to sbx-mgr's local DB
        // before waking the sandbox.
        let NetworkPolicySetup {
            override_policy,
            effective_policy,
            authority,
        } = network_policy;
        // This closes the window where a sandbox
        // adopted with a non-default policy (e.g. allow_internet_access=false)
        // could wake up enforcing the pool's original default policy and rely on
        // the periodic reconciler to correct it asynchronously.
        //
        // Why sbx-mgr can target this sandbox as a non-pool network identity:
        // K8s pool pods are created by the containerd shim calling sbx-mgr
        // Create without setting pool_template, so pool_template = NULL in
        // sbx-mgr's SQLite from the start (unlike direct pool sandboxes, which
        // use AdoptPoolSandbox to clear a real pool_template marker). The
        // sbx-mgr reconcile-enqueue gate also requires netgtw_pid IS NOT NULL;
        // sync_to_gateway below verifies the live gateway and fails if it cannot
        // confirm the policy.
        //
        // sync_to_gateway: true makes sbx-mgr call refresh_network_policy on a
        // live net-gateway before returning, rather than enqueuing the background
        // reconciler. This closes the window entirely: the gateway confirms the
        // new policy before wake_sandbox is called. If the gateway is not live,
        // sbx-mgr returns Unavailable and the create path rolls back this claimed
        // pool pod instead of waking it with an unconfirmed policy.
        const MAX_ADOPTION_POLICY_RESYNC_ATTEMPTS: usize = 2;

        let mut current_override_policy = override_policy;
        let mut current_effective_policy = effective_policy;
        let mut current_generation = network_policy_generation;
        let mut current_expected_ref = expected_network_policy_ref;
        let mut current_template_policy = template_default.0.clone();
        let mut current_template_generation = template_default.1;

        let (
            set_policy_response,
            keeps_newer_override,
            inherit_template,
            installed_policy,
            installed_reference,
        ) = {
            let mut resync_attempts = 0usize;
            loop {
                let inherit_template = current_override_policy.is_none();
                let policy_proto =
                    pplx_space_substrate::override_request_policy(current_override_policy.as_ref());
                let set_policy_response = client
                    .set_sandbox_network_policy(
                        adopted_set_network_policy_request(
                            pplx_space_sbx_mgr_client::proto::SetNetworkPolicyRequest {
                                sandbox_id: claim.sandbox_id.to_string(),
                                policy: policy_proto,
                                inherit_template,
                                policy_generation: current_generation,
                                authority: authority.as_proto_i32(),
                                sync_to_gateway: true,
                                ..Default::default()
                            },
                            current_expected_ref.as_ref(),
                            (&current_template_policy, current_template_generation),
                        ),
                        WARM_POOL_SETUP_RPC_TIMEOUT,
                    )
                    .instrument(tracing::info_span!(
                        "substrate.k8s.pool.set_network_policy.client",
                        sandbox_id = %sandbox_id,
                    ))
                    .await
                    .map_err(|err| {
                        if err.code() == Code::FailedPrecondition {
                            ControllerError::conflict(format!(
                                "pooled sandbox network policy update conflicted: {err}"
                            ))
                        } else if err.code() == Code::Unavailable {
                            ControllerError::service_unavailable(format!(
                                "pooled sandbox data-plane network policy update failed: {err}"
                            ))
                        } else if err.code() == Code::Aborted
                            && pplx_space_sbx_mgr_client::is_template_policy_dependency(&err)
                        {
                            tracing::warn!(
                                sandbox_id = %sandbox_id,
                                pod_name = %claim.pod_name,
                                %err,
                                "pool adoption: template network policy changed during update"
                            );
                            ControllerError::service_unavailable(
                                "pooled sandbox template network policy changed during adoption; \
                                 rolling back",
                            )
                        } else {
                            ControllerError::internal(format!(
                                "pooled sandbox network policy update failed: {err}"
                            ))
                        }
                    })?
                    .into_inner();

                // A successful sync response only proves *a* policy was confirmed on the
                // gateway — verify it's the one the API resolved for this request, not a
                // stale policy sbx-mgr resolved from its own (possibly lagging) template
                // cache or a skipped update. Compare the confirmed effective policy value
                // against the API-resolved effective policy; on mismatch, roll back the
                // claim rather than wake under the wrong policy.
                let confirmed_effective_policy = set_policy_response
                    .effective_policy
                    .as_ref()
                    .map(pplx_space_net_common::NetworkPolicyV1::try_from)
                    .transpose()
                    .map_err(|err| {
                        ControllerError::internal(format!(
                            "pooled sandbox returned an undecodable effective network policy: {err}"
                        ))
                    })?;
                // A skipped update leaves the row's policy in force. When that is a
                // cluster override at a higher generation than the one sent, it was
                // written after this request read the sandbox's policy; verify it
                // against Postgres before accepting it or resyncing to a newer one.
                let keeps_newer_override = set_policy_response.apply_decision
                    == pplx_space_net_common::proto::NetworkPolicyApplyDecision::Skip as i32
                    && !set_policy_response.inherited
                    && set_policy_response.authority
                        == pplx_space_policy_authority::PolicyAuthority::Cluster.as_proto_i32()
                    && set_policy_response.effective_generation > current_generation;
                // Either way the reply has to carry the policy in force.
                let Some(installed_policy) =
                    confirmed_effective_policy.as_ref().filter(|confirmed| {
                        keeps_newer_override || *confirmed == &current_effective_policy
                    })
                else {
                    return Err(ControllerError::service_unavailable(
                        "pooled sandbox gateway confirmed a network policy that differs from the \
                         request-resolved policy (sbx-mgr template cache may be stale); rolling back",
                    ));
                };
                // With a reference, the gateway must also have installed the policy it
                // names, or its owner's later generation with the same content. A
                // newer override that stands is checked against its own reference
                // instead of the request's.
                let installed_reference = if keeps_newer_override {
                    expected_cluster_policy_ref(
                        self.k8s.guarded_cluster_policy_writes,
                        EffectiveNetworkPolicyRefScope::Sandbox,
                        &claim.sandbox_id.to_string(),
                        set_policy_response.effective_generation,
                        installed_policy,
                    )
                } else {
                    current_expected_ref.clone()
                };
                if let Some(expected) = installed_reference.as_ref()
                    && !adopted_policy_ref_confirmed(
                        expected,
                        &set_policy_response.applied_policy_ref,
                        installed_policy,
                    )
                {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %claim.pod_name,
                        %expected,
                        installed = %set_policy_response.applied_policy_ref,
                        "pool adoption: the gateway installed another network policy reference"
                    );
                    // The references hold a template's name, and retries are decided
                    // by the error's text, so they are only logged.
                    return Err(ControllerError::service_unavailable(
                        "pooled sandbox gateway installed a network policy other than the one its \
                         reference names; rolling back",
                    ));
                }

                if !keeps_newer_override && resync_attempts == 0 {
                    break (
                        set_policy_response,
                        false,
                        inherit_template,
                        installed_policy.clone(),
                        installed_reference,
                    );
                }

                // Re-read the claim's active execution UID and the sandbox's
                // authoritative network policy from Postgres in one snapshot
                // before accepting a skipped newer override or a post-resync
                // Apply: Postgres may have moved to a still-newer generation
                // whose node delivery is delayed, or the claim may no longer
                // match the active execution.
                let authoritative = self
                    .load_authoritative_adoption_policy(
                        claim,
                        (&current_template_policy, current_template_generation),
                    )
                    .await?;
                if !keeps_newer_override {
                    let applied_still_current = authoritative.inherit_template == inherit_template
                        && authoritative.generation == current_generation
                        && authoritative.effective_policy == current_effective_policy
                        && (!inherit_template
                            || authoritative.template_generation == current_template_generation);
                    if applied_still_current {
                        break (
                            set_policy_response,
                            false,
                            inherit_template,
                            installed_policy.clone(),
                            installed_reference,
                        );
                    }
                } else {
                    if !authoritative.inherit_template
                        && authoritative.generation == set_policy_response.effective_generation
                        && authoritative.effective_policy == *installed_policy
                    {
                        break (
                            set_policy_response,
                            true,
                            inherit_template,
                            installed_policy.clone(),
                            installed_reference,
                        );
                    }
                    if authoritative.generation <= set_policy_response.effective_generation {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            pod_name = %claim.pod_name,
                            node_generation = set_policy_response.effective_generation,
                            store_generation = authoritative.generation,
                            store_inherits = authoritative.inherit_template,
                            "pool adoption: gateway skipped update with policy disagreeing with authoritative store"
                        );
                        return Err(ControllerError::service_unavailable(
                            "pooled sandbox gateway network policy disagrees with authoritative store; \
                             rolling back",
                        ));
                    }
                }
                if resync_attempts >= MAX_ADOPTION_POLICY_RESYNC_ATTEMPTS {
                    return Err(ControllerError::service_unavailable(
                        "pooled sandbox network policy changed repeatedly during adoption; \
                         rolling back",
                    ));
                }
                resync_attempts += 1;
                current_override_policy = authoritative.override_policy;
                current_effective_policy = authoritative.effective_policy;
                current_generation = authoritative.generation;
                current_expected_ref = authoritative.expected_ref;
                current_template_policy = authoritative.template_policy;
                current_template_generation = authoritative.template_generation;
            }
        };

        // Patch the pod's network-policy annotations so that if sbx-mgr ever
        // restarts and re-reads the pod spec, the shim passes the correct
        // policy to sbx-mgr's Create.
        //
        // A slot built with its template's policy already carries these
        // annotations; one built without carries none. An explicit override
        // (whether applied by this request or a newer cluster override kept by
        // sbx-mgr) is written in the sandbox-policy annotations and clears the
        // template-policy annotation. Template inheritance is written only when
        // the policy has a reference, in the template-policy annotation with
        // the template's reference ([`adopted_network_policy_annotations`]),
        // clearing the sandbox-policy annotations so a Create from them still
        // follows the template. When nothing is written, the annotations a slot
        // was built with are cleared, so a future shim Create sees nil
        // NetworkPolicy and sbx-mgr inherits the template default.
        //
        // For a Pod that carries (or, on a cache miss or UID mismatch, may
        // carry) policy annotations, or when keeping a newer cluster override,
        // await the UID-fenced patch (retrying only 429 throttling) and roll
        // back the adoption if it cannot be confirmed. For an exact-UID cached
        // Pod known to carry no policy annotations on a normal apply, await a
        // single best-effort patch inline before auto-lifecycle and wake (never
        // detached in the background) so no attempt-1 write can outlive this
        // attempt, logging a warning without rolling back on failure. The patch
        // names the claimed Pod's UID, so it changes no other Pod; a claim
        // without one sends none.
        let is_override = keeps_newer_override || current_override_policy.is_some();
        let written = adopted_network_policy_annotations(
            is_override,
            installed_reference.as_ref(),
            &set_policy_response,
        );
        let annotations = written
            .map(|reference| match serde_json::to_string(&installed_policy) {
                Err(err) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %claim.pod_name,
                        %err,
                        "pool adoption: failed to serialize network policy for pod annotation"
                    );
                    Err(ControllerError::service_unavailable(
                        "pooled sandbox network policy could not be encoded for pod annotation; rolling back",
                    ))
                }
                Ok(policy_json) if ensure_network_policy_annotation_size(&policy_json).is_err() => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %claim.pod_name,
                        bytes = policy_json.len(),
                        "pool adoption: network policy exceeds pod annotation size limit"
                    );
                    Err(ControllerError::service_unavailable(
                        "pooled sandbox network policy exceeds pod annotation size limit; rolling back",
                    ))
                }
                Ok(policy_json) => Ok(AdoptedPolicyAnnotations {
                    policy_json,
                    inherited: !is_override,
                    generation: if keeps_newer_override {
                        set_policy_response.effective_generation
                    } else if inherit_template {
                        0
                    } else {
                        current_generation
                    },
                    authority: if keeps_newer_override {
                        PolicyAuthority::Cluster
                    } else {
                        authority
                    },
                    reference,
                }),
            })
            .transpose()?;
        if let Some(pod_uid) = claim.pod_uid.as_ref() {
            // A pod the cache doesn't hold, or whose cached UID differs from
            // the claimed Pod's UID, may carry policy annotations.
            let may_be_annotated = self.lookup_sandbox_pod(&claim.pod_name).is_none_or(|pod| {
                pod.uid() != Some(pod_uid.as_str()) || pod.has_network_policy_annotations()
            });
            let must_await_patch = may_be_annotated || keeps_newer_override;
            if annotations.is_some() || must_await_patch {
                use kube::api::{Patch, PatchParams};
                let patch = adopted_network_policy_patch(pod_uid, annotations);
                let pods: Api<Pod> =
                    Api::namespaced(self.k8s.client.clone(), &self.k8s.sandbox_namespace);
                if must_await_patch {
                    self.patch_adopted_pod_network_policy_annotations(
                        &pods, claim, sandbox_id, &patch,
                    )
                    .await?;
                } else {
                    match tokio::time::timeout(
                        self.budgets.adoption_label,
                        pods.patch(
                            &claim.pod_name,
                            &PatchParams::default(),
                            &Patch::Merge(&patch),
                        ),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {}
                        Ok(Err(err)) => {
                            tracing::warn!(
                                sandbox_id = %sandbox_id,
                                pod_name = %claim.pod_name,
                                %err,
                                "pool adoption: failed to update pod network policy annotation"
                            );
                        }
                        Err(_elapsed) => {
                            tracing::warn!(
                                sandbox_id = %sandbox_id,
                                pod_name = %claim.pod_name,
                                budget = ?self.budgets.adoption_label,
                                "pool adoption: timed out updating pod network policy annotation"
                            );
                        }
                    }
                }
            }
        }

        // Step: auto-lifecycle. Set before any wake so the idle policy is live
        // the moment the VM resumes.
        Self::apply_pooled_execution_auto_lifecycle_with_client(
            &mut client,
            claim,
            &auto_lifecycle,
        )
        .instrument(tracing::info_span!(
            "substrate.k8s.pool.set_auto_lifecycle_policy.client",
            sandbox_id = %sandbox_id,
        ))
        .await?;

        Ok(())
    }

    async fn patch_adopted_pod_network_policy_annotations(
        &self,
        pods: &Api<Pod>,
        claim: &PooledExecutionClaim,
        sandbox_id: SandboxId,
        patch: &serde_json::Value,
    ) -> Result<(), ControllerError> {
        use kube::api::{Patch, PatchParams};
        const MAX_ATTEMPTS: usize = 3;

        let params = PatchParams::default();
        let merge_patch = Patch::Merge(patch);
        let write = async {
            let mut attempt = 0usize;
            loop {
                match pods.patch(&claim.pod_name, &params, &merge_patch).await {
                    Ok(_) => return Ok(()),
                    // Only retry 429 throttling: 408/5xx/transport errors are
                    // ambiguous as to whether the patch was applied, so
                    // retrying blindly could overwrite a subsequent policy
                    // update on the same Pod UID.
                    Err(err)
                        if super::super::pod_ops::is_kube_api_throttling_error(&err)
                            && attempt + 1 < MAX_ATTEMPTS =>
                    {
                        attempt += 1;
                        tokio::time::sleep(Duration::from_millis(50 << (attempt - 1))).await;
                    }
                    Err(err) => return Err(err),
                }
            }
        };
        match tokio::time::timeout(self.budgets.adoption_label, write).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %claim.pod_name,
                    %err,
                    "pool adoption: failed to confirm pod network policy annotation patch"
                );
                Err(ControllerError::service_unavailable(
                    "pooled sandbox pod network policy annotation update failed; rolling back",
                ))
            }
            Err(_elapsed) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %claim.pod_name,
                    budget = ?self.budgets.adoption_label,
                    "pool adoption: timed out confirming pod network policy annotation patch"
                );
                Err(ControllerError::service_unavailable(
                    "pooled sandbox pod network policy annotation update failed; rolling back",
                ))
            }
        }
    }

    async fn load_authoritative_adoption_policy(
        &self,
        claim: &PooledExecutionClaim,
        fallback_template: (&pplx_space_net_common::NetworkPolicyV1, u64),
    ) -> Result<AuthoritativeAdoptionPolicy, ControllerError> {
        let sandbox_id = claim.sandbox_id;
        let mut tx = self.store.pool().begin_snapshot().await.map_err(|err| {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                pod_name = %claim.pod_name,
                %err,
                "pool adoption: failed to open snapshot transaction to verify authoritative network policy"
            );
            ControllerError::service_unavailable(
                "pooled sandbox authoritative network policy could not be verified; rolling back",
            )
        })?;

        let active = pplx_space_sandbox_store::k8s_executions::active_execution(
            &mut tx,
            sandbox_id,
            crate::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        )
        .await
        .map_err(|err| {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                pod_name = %claim.pod_name,
                %err,
                "pool adoption: failed to verify active execution after skipped network policy update"
            );
            ControllerError::service_unavailable(
                "pooled sandbox active execution could not be verified after skipped network \
                 policy update; rolling back",
            )
        })?;
        let claim_matches = active.as_ref().is_some_and(|row| {
            u64::try_from(row.generation).ok() == Some(claim.execution_generation)
                && claim.pod_uid.is_some()
                && row.pod_uid.as_deref() == claim.pod_uid.as_ref().map(PodUid::as_str)
        });
        if !claim_matches {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                pod_name = %claim.pod_name,
                claim_generation = claim.execution_generation,
                claim_pod_uid = ?claim.pod_uid.as_ref().map(PodUid::as_str),
                active_generation = ?active.as_ref().map(|row| row.generation),
                active_pod_uid = ?active.as_ref().and_then(|row| row.pod_uid.as_deref()),
                "pool adoption: active execution changed before skipped network policy could be verified"
            );
            return Err(ControllerError::service_unavailable(
                "pooled sandbox claim changed before network policy could be verified; rolling back",
            ));
        }

        let inputs = pplx_space_sandbox_store::network_policy_inputs(&mut tx, sandbox_id)
            .await
            .map_err(|err| {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %claim.pod_name,
                    %err,
                    "pool adoption: failed to reload authoritative network policy from store"
                );
                ControllerError::service_unavailable(
                    "pooled sandbox network policy could not be reloaded from authoritative \
                     store; rolling back",
                )
            })?
            .ok_or_else(|| {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %claim.pod_name,
                    "pool adoption: sandbox not found while reloading authoritative network policy"
                );
                ControllerError::service_unavailable(
                    "pooled sandbox network policy could not be reloaded from authoritative \
                     store; rolling back",
                )
            })?;
        let decode = |json: Option<serde_json::Value>, what: &str| {
            json.map(serde_json::from_value::<pplx_space_net_common::NetworkPolicyV1>)
                .transpose()
                .map_err(|err| {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %claim.pod_name,
                        what,
                        %err,
                        "pool adoption: failed to decode authoritative network policy JSON"
                    );
                    ControllerError::service_unavailable(
                        "pooled sandbox authoritative network policy could not be decoded; \
                         rolling back",
                    )
                })
        };
        let override_policy = decode(inputs.network_policy_json, "network policy override")?;
        let template_policy = if override_policy.is_none() {
            decode(
                inputs.template_network_policy_json,
                "template network policy",
            )?
            .unwrap_or_else(|| fallback_template.0.clone())
        } else {
            fallback_template.0.clone()
        };
        let generation = u64::try_from(inputs.network_policy_generation).unwrap_or(0);
        let template_generation = inputs
            .template_network_policy_generation
            .map_or(fallback_template.1, |g| u64::try_from(g).unwrap_or(0));
        let resolved = crate::pod_policy_ref::PodNetworkPolicy::resolve(
            self.k8s.guarded_cluster_policy_writes,
            crate::pod_policy_ref::PodNetworkPolicyInputs {
                sandbox_id,
                override_policy: override_policy.as_ref().map(|policy| (policy, generation)),
                template: inputs.template_id.as_deref(),
                template_policy: Some((&template_policy, template_generation)),
            },
        );
        let expected_ref = resolved
            .adopted_ref(sandbox_id)
            .map_err(|err| {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %claim.pod_name,
                    %err,
                    "pool adoption: authoritative network policy has no reference to name"
                );
                ControllerError::service_unavailable(
                    "pooled sandbox authoritative network policy reference missing; rolling back",
                )
            })?
            .cloned();
        let inherit_template = override_policy.is_none();
        let effective_policy = override_policy
            .clone()
            .unwrap_or_else(|| template_policy.clone());
        Ok(AuthoritativeAdoptionPolicy {
            override_policy,
            effective_policy,
            inherit_template,
            generation,
            expected_ref,
            template_policy,
            template_generation,
        })
    }
}

struct AuthoritativeAdoptionPolicy {
    override_policy: Option<pplx_space_net_common::NetworkPolicyV1>,
    effective_policy: pplx_space_net_common::NetworkPolicyV1,
    inherit_template: bool,
    generation: u64,
    expected_ref: Option<EffectiveNetworkPolicyRef>,
    template_policy: pplx_space_net_common::NetworkPolicyV1,
    template_generation: u64,
}

/// What one warm-pool adoption label write did.
pub(super) enum AdoptionLabelWrite {
    Applied,
    /// Throttled (429) through every retry. The apiserver rejects a throttled
    /// request before it runs, so the write didn't land.
    Throttled(String),
    /// The write failed in a way that says nothing about the pod, and it may
    /// have landed, then or later: a 408 or 5xx (the apiserver may still
    /// commit a write it timed out), a dropped connection, or no answer within
    /// [`SubstrateBudgets::adoption_label`](super::super::budgets::SubstrateBudgets).
    /// Nothing fences a late write from a later one: the UID stays the same
    /// across pool claims.
    Transient(String),
    /// Any other error: a refusal the apiserver answered (the write didn't
    /// land), or a local one, such as a response that failed to decode, which
    /// may follow a write that did.
    Refused(kube::Error),
}

impl KubernetesSubstrate {
    /// Set a claimed pool pod's `space.pplx.net/client-id` label to `client_id`,
    /// or remove it for `None`. The claimed UID fences the patch: UID is
    /// immutable, so the apiserver rejects it (422) for a pod recreated under
    /// the same name. The write retries while the apiserver throttles, all
    /// within the adoption label budget.
    pub(super) async fn write_adoption_label(
        &self,
        claim: &PooledExecutionClaim,
        pod_uid: &str,
        client_id: Option<&pplx_space_accounts::ClientId>,
    ) -> AdoptionLabelWrite {
        use kube::api::{Patch, PatchParams};
        use pplx_space_sandbox_pod::SANDBOX_CLIENT_ID_LABEL;

        let pods: Api<Pod> = Api::namespaced(self.k8s.client.clone(), &self.k8s.sandbox_namespace);
        // A merge patch removes a label whose value is `null`.
        let patch = Patch::Merge(serde_json::json!({
            "metadata": {
                "uid": pod_uid,
                "labels": { SANDBOX_CLIENT_ID_LABEL: client_id.map(|id| id.as_str()) }
            }
        }));
        let params = PatchParams::default();
        let write = super::super::pod_ops::retry_kube_throttling("label_adopted_pod", || {
            pods.patch(&claim.pod_name, &params, &patch)
        });
        match tokio::time::timeout(self.budgets.adoption_label, write).await {
            Ok(Ok(_)) => AdoptionLabelWrite::Applied,
            Ok(Err(error)) if super::super::pod_ops::is_kube_api_throttling_error(&error) => {
                AdoptionLabelWrite::Throttled(error.to_string())
            }
            Ok(Err(error)) if super::super::pod_ops::is_transient_kube_read_error(&error) => {
                AdoptionLabelWrite::Transient(error.to_string())
            }
            Ok(Err(error)) => AdoptionLabelWrite::Refused(error),
            Err(_elapsed) => AdoptionLabelWrite::Transient(format!(
                "no answer within {:?}",
                self.budgets.adoption_label
            )),
        }
    }

    /// Best-effort removal of the adoption label from the pod of a slot that
    /// was just taken out of the inventory, so the label doesn't outlive the
    /// adoption it recorded. A label it can't remove stays on the pod until
    /// the stale-claim sweep deletes it.
    pub(super) async fn clear_adoption_label(&self, claim: &PooledExecutionClaim) {
        // Nothing was written with attribution off, and nothing can be
        // without the UID that fences the write.
        if !self.k8s.activation_client_attribution.is_enabled() {
            return;
        }
        let Some(pod_uid) = &claim.pod_uid else {
            return;
        };
        let error = match self
            .write_adoption_label(claim, pod_uid.as_str(), None)
            .await
        {
            AdoptionLabelWrite::Applied => return,
            AdoptionLabelWrite::Throttled(error) | AdoptionLabelWrite::Transient(error) => error,
            AdoptionLabelWrite::Refused(error) => error.to_string(),
        };
        tracing::warn!(
            sandbox_id = %claim.sandbox_id,
            pod_name = %claim.pod_name,
            %error,
            "failed to clear the adoption label from an abandoned pool pod"
        );
    }

    /// Take a claimed slot out of the inventory without touching its pod; the
    /// stale-claim sweep deletes the pod. Returns whether this call took it
    /// out, as [`pool::invalidate_claimed_pool_slot`] does.
    pub(super) async fn invalidate_pooled_execution_claim(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<bool, ControllerError> {
        pool::invalidate_claimed_pool_slot(self.store.pool(), claim)
            .await
            .map_err(|error| {
                ControllerError::internal(format!(
                    "pool claim leaked for pod {}: failed to invalidate claimed pool slot: {error}",
                    claim.pod_name
                ))
            })
    }
}

/// Whether an adoption writes its pod's network-policy annotations, and the
/// reference written with them: `None` writes nothing. An override is always
/// written, with its reference when it has one. An inheriting adoption is
/// written only with a reference, and only when `confirmed`, the answer that
/// confirmed the adoption's policy, is the template default that reference
/// names: inherited, at the reference's generation, and with that reference
/// installed when the gateway reports one, or else the cluster's policy from
/// the reference's template. When the template has moved since the request
/// read it, nothing is written.
pub(crate) fn adopted_network_policy_annotations<'r>(
    overriding: bool,
    reference: Option<&'r EffectiveNetworkPolicyRef>,
    confirmed: &pplx_space_sbx_mgr_client::proto::SetNetworkPolicyResponse,
) -> Option<Option<&'r EffectiveNetworkPolicyRef>> {
    if overriding {
        return Some(reference);
    }
    let reference = reference?;
    let names_reference = confirmed.inherited
        && reference.generation() == Some(confirmed.effective_generation)
        && if confirmed.applied_policy_ref.is_empty() {
            confirmed.authority == PolicyAuthority::Cluster.as_proto_i32()
                && names_template(reference, &confirmed.source_template)
        } else {
            confirmed.applied_policy_ref == reference.to_string()
        };
    names_reference.then_some(Some(reference))
}

/// The SetNetworkPolicy an adoption sends: `request`, and with a reference,
/// the reference and, for an inheriting adoption, the template default it
/// names. Without a reference, `request` is sent as it is.
pub(crate) fn adopted_set_network_policy_request(
    mut request: pplx_space_sbx_mgr_client::proto::SetNetworkPolicyRequest,
    reference: Option<&EffectiveNetworkPolicyRef>,
    (template_policy, template_generation): (&pplx_space_net_common::NetworkPolicyV1, u64),
) -> pplx_space_sbx_mgr_client::proto::SetNetworkPolicyRequest {
    let Some(reference) = reference else {
        return request;
    };
    request.expected_policy_ref = reference.to_string();
    if request.inherit_template {
        request.template_network_policy = Some(template_policy.into());
        request.template_network_policy_generation = template_generation;
        request.template_network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
    }
    request
}

/// Whether the reference a confirmed adoption reports installed, `applied`,
/// confirms `expected`: it is `expected`, or names the same owner's policy at
/// a later generation with the same content. A gateway that doesn't check a
/// pulled policy against its reference's digest reports none; that confirms a
/// policy without forward rules, whose value the caller has already compared,
/// and not one with forward rules.
pub(crate) fn adopted_policy_ref_confirmed(
    expected: &EffectiveNetworkPolicyRef,
    applied: &str,
    policy: &pplx_space_net_common::NetworkPolicyV1,
) -> bool {
    if applied.is_empty() {
        return !policy.has_egress_forward_rules();
    }
    applied
        .parse::<EffectiveNetworkPolicyRef>()
        .is_ok_and(|applied| applied.meets(expected) && applied.sha256() == expected.sha256())
}

/// Whether `reference` names a policy of `template`.
fn names_template(reference: &EffectiveNetworkPolicyRef, template: &str) -> bool {
    let (Some(generation), Some(sha256)) = (reference.generation(), reference.sha256()) else {
        return false;
    };
    EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        template,
        generation,
        sha256,
    )
    .is_ok_and(|named| named == *reference)
}

/// The network-policy annotations an adoption writes.
pub(crate) struct AdoptedPolicyAnnotations<'r> {
    pub(crate) policy_json: String,
    pub(crate) inherited: bool,
    pub(crate) generation: u64,
    pub(crate) authority: PolicyAuthority,
    pub(crate) reference: Option<&'r EffectiveNetworkPolicyRef>,
}

/// The merge patch the adopted pod `pod_uid` gets. It always names all five
/// network-policy annotations, with null for each one the adoption doesn't
/// write, so none the pod was built with stays beside another policy's. An
/// inherited policy writes the dedicated template-policy annotation and clears
/// the sandbox-policy ones; an override writes the sandbox-policy annotations
/// and clears the template-policy one. The apiserver refuses it (422) for a
/// pod with another UID.
pub(crate) fn adopted_network_policy_patch(
    pod_uid: &pplx_space_k8s_ids::PodUid,
    written: Option<AdoptedPolicyAnnotations<'_>>,
) -> serde_json::Value {
    let (policy, generation, authority, template_policy, reference) = match written {
        Some(written) if written.inherited => (
            None,
            None,
            None,
            Some(written.policy_json),
            written.reference.map(ToString::to_string),
        ),
        Some(written) => (
            Some(written.policy_json),
            Some(written.generation.to_string()),
            Some(written.authority.to_string()),
            None,
            written.reference.map(ToString::to_string),
        ),
        None => (None, None, None, None, None),
    };
    serde_json::json!({ "metadata": { "uid": pod_uid.as_str(), "annotations": {
        (SANDBOX_NETWORK_POLICY_ANNOTATION): policy,
        (SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION): generation,
        (SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION): authority,
        (pplx_space_sandbox_pod::SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION): template_policy,
        (pplx_space_sandbox_pod::SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION): reference,
    } } })
}
