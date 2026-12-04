//! The sandbox desired-state facet and the local desired-state apply it drives.

use super::*;

pub(super) fn sandbox_desired_reconcile_action(
    has_local_state: bool,
    has_port_exposures: bool,
    has_local_allocation: bool,
) -> SandboxDesiredReconcileAction {
    if has_port_exposures && !has_local_allocation {
        SandboxDesiredReconcileAction::SkipNonLocal
    } else if has_local_state {
        SandboxDesiredReconcileAction::ApplyAll
    } else if has_port_exposures {
        SandboxDesiredReconcileAction::ApplyPortExposuresAndRetry
    } else {
        SandboxDesiredReconcileAction::SkipNonLocal
    }
}

pub(super) async fn refresh_sandbox_desired_state(
    node_id: &str,
    node_role: Option<NodeRole>,
    scope: FacetScope,
    sync_interval: std::time::Duration,
    sandbox_listing: &InboundSandboxListing,
) -> Result<InboundFacetResult, String> {
    let is_full_scope = matches!(scope, FacetScope::Full);
    let sandbox_ids = resolve_sandbox_scope(scope, sandbox_listing).await?;
    let mut stats = ReconcileStats {
        sandboxes_seen: sandbox_ids.len() as u64,
        ..ReconcileStats::default()
    };
    if sandbox_ids.is_empty() {
        return Ok(InboundFacetResult::from_stats(stats));
    }

    let irrelevant_local_sandbox_eviction_enabled =
        pplx_space_env_vars::env_flag_var("SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED", false);
    let mut sbx = pplx_space_sbx_mgr_client::connect()
        .await
        .map_err(|error| format!("connect sbx-manager: {error}"))?;
    let (preloaded_local_states, local_sandbox_facts) = if irrelevant_local_sandbox_eviction_enabled
    {
        let local_states = fetch_local_sandbox_states(&mut sbx, sandbox_ids.clone())
            .await
            .map_err(|error| format!("sandbox desired-state local state lookup failed: {error}"))?;
        let facts = build_local_sandbox_facts(&local_states);
        (Some(local_states), facts)
    } else {
        (None, Vec::new())
    };

    let mut cluster = connect_cluster_api()
        .await
        .map_err(|error| error.to_string())?;
    let response = cluster
        .get_node_sandbox_desired_state(GetNodeSandboxDesiredStateRequest {
            node_id: node_id.to_string(),
            sandbox_ids,
            role: proto_node_role(node_role),
            local_sandbox_facts,
        })
        .await
        .map_err(|error| format!("cluster sandbox desired-state refresh failed: {error}"))?
        .into_inner();

    let has_port_exposures = response
        .sandboxes
        .iter()
        .any(|sandbox| !sandbox.port_exposures.is_empty());
    // Reuse the preloaded local state map when irrelevant-sandbox eviction is
    // enabled so we do not issue a second State round-trip; otherwise fetch
    // only the returned desired-state and deleted ids.
    let local_sandbox_state_by_id = if let Some(local_states) = preloaded_local_states {
        local_states
    } else {
        let local_state_lookup_ids = response
            .sandboxes
            .iter()
            .map(|sandbox| sandbox.sandbox_id.clone())
            .chain(response.deleted_sandbox_ids.iter().cloned())
            .collect::<Vec<_>>();
        fetch_local_sandbox_states(&mut sbx, local_state_lookup_ids)
            .await
            .map_err(|error| format!("sandbox desired-state shared state lookup failed: {error}"))?
    };
    let mut node = has_port_exposures.then(pplx_space_node_mgr_client::lazy);
    let local_sandbox_allocations = if let Some(node) = node.as_mut() {
        local_sandbox_allocation_ids(node).await.map_err(|error| {
            format!("sandbox desired-state shared allocation lookup failed: {error}")
        })?
    } else {
        BTreeSet::new()
    };
    let mut element_errors = BTreeMap::new();
    let mut exposure_apply_states = Vec::new();
    for sandbox in response.sandboxes {
        let sandbox_id = sandbox
            .sandbox_id
            .parse::<SandboxId>()
            .map_err(|error| format!("invalid sandbox desired-state id: {error}"))?;
        let has_sandbox_port_exposures = !sandbox.port_exposures.is_empty();
        let local_sandbox_state = local_sandbox_state_by_id.get(&sandbox.sandbox_id);
        let action = sandbox_desired_reconcile_action(
            local_sandbox_state.is_some(),
            has_sandbox_port_exposures,
            local_sandbox_allocations.contains(&sandbox_id),
        );
        if action == SandboxDesiredReconcileAction::SkipNonLocal {
            tracing::debug!(
                sandbox_id = %sandbox.sandbox_id,
                exposures = sandbox.port_exposures.len(),
                "skipping desired state for sandbox that is no longer local"
            );
            continue;
        }
        if let Some(local_sandbox_state) = local_sandbox_state {
            handle_local_desired_state_apply(
                apply_sandbox_snapshot_desired(
                    &mut sbx,
                    &sandbox.sandbox_id,
                    local_sandbox_state,
                    sandbox.snapshots_enabled_desired,
                )
                .await,
                &sandbox.sandbox_id,
                &mut stats,
                &mut element_errors,
            );
            if let Some(policy) = sandbox.auto_lifecycle {
                handle_local_desired_state_apply(
                    apply_sandbox_auto_lifecycle_desired(
                        &mut sbx,
                        &sandbox.sandbox_id,
                        local_sandbox_state,
                        policy,
                    )
                    .await,
                    &sandbox.sandbox_id,
                    &mut stats,
                    &mut element_errors,
                );
            }
        } else {
            tracing::warn!(
                sandbox_id = %sandbox.sandbox_id,
                exposures = sandbox.port_exposures.len(),
                "local sandbox state is unavailable; applying port exposures and retrying the ref"
            );
        }
        if let Some(node) = node.as_mut() {
            reconcile_sandbox_port_exposures(
                PortExposureReconcileMode { action },
                node,
                &sandbox.sandbox_id,
                sandbox.port_exposures,
                &mut stats,
                &mut element_errors,
                &mut exposure_apply_states,
            )
            .await;
        }
    }
    if !exposure_apply_states.is_empty() {
        match cluster
            .publish_sandbox_port_exposure_states(PublishSandboxPortExposureStatesRequest {
                node_id: node_id.to_string(),
                states: exposure_apply_states,
                role: proto_node_role(node_role),
            })
            .await
        {
            Ok(response) => {
                let response = response.into_inner();
                crate::metrics::reconcile::port_exposure_apply_state_publish(
                    response.accepted,
                    response.errors.len() as u64,
                );
                for error in response.errors {
                    tracing::warn!(
                        sandbox_id = %error.sandbox_id,
                        protocol = port_protocol_label(error.protocol),
                        guest_port = error.guest_port,
                        error = %error.error,
                        "failed to publish sandbox port exposure apply state"
                    );
                    record_element_error(
                        &mut element_errors,
                        &error.sandbox_id,
                        &format!("publish port exposure apply state: {}", error.error),
                    );
                }
            }
            Err(error) => {
                return Err(format!(
                    "publish sandbox port exposure apply states: {error}"
                ));
            }
        }
    }
    let combined_resident_suppression = resident_eviction_suppression(
        &response.deleted_sandbox_ids,
        &response.irrelevant_sandboxes,
        &local_sandbox_state_by_id,
        irrelevant_local_sandbox_eviction_enabled,
    );
    // Defer resident eviction during scoped refreshes: a targeted scope only
    // inspects its own sandbox ids, so it cannot evaluate the node-wide
    // resident plausibility ceiling.
    let suppress_residents = !is_full_scope || combined_resident_suppression.is_some();
    if let Some(suppressed) = combined_resident_suppression {
        crate::metrics::reconcile::cluster_deleted_residents_suppressed();
        tracing::error!(
            resident_candidates = suppressed.resident_candidates,
            resident_total = suppressed.resident_total,
            threshold = suppressed.threshold,
            "implausibly many resident sandboxes are marked for eviction; suppressing resident \
             eviction across absent and irrelevant lists",
        );
    }
    let eviction_started = std::time::Instant::now();
    let mut budget = ClusterDeletedEvictBudget::default();

    if !response.deleted_sandbox_ids.is_empty() {
        let now = std::time::Instant::now();
        CLUSTER_DELETED_EVICT_BACKOFF_UNTIL.retain(|_, until| *until > now);
        let (candidates, _deleted_only_suppressed) = select_cluster_deleted_evict_candidates(
            &response.deleted_sandbox_ids,
            &local_sandbox_state_by_id,
            CLUSTER_DELETED_CANDIDATE_WINDOW,
            irrelevant_local_sandbox_eviction_enabled,
            |sandbox_id| CLUSTER_DELETED_EVICT_BACKOFF_UNTIL.contains_key(sandbox_id),
        );
        let mut deferred = 0_u64;
        let mut budget_exhausted = false;
        for sandbox_id in candidates {
            let Some(local) = local_sandbox_state_by_id.get(sandbox_id) else {
                continue;
            };
            let widened_shape = !local_row_is_cluster_deleted_reclaimable(local, false);
            if suppress_residents && is_resident(local) {
                continue;
            }
            if budget.success_cap_reached() {
                break;
            }
            if eviction_started.elapsed() > CLUSTER_DELETED_EVICT_SYNC_BUDGET {
                budget_exhausted = true;
                break;
            }
            if !budget.admit_request(widened_shape, is_resident(local)) {
                continue;
            }
            let call = sbx.evict_cluster_deleted_sandbox(local_manager_request(
                EvictClusterDeletedSandboxRequest {
                    sandbox_id: sandbox_id.to_string(),
                    observed_lifecycle: local.lifecycle,
                },
                true,
            ));
            let result = match tokio::time::timeout(CLUSTER_DELETED_EVICT_RPC_TIMEOUT, call).await {
                Ok(result) => result,
                // The teardown runs detached in sbx-manager, so an
                // elapsed deadline means "still in progress", not
                // failure; the next sync observes the outcome.
                Err(_elapsed) => Err(tonic::Status::deadline_exceeded(
                    "eviction still in progress at the per-RPC deadline",
                )),
            };
            let status = match &result {
                Ok(_) => {
                    budget.record_success();
                    stats.sandboxes_applied = stats.sandboxes_applied.saturating_add(1);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Evicted,
                    );
                    continue;
                }
                Err(status) => status,
            };
            let widening_unavailable = budget.record_refusal(status);
            let disposition = if widened_shape && widening_unavailable {
                // Feature availability is a node-level refusal, not per-id
                // backoff. A new manager can accept this id on the next sync.
                ClusterDeletedEvictDisposition::RetryNextSync
            } else {
                cluster_deleted_evict_refusal_disposition(status, sync_interval)
            };
            match disposition {
                ClusterDeletedEvictDisposition::RetryNextSync => {
                    deferred = deferred.saturating_add(1);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Deferred,
                    );
                    tracing::debug!(
                        sandbox_id,
                        status = %status,
                        "cluster-deleted eviction deferred to the next sync"
                    );
                }
                ClusterDeletedEvictDisposition::Deferred(backoff) => {
                    deferred = deferred.saturating_add(1);
                    CLUSTER_DELETED_EVICT_BACKOFF_UNTIL
                        .insert(sandbox_id.to_string(), std::time::Instant::now() + backoff);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Deferred,
                    );
                    tracing::debug!(
                        sandbox_id,
                        status = %status,
                        backoff_secs = backoff.as_secs(),
                        "cluster-deleted eviction deferred"
                    );
                }
                ClusterDeletedEvictDisposition::Failed(backoff) => {
                    CLUSTER_DELETED_EVICT_BACKOFF_UNTIL
                        .insert(sandbox_id.to_string(), std::time::Instant::now() + backoff);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Failed,
                    );
                    tracing::warn!(
                        sandbox_id,
                        status = %status,
                        "cluster-deleted eviction failed"
                    );
                    record_element_error(
                        &mut element_errors,
                        sandbox_id,
                        &format!("cluster-deleted eviction failed: {status}"),
                    );
                }
            }
        }
        let evicted = budget.evicted();
        if evicted > 0 || deferred > 0 || budget_exhausted {
            tracing::info!(
                deleted_reported = response.deleted_sandbox_ids.len(),
                evicted,
                deferred,
                budget_exhausted,
                per_sync_cap = CLUSTER_DELETED_EVICTS_PER_SYNC,
                "evicted local presence of cluster-deleted sandboxes"
            );
        }
    }

    if irrelevant_local_sandbox_eviction_enabled && !response.irrelevant_sandboxes.is_empty() {
        let now = std::time::Instant::now();
        IRRELEVANT_SANDBOX_EVICT_BACKOFF_UNTIL.retain(|_, until| *until > now);
        let candidates = select_irrelevant_sandbox_evict_candidates(
            &response.irrelevant_sandboxes,
            &local_sandbox_state_by_id,
            IRRELEVANT_SANDBOX_CANDIDATE_WINDOW,
            suppress_residents,
            |sandbox_id| IRRELEVANT_SANDBOX_EVICT_BACKOFF_UNTIL.contains_key(sandbox_id),
        );
        let mut evicted = 0_u64;
        let mut deferred = 0_u64;
        let mut budget_exhausted = false;
        for entry in candidates {
            let sandbox_id = entry.sandbox_id.as_str();
            let Some(local) = local_sandbox_state_by_id.get(sandbox_id) else {
                continue;
            };
            if budget.success_cap_reached() {
                break;
            }
            if eviction_started.elapsed() > CLUSTER_DELETED_EVICT_SYNC_BUDGET {
                budget_exhausted = true;
                break;
            }
            if !budget.admit_request(true, is_resident(local)) {
                continue;
            }
            let rpc_reason = match IrrelevantSandboxReason::try_from(entry.reason).ok() {
                Some(IrrelevantSandboxReason::NotPlacedHereNeverRan) => {
                    IrrelevantSandboxEvictionReason::NotPlacedHereNeverRan
                }
                Some(IrrelevantSandboxReason::ExecutionSuperseded) => {
                    IrrelevantSandboxEvictionReason::ExecutionSuperseded
                }
                _ => continue,
            };
            let call = sbx.evict_irrelevant_sandbox(local_manager_request(
                EvictIrrelevantSandboxRequest {
                    sandbox_id: sandbox_id.to_string(),
                    reason: rpc_reason as i32,
                    execution_generation: entry.execution_generation,
                    observed_lifecycle: local.lifecycle,
                },
                true,
            ));
            let result = match tokio::time::timeout(CLUSTER_DELETED_EVICT_RPC_TIMEOUT, call).await {
                Ok(result) => result,
                Err(_elapsed) => Err(tonic::Status::deadline_exceeded(
                    "eviction still in progress at the per-RPC deadline",
                )),
            };
            let status = match &result {
                Ok(_) => {
                    budget.record_success();
                    evicted = evicted.saturating_add(1);
                    stats.sandboxes_applied = stats.sandboxes_applied.saturating_add(1);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Evicted,
                    );
                    continue;
                }
                Err(status) => status,
            };
            if status.code() == Code::Unimplemented
                || status.metadata().contains_key(
                    pplx_space_sbx_mgr_client::IRRELEVANT_LOCAL_EVICTION_DISABLED_METADATA,
                )
            {
                tracing::debug!(
                    sandbox_id,
                    status = %status,
                    "sbx-manager does not support or has disabled irrelevant-sandbox eviction; \
                     stopping irrelevant-sandbox eviction for this sync"
                );
                break;
            }
            match cluster_deleted_evict_refusal_disposition(status, sync_interval) {
                ClusterDeletedEvictDisposition::RetryNextSync => {
                    deferred = deferred.saturating_add(1);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Deferred,
                    );
                    tracing::debug!(
                        sandbox_id,
                        status = %status,
                        "irrelevant-sandbox eviction deferred to the next sync"
                    );
                }
                ClusterDeletedEvictDisposition::Deferred(backoff) => {
                    deferred = deferred.saturating_add(1);
                    IRRELEVANT_SANDBOX_EVICT_BACKOFF_UNTIL
                        .insert(sandbox_id.to_string(), std::time::Instant::now() + backoff);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Deferred,
                    );
                    tracing::debug!(
                        sandbox_id,
                        status = %status,
                        backoff_secs = backoff.as_secs(),
                        "irrelevant-sandbox eviction deferred"
                    );
                }
                ClusterDeletedEvictDisposition::Failed(backoff) => {
                    IRRELEVANT_SANDBOX_EVICT_BACKOFF_UNTIL
                        .insert(sandbox_id.to_string(), std::time::Instant::now() + backoff);
                    crate::metrics::reconcile::cluster_deleted_evict(
                        crate::metrics::reconcile::ClusterDeletedEvictResult::Failed,
                    );
                    tracing::warn!(
                        sandbox_id,
                        status = %status,
                        "irrelevant-sandbox eviction failed"
                    );
                    record_element_error(
                        &mut element_errors,
                        sandbox_id,
                        &format!("irrelevant-sandbox eviction failed: {status}"),
                    );
                }
            }
        }
        if evicted > 0 || deferred > 0 || budget_exhausted {
            tracing::info!(
                irrelevant_reported = response.irrelevant_sandboxes.len(),
                evicted,
                deferred,
                budget_exhausted,
                per_sync_cap = CLUSTER_DELETED_EVICTS_PER_SYNC,
                "evicted local presence of control-plane-proven irrelevant sandboxes"
            );
        }
    }

    Ok(InboundFacetResult {
        stats,
        element_errors,
    })
}

/// sbx-manager RPCs the snapshot / auto-lifecycle desired-state apply sub-ops
/// issue. Kept as an enum so terminal-code classification keys off the exact
/// operation instead of substring-matching a formatted message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LocalDesiredStateRpc {
    EnableSnapshots,
    DisableSnapshots,
    SetAutoLifecyclePolicy,
}

impl LocalDesiredStateRpc {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::EnableSnapshots => "enable snapshots",
            Self::DisableSnapshots => "disable snapshots",
            Self::SetAutoLifecyclePolicy => "set auto-lifecycle policy",
        }
    }
}

impl std::fmt::Display for LocalDesiredStateRpc {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Failure applying a snapshot / auto-lifecycle desired-state sub-op against
/// the local sbx-manager. RPC failures preserve the tonic `Status` so a
/// guest-unreachable `FailedPrecondition` (sandbox failed/suspending/
/// suspended/stopped) is distinguishable from transient failures.
#[derive(Debug, thiserror::Error)]
pub(super) enum LocalDesiredStateApplyError {
    /// A sbx-manager RPC failed.
    #[error("{operation}: {status}")]
    Rpc {
        operation: LocalDesiredStateRpc,
        #[source]
        status: tonic::Status,
    },
}

impl LocalDesiredStateApplyError {
    /// See [`sbx_mgr_desired_state_apply_is_terminal`].
    pub(super) fn is_terminal(&self) -> bool {
        match self {
            Self::Rpc { status, .. } => sbx_mgr_desired_state_apply_is_terminal(status),
        }
    }
}

pub(super) async fn apply_sandbox_snapshot_desired(
    client: &mut pplx_space_sbx_mgr_client::SandboxManagerGrpcClient,
    sandbox_id: &str,
    state: &SandboxInfo,
    snapshots_enabled_desired: bool,
) -> Result<(), LocalDesiredStateApplyError> {
    if state.snapshots_enabled == snapshots_enabled_desired {
        return Ok(());
    }

    let (operation, result) = if snapshots_enabled_desired {
        (
            LocalDesiredStateRpc::EnableSnapshots,
            client
                .enable_snapshots(local_manager_request(
                    EnableSnapshotsRequest {
                        sandbox_id: sandbox_id.to_string(),
                    },
                    true,
                ))
                .await
                .map(|_| ()),
        )
    } else {
        (
            LocalDesiredStateRpc::DisableSnapshots,
            client
                .disable_snapshots(local_manager_request(
                    DisableSnapshotsRequest {
                        sandbox_id: sandbox_id.to_string(),
                    },
                    true,
                ))
                .await
                .map(|_| ()),
        )
    };

    result.map_err(|status| LocalDesiredStateApplyError::Rpc { operation, status })
}

pub(super) async fn apply_sandbox_auto_lifecycle_desired(
    client: &mut pplx_space_sbx_mgr_client::SandboxManagerGrpcClient,
    sandbox_id: &str,
    state: &SandboxInfo,
    policy: pplx_space_sbx_mgr_client::proto::AutoLifecyclePolicy,
) -> Result<(), LocalDesiredStateApplyError> {
    if state.auto_lifecycle.as_ref() == Some(&policy) {
        return Ok(());
    }

    client
        .set_auto_lifecycle_policy(local_manager_request(
            SetAutoLifecyclePolicyRequest {
                sandbox_id: sandbox_id.to_string(),
                policy: Some(policy),
                authority: PolicyAuthority::Cluster.as_proto_i32(),
            },
            true,
        ))
        .await
        .map(|_| ())
        .map_err(|status| LocalDesiredStateApplyError::Rpc {
            operation: LocalDesiredStateRpc::SetAutoLifecyclePolicy,
            status,
        })
}

/// Fold a snapshot / auto-lifecycle apply outcome into the reconcile stats and
/// element errors. `Ok` (applied or already in desired state) counts as
/// applied. A server-marked terminal state-gate failure publishes
/// the diagnostic and metric but records **no** element error, so the sandbox
/// desired-state ref completes. A separate lifecycle/cluster repair changes
/// the state, and periodic desired-state sync re-applies afterward; retrying
/// this unchanged ref could never converge and would pin the queue-lag gauge.
/// A transient failure records an element error so the queue re-drives it.
pub(super) fn handle_local_desired_state_apply(
    result: Result<(), LocalDesiredStateApplyError>,
    sandbox_id: &str,
    stats: &mut ReconcileStats,
    element_errors: &mut BTreeMap<String, String>,
) {
    let Err(error) = result else {
        stats.sandboxes_applied = stats.sandboxes_applied.saturating_add(1);
        return;
    };
    let result_kind = if error.is_terminal() {
        tracing::info!(
            sandbox_id,
            %error,
            "terminal sandbox desired-state apply; completing ref until state changes"
        );
        crate::metrics::reconcile::DesiredStateApplyResult::Terminal
    } else {
        tracing::warn!(
            sandbox_id,
            %error,
            "retryable sandbox desired-state apply failure"
        );
        record_element_error(element_errors, sandbox_id, &error.to_string());
        crate::metrics::reconcile::DesiredStateApplyResult::Retryable
    };
    crate::metrics::reconcile::desired_state_apply(result_kind);
}
