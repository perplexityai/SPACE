use super::*;

use pplx_space_net_common::proto::EgressDefaultAction;

const TEST_SANDBOX_ID: &str = "019e6370-cfc9-7a43-9337-399c7b51a1d9";
const TEST_ACTIVATION_ATTEMPT_ID: &str = "019e6370-cfc9-7a43-9337-399c7b51a1da";

fn sandbox_ids(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("sandbox-{index}")).collect()
}

#[tokio::test]
async fn sandbox_state_batches_preserve_the_census_or_fail_without_partial_output() {
    let ids = sandbox_ids(4097);
    for fail_second in [false, true] {
        let mut calls = 0;
        let response = fetch_sandbox_state_batches(&ids, |batch| {
            calls += 1;
            assert!(batch.len() <= pplx_space_rpc_contracts::inventory::READ_BATCH_ITEMS);
            std::future::ready(if fail_second && calls == 2 {
                Err(tonic::Status::unavailable("injected middle-batch failure"))
            } else {
                Ok(SbxStateResponse {
                    sandboxes: Vec::new(),
                    missing_ids: batch,
                })
            })
        })
        .await;
        if fail_second {
            assert!(response.is_err());
            assert_eq!(calls, 2);
        } else {
            assert_eq!(response.unwrap().missing_ids, ids);
            assert!(calls > 1);
        }
    }
}

#[test]
fn network_policy_state_requests_batches_sandbox_ids() {
    let requests = network_policy_state_requests(
        "node-1",
        Some(NodeRole::Worker),
        vec!["seed".to_string()],
        sandbox_ids(5),
        2,
    );
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests
            .iter()
            .map(|request| request.sandbox_ids.len())
            .collect::<Vec<_>>(),
        vec![2, 2, 1]
    );
    // Templates ride the first batch only; identity fields ride every batch.
    assert_eq!(requests[0].templates, vec!["seed".to_string()]);
    for request in &requests {
        assert_eq!(request.node_id, "node-1");
        assert_eq!(request.role, Some(NodeRole::Worker as i32));
        assert!(request.guarded_read, "node-ctl carries policy references");
    }
    for request in &requests[1..] {
        assert!(request.templates.is_empty());
    }
}

#[test]
fn network_policy_state_requests_templates_only_is_one_request() {
    let requests = network_policy_state_requests(
        "node-1",
        None,
        vec!["seed".to_string(), "base".to_string()],
        Vec::new(),
        100,
    );
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].templates.len(), 2);
    assert!(requests[0].sandbox_ids.is_empty());
}

#[test]
fn network_policy_state_requests_clamps_zero_batch_size() {
    let requests = network_policy_state_requests("node-1", None, Vec::new(), sandbox_ids(3), 0);
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|request| request.sandbox_ids.len() == 1)
    );
}

const PLATFORM_OWNER: &str = "user:b570a349-78c7-4714-8049-f986cc81140f";

fn local_state(sandbox_id: &str, status: &str) -> (String, SandboxInfo) {
    local_state_with_owner(sandbox_id, status, PLATFORM_OWNER)
}

fn local_state_with_owner(sandbox_id: &str, status: &str, owner: &str) -> (String, SandboxInfo) {
    (
        sandbox_id.to_string(),
        SandboxInfo {
            sandbox_id: sandbox_id.to_string(),
            lifecycle: Some(
                pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::from_label(status).unwrap()
                    as i32,
            ),
            owner: Some(owner.to_string()),
            ..SandboxInfo::default()
        },
    )
}

#[test]
fn cluster_deleted_evict_selects_suspended_and_quarantined_but_not_started_or_absent() {
    // The first leak shape: cluster row hard-deleted while the node still
    // holds a suspended wake-cache copy — must be selected. A deleted id
    // whose local row is started (restore raced the report) or already
    // absent locally must be left alone. The second selectable shape, a
    // failed cross-node restore's retained `restoring` row, is covered by
    // `cluster_deleted_evict_selects_failed_restoring_but_not_live_restoring`.
    let suspended_id = "019e6370-cfc9-7a43-9337-399c7b51a1d1";
    let started_id = "019e6370-cfc9-7a43-9337-399c7b51a1d2";
    let absent_id = "019e6370-cfc9-7a43-9337-399c7b51a1d3";
    let quarantined_id = "019e6370-cfc9-7a43-9337-399c7b51a1d4";
    let present_quarantined_id = "019e6370-cfc9-7a43-9337-399c7b51a1d5";
    let stopped_id = "019e6370-cfc9-7a43-9337-399c7b51a1d6";
    let deleted = vec![
        stopped_id.to_string(),
        suspended_id.to_string(),
        started_id.to_string(),
        absent_id.to_string(),
        quarantined_id.to_string(),
    ];
    let local_states = BTreeMap::from([
        local_state(stopped_id, "stopped"),
        local_state(suspended_id, "suspended"),
        local_state(started_id, "started"),
        local_state(quarantined_id, "quarantined"),
        local_state(present_quarantined_id, "quarantined"),
    ]);

    let candidates =
        select_cluster_deleted_evict_candidates(&deleted, &local_states, 25, |_| false);

    assert_eq!(candidates, vec![suspended_id, quarantined_id, stopped_id]);
}

#[test]
fn cluster_deleted_evict_selects_failed_restoring_but_not_live_restoring() {
    // The second leak shape: a cross-node restore failed during staging
    // on this node and sbx-manager retained the `restoring` row with its
    // failure persisted; once the cluster deletes the sandbox that row
    // must be selected. A `restoring` row without the marker is a
    // first-attempt restore and must not be — even though the cluster
    // reports the id deleted (the report and the restore can race). A
    // `failed` row carrying a failure reason is a different shape with its
    // own recovery and must not be selected either.
    let failed_restoring_id = "019e6370-cfc9-7a43-9337-399c7b51a1d1";
    let live_restoring_id = "019e6370-cfc9-7a43-9337-399c7b51a1d2";
    let blank_failure_id = "019e6370-cfc9-7a43-9337-399c7b51a1d3";
    let pool_failed_id = "019e6370-cfc9-7a43-9337-399c7b51a1d4";
    let failed_state_id = "019e6370-cfc9-7a43-9337-399c7b51a1d5";
    let deleted = [
        failed_restoring_id,
        live_restoring_id,
        blank_failure_id,
        pool_failed_id,
        failed_state_id,
    ]
    .iter()
    .map(ToString::to_string)
    .collect::<Vec<_>>();
    let mut failed = local_state(failed_restoring_id, "restoring").1;
    failed.failure_reason = Some("cross-node restore artifact staging failed: ...".to_string());
    let mut blank = local_state(blank_failure_id, "restoring").1;
    blank.failure_reason = Some("   ".to_string());
    let mut pool_failed = local_state(pool_failed_id, "restoring").1;
    pool_failed.failure_reason = Some("cross-node restore artifact staging failed".to_string());
    pool_failed.pool_template = Some("seed".to_string());
    let mut failed_state = local_state(failed_state_id, "failed").1;
    failed_state.failure_reason = Some("boot failed".to_string());
    let local_states = BTreeMap::from([
        (failed_restoring_id.to_string(), failed),
        local_state(live_restoring_id, "restoring"),
        (blank_failure_id.to_string(), blank),
        (pool_failed_id.to_string(), pool_failed),
        (failed_state_id.to_string(), failed_state),
    ]);

    let candidates =
        select_cluster_deleted_evict_candidates(&deleted, &local_states, 25, |_| false);

    assert_eq!(candidates, vec![failed_restoring_id]);
}

#[test]
fn cluster_deleted_evict_selects_terminal_teardown_suspend_but_not_a_publishable_one() {
    // The third leak shape: a sandbox deleted while one of its executions
    // was still starting leaves the node running a generation suspend whose
    // durable backup the cluster refuses forever. That `suspending` row can
    // never publish and nothing else reclaims it, so once the cluster
    // reports the sandbox deleted it must be selected. A `suspending` row
    // with no failure, or one whose failure a later attempt can still get
    // past, is a suspend that may yet publish and must not be — its staged
    // artifact can be the only copy of the sandbox's work.
    let terminal_id = "019e6370-cfc9-7a43-9337-399c7b51a1d1";
    let uploading_id = "019e6370-cfc9-7a43-9337-399c7b51a1d2";
    let other_failure_id = "019e6370-cfc9-7a43-9337-399c7b51a1d3";
    let deleted = [terminal_id, uploading_id, other_failure_id]
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let mut terminal = local_state(terminal_id, "suspending").1;
    terminal.failure_reason = Some(
        pplx_space_sbx_mgr_client::TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON.to_string(),
    );
    let mut other_failure = local_state(other_failure_id, "suspending").1;
    other_failure.failure_reason = Some("publish failed: rename_failed".to_string());
    let local_states = BTreeMap::from([
        (terminal_id.to_string(), terminal),
        local_state(uploading_id, "suspending"),
        (other_failure_id.to_string(), other_failure),
    ]);

    let candidates =
        select_cluster_deleted_evict_candidates(&deleted, &local_states, 25, |_| false);

    assert_eq!(candidates, vec![terminal_id]);
}

#[test]
fn cluster_deleted_evict_requires_platform_owner_and_no_pool() {
    // "No cluster row" is only evidence of deletion for rows the
    // cluster minted (`user:<uuid>` owners). Operator creations,
    // template-manager build sandboxes, orphan-adopted rows, rows
    // with no owner at all, and pool slots must never be selected
    // even when locally suspended.
    let platform_id = "019e6370-cfc9-7a43-9337-399c7b51a1d1";
    let operator_id = "019e6370-cfc9-7a43-9337-399c7b51a1d2";
    let tmplmgr_id = "019e6370-cfc9-7a43-9337-399c7b51a1d3";
    let orphaned_id = "019e6370-cfc9-7a43-9337-399c7b51a1d4";
    let ownerless_id = "019e6370-cfc9-7a43-9337-399c7b51a1d5";
    let pool_id = "019e6370-cfc9-7a43-9337-399c7b51a1d6";
    let deleted = [
        platform_id,
        operator_id,
        tmplmgr_id,
        orphaned_id,
        ownerless_id,
        pool_id,
    ]
    .iter()
    .map(ToString::to_string)
    .collect::<Vec<_>>();
    let mut pool_state = local_state(pool_id, "suspended").1;
    pool_state.pool_template = Some("seed".to_string());
    let mut ownerless_state = local_state(ownerless_id, "suspended").1;
    ownerless_state.owner = None;
    let local_states = BTreeMap::from([
        local_state(platform_id, "suspended"),
        local_state_with_owner(operator_id, "suspended", "root@local"),
        local_state_with_owner(tmplmgr_id, "suspended", "tmplmgr@local"),
        local_state_with_owner(orphaned_id, "suspended", "orphaned@local"),
        (ownerless_id.to_string(), ownerless_state),
        (pool_id.to_string(), pool_state),
    ]);

    let candidates =
        select_cluster_deleted_evict_candidates(&deleted, &local_states, 25, |_| false);

    assert_eq!(candidates, vec![platform_id]);
}

#[test]
fn cluster_deleted_evict_is_oldest_first_and_windowed() {
    // UUIDv7 ids sort by creation time; under the window the oldest
    // accumulated orphans must drain first.
    let older_id = "019e6370-cfc9-7a43-9337-399c7b51a1d1";
    let newer_id = "019f6370-cfc9-7a43-9337-399c7b51a1d2";
    let deleted = vec![newer_id.to_string(), older_id.to_string()];
    let local_states = BTreeMap::from([
        local_state(older_id, "suspended"),
        local_state(newer_id, "suspended"),
    ]);

    let candidates = select_cluster_deleted_evict_candidates(&deleted, &local_states, 1, |_| false);

    assert_eq!(candidates, vec![older_id]);
}

#[test]
fn cluster_deleted_evict_rotates_past_backed_off_candidates() {
    // A permanently-deferring oldest candidate must not consume a
    // window slot forever: once backed off, selection moves on to
    // the drainable ids sorted behind it.
    let stuck_oldest = "019e6370-cfc9-7a43-9337-399c7b51a1d1";
    let drainable = "019f6370-cfc9-7a43-9337-399c7b51a1d2";
    let deleted = vec![stuck_oldest.to_string(), drainable.to_string()];
    let local_states = BTreeMap::from([
        local_state(stuck_oldest, "suspended"),
        local_state(drainable, "suspended"),
    ]);

    let candidates =
        select_cluster_deleted_evict_candidates(&deleted, &local_states, 1, |sandbox_id| {
            sandbox_id == stuck_oldest
        });

    assert_eq!(candidates, vec![drainable]);
}

/// node-ctl's default poll, the sync interval the eviction tests run at
/// unless they are about another one.
const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_secs(crate::DEFAULT_POLL_INTERVAL_SECS);

#[test]
fn cluster_deleted_evict_quiescence_refusal_defers_to_the_window_end_not_the_flat_backoff() {
    // sbx-manager's quiescence refusal is a FailedPrecondition that says
    // how long the window has left. The id must be retried at that
    // horizon plus one sync of slack, not after the flat 30 min back-off.
    let refusal = pplx_space_common_grpc::with_retry_after(
        tonic::Status::failed_precondition("inside the 600s quiescence window"),
        Duration::from_secs(549),
    );
    assert_eq!(
        cluster_deleted_evict_refusal_disposition(&refusal, DEFAULT_SYNC_INTERVAL),
        ClusterDeletedEvictDisposition::Deferred(Duration::from_secs(549) + DEFAULT_SYNC_INTERVAL)
    );
}

#[test]
fn cluster_deleted_evict_quiescence_slack_is_one_configured_sync() {
    // The deferral is the window's end plus one configured poll, not a
    // default-sized minute: with a 20 s poll and a 10 s window, 30 s rather
    // than 70 s.
    let refusal = pplx_space_common_grpc::with_retry_after(
        tonic::Status::failed_precondition("inside the 10s quiescence window"),
        Duration::from_secs(10),
    );
    assert_eq!(
        cluster_deleted_evict_refusal_disposition(&refusal, Duration::from_secs(20)),
        ClusterDeletedEvictDisposition::Deferred(Duration::from_secs(30))
    );
}

#[test]
fn cluster_deleted_evict_refusal_without_a_horizon_keeps_the_flat_backoff() {
    // A genuine precondition failure (row transitioned, pool slot, not a
    // platform owner) carries no horizon and keeps the 30 min back-off,
    // as do the other non-failure codes.
    for status in [
        tonic::Status::failed_precondition("sandbox is an unclaimed pool slot"),
        tonic::Status::not_found("row gone"),
        tonic::Status::unimplemented("old sbx-manager"),
        tonic::Status::unavailable("draining"),
        tonic::Status::deadline_exceeded("teardown still running"),
    ] {
        assert_eq!(
            cluster_deleted_evict_refusal_disposition(&status, DEFAULT_SYNC_INTERVAL),
            ClusterDeletedEvictDisposition::Deferred(CLUSTER_DELETED_EVICT_BACKOFF)
        );
    }
}

#[test]
fn cluster_deleted_evict_horizon_is_capped_at_the_flat_backoff() {
    // A server that quotes a horizon longer than the flat back-off must
    // not be able to park an id for longer than the loop ever would.
    let refusal = pplx_space_common_grpc::with_retry_after(
        tonic::Status::failed_precondition("very long window"),
        Duration::from_secs(4 * 3600),
    );
    assert_eq!(
        cluster_deleted_evict_refusal_disposition(&refusal, DEFAULT_SYNC_INTERVAL),
        ClusterDeletedEvictDisposition::Deferred(CLUSTER_DELETED_EVICT_BACKOFF)
    );
}

#[test]
fn cluster_deleted_evict_aborted_retries_next_sync_and_other_codes_fail() {
    assert_eq!(
        cluster_deleted_evict_refusal_disposition(
            &tonic::Status::aborted("staging pull live"),
            DEFAULT_SYNC_INTERVAL
        ),
        ClusterDeletedEvictDisposition::RetryNextSync
    );
    assert_eq!(
        cluster_deleted_evict_refusal_disposition(
            &tonic::Status::internal("boom"),
            DEFAULT_SYNC_INTERVAL
        ),
        ClusterDeletedEvictDisposition::Failed(CLUSTER_DELETED_EVICT_BACKOFF)
    );
}

fn test_network_policy(action: EgressDefaultAction) -> ProtoNetworkPolicyV1 {
    ProtoNetworkPolicyV1 {
        egress_default_action: action as i32,
        ..ProtoNetworkPolicyV1::default()
    }
}

fn desired_sandbox_policy(
    source: NetworkPolicySource,
    policy: ProtoNetworkPolicyV1,
    generation: u64,
) -> SandboxNetworkPolicyState {
    SandboxNetworkPolicyState {
        sandbox_id: TEST_SANDBOX_ID.to_string(),
        source: source as i32,
        policy: Some(policy),
        generation,
        template: "seed".to_string(),
        expected_policy_ref: String::new(),
    }
}

fn local_sandbox_policy(
    applied_source: NetworkPolicySource,
    inherited: bool,
    policy: ProtoNetworkPolicyV1,
    generation: u64,
) -> NetworkPolicyDetail {
    NetworkPolicyDetail {
        sandbox_id: TEST_SANDBOX_ID.to_string(),
        effective_policy: Some(policy),
        inherited,
        source_template: if inherited {
            "seed".to_string()
        } else {
            String::new()
        },
        effective_generation: generation,
        applied_generation: generation,
        applied_source: applied_source as i32,
        authority: PolicyAuthority::Cluster.as_proto_i32(),
        applied_policy_ref: String::new(),
        orphaned: false,
    }
}

fn test_sandbox_id() -> SandboxId {
    TEST_SANDBOX_ID.parse().expect("test sandbox id parses")
}

fn ref_names(refs: Vec<FacetRef>) -> Vec<String> {
    refs.into_iter().map(|reference| reference.facet).collect()
}

#[test]
fn inventory_facets_publish_full_snapshots_on_every_tick() {
    assert_eq!(
        ref_names(periodic_outbound_refs()),
        vec![
            FACET_SANDBOX_INVENTORY,
            FACET_TEMPLATE_INVENTORY,
            FACET_NODE_STATUS
        ]
    );
}

#[test]
fn policy_facets_pull_periodically_but_do_not_publish_unprompted() {
    assert_eq!(
        ref_names(periodic_inbound_refs()),
        vec![
            FACET_RUNTIME_PROVISIONING,
            FACET_NETWORK_POLICY,
            FACET_SANDBOX_DESIRED_STATE,
            FACET_TEMPLATE_BASE_SNAPSHOT_POLICY,
            FACET_TEMPLATE_DESIRED_STATE
        ]
    );
    assert_eq!(
        FacetKind::NetworkPolicy.plugin().outbound_tick(),
        FacetTickMode::DirtyOnly
    );
    assert_eq!(
        FacetKind::SandboxDesiredState.plugin().outbound_tick(),
        FacetTickMode::Disabled
    );
    assert_eq!(
        FacetKind::TemplateBaseSnapshotPolicy
            .plugin()
            .outbound_tick(),
        FacetTickMode::Disabled
    );
    assert_eq!(
        FacetKind::TemplateDesiredState.plugin().outbound_tick(),
        FacetTickMode::Disabled
    );
}

/// When the batched read fails, each sandbox's policy is read on its own: a
/// sandbox whose read fails fails alone, one Sandbox Manager doesn't have is
/// missing, and the reads run at once, so slow ones overlap instead of adding
/// up against the pass's watchdog.
#[tokio::test(start_paused = true)]
async fn each_sandbox_policy_is_read_on_its_own_and_at_once() {
    let [found, absent, unknown, unreadable] = std::array::from_fn(|_| SandboxId::new());
    let started = tokio::time::Instant::now();
    let local = network_policy::read_each_sandbox_network_policy(
        &[found, absent, unknown, unreadable],
        |sandbox_id| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if sandbox_id == found {
                Ok(Some(NetworkPolicyDetail::default()))
            } else if sandbox_id == absent {
                Ok(None)
            } else if sandbox_id == unknown {
                Err(SandboxInventoryEnrichmentError::GetNetworkPolicies(
                    tonic::Status::not_found("missing sandbox"),
                ))
            } else {
                Err(SandboxInventoryEnrichmentError::GetNetworkPolicies(
                    tonic::Status::unavailable("template policy wait timed out"),
                ))
            }
        },
    )
    .await;

    assert_eq!(
        started.elapsed(),
        Duration::from_secs(5),
        "the reads overlap"
    );
    assert_eq!(local.policies.keys().collect::<Vec<_>>(), [&found]);
    assert_eq!(local.missing, BTreeSet::from([absent, unknown]));
    assert_eq!(local.failed.keys().collect::<Vec<_>>(), [&unreadable]);
    assert!(local.failed[&unreadable].contains("template policy wait timed out"));
}

#[derive(Default)]
struct RecordingPortExposureApplier {
    calls: Vec<(String, u32)>,
    /// Result to return per call, in order; `Ok(())` when exhausted.
    results: std::collections::VecDeque<Result<(), SandboxPortExposureApplyError>>,
}

impl SandboxPortExposureApplier for RecordingPortExposureApplier {
    fn apply<'a>(
        &'a mut self,
        sandbox_id: &'a str,
        exposure: &'a SandboxPortExposureDesiredState,
    ) -> Pin<Box<dyn Future<Output = SandboxPortExposureApplyOutcome> + Send + 'a>> {
        self.calls
            .push((sandbox_id.to_string(), exposure.guest_port));
        let result = self.results.pop_front().unwrap_or(Ok(()));
        Box::pin(async {
            SandboxPortExposureApplyOutcome {
                result,
                bridge_status: None,
                service_generation: None,
            }
        })
    }
}

fn open_exposure(guest_port: u32) -> SandboxPortExposureDesiredState {
    SandboxPortExposureDesiredState {
        protocol: SandboxPortProtocol::Tcp as i32,
        guest_port,
        desired_state: SandboxPortDesiredStateKind::SandboxPortDesiredStateOpen as i32,
    }
}

/// Build the stale-pod-netns terminal status the way node-manager does:
/// `FailedPrecondition` tagged with the machine-readable metadata marker.
fn stale_pod_netns_status() -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(
        "pod network namespace is gone; the sandbox allocation is stale",
    );
    status.metadata_mut().insert(
        EXPOSE_TERMINAL_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(EXPOSE_TERMINAL_REASON_STALE_POD_NETNS),
    );
    status
}

fn terminal_expose_error() -> SandboxPortExposureApplyError {
    SandboxPortExposureApplyError::Rpc {
        operation: PortExposureRpc::Expose,
        status: stale_pod_netns_status(),
    }
}

fn terminal_bridge_error() -> SandboxPortExposureApplyError {
    // sbx-manager marks the guest-unreachable precondition terminal; the
    // marker (not the bare code) is what completes the ref.
    SandboxPortExposureApplyError::Bridge(OpenLoopbackBridgeError::Rpc(
        pplx_space_rpc_status_protocol::mark_desired_state_apply_terminal(
            tonic::Status::failed_precondition(
                "sandbox is failed; the guest is not reachable for loopback bridge operations",
            ),
        ),
    ))
}

#[tokio::test]
async fn sandbox_with_port_lease_but_missing_state_applies_exposures_and_retries() {
    let mut applier = RecordingPortExposureApplier::default();
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    let mut apply_states = Vec::new();
    let action = sandbox_desired_reconcile_action(false, true, true);

    reconcile_sandbox_port_exposures(
        PortExposureReconcileMode { action },
        &mut applier,
        TEST_SANDBOX_ID,
        vec![open_exposure(8_080)],
        &mut stats,
        &mut element_errors,
        &mut apply_states,
    )
    .await;

    assert_eq!(applier.calls, vec![(TEST_SANDBOX_ID.to_string(), 8_080)]);
    assert_eq!(stats.sandboxes_applied, 1);
    assert_eq!(
        element_errors.get(TEST_SANDBOX_ID).map(String::as_str),
        Some("local sandbox state unavailable")
    );
    assert_eq!(apply_states.len(), 1);
    assert_eq!(apply_states[0].sandbox_id, TEST_SANDBOX_ID);
    assert_eq!(apply_states[0].guest_port, 8_080);
    assert_eq!(
        apply_states[0].apply_state,
        SandboxPortApplyStateKind::SandboxPortApplyStateApplied as i32
    );
}

#[tokio::test]
async fn terminal_expose_failure_keeps_ref_retryable() {
    // A terminal stale-netns failure must publish the failed observation and
    // keep the ref retryable: a repair owner may not yet be available to
    // retire the stranded sandbox.
    let mut applier = RecordingPortExposureApplier {
        results: std::collections::VecDeque::from([Err(terminal_expose_error())]),
        ..RecordingPortExposureApplier::default()
    };
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    let mut apply_states = Vec::new();

    reconcile_sandbox_port_exposures(
        PortExposureReconcileMode {
            action: SandboxDesiredReconcileAction::ApplyPortExposuresAndRetry,
        },
        &mut applier,
        TEST_SANDBOX_ID,
        vec![open_exposure(8_080)],
        &mut stats,
        &mut element_errors,
        &mut apply_states,
    )
    .await;

    // Ref stays retryable: the terminal error is recorded as an element
    // error, plus the missing-local-state retry marker.
    let recorded = element_errors
        .get(TEST_SANDBOX_ID)
        .map(String::as_str)
        .unwrap_or_default();
    assert!(
        recorded.contains("pod network namespace is gone"),
        "expected terminal diagnostic recorded as element error: {recorded}"
    );
    assert!(recorded.contains("local sandbox state unavailable"));
    // The failed observation is still published for the cluster side.
    assert_eq!(apply_states.len(), 1);
    assert_eq!(
        apply_states[0].apply_state,
        SandboxPortApplyStateKind::SandboxPortApplyStateFailed as i32
    );
}

#[tokio::test]
async fn terminal_loopback_bridge_failure_with_local_state_completes_ref() {
    // The dominant unreachable-guest poison case: the guest is unreachable
    // (sandbox failed/suspending/suspended/stopped), so the loopback-bridge
    // open answers FailedPrecondition. The failed observation is published,
    // but the ref completes so it stops pinning the queue-lag gauge.
    let mut applier = RecordingPortExposureApplier {
        results: std::collections::VecDeque::from([Err(terminal_bridge_error())]),
        ..RecordingPortExposureApplier::default()
    };
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    let mut apply_states = Vec::new();
    let action = sandbox_desired_reconcile_action(true, true, true);
    assert_eq!(action, SandboxDesiredReconcileAction::ApplyAll);

    reconcile_sandbox_port_exposures(
        PortExposureReconcileMode { action },
        &mut applier,
        TEST_SANDBOX_ID,
        vec![open_exposure(8_080)],
        &mut stats,
        &mut element_errors,
        &mut apply_states,
    )
    .await;

    assert!(element_errors.is_empty());
    assert_eq!(stats.sandboxes_applied, 0);
    assert_eq!(apply_states.len(), 1);
    assert_eq!(
        apply_states[0].apply_state,
        SandboxPortApplyStateKind::SandboxPortApplyStateFailed as i32
    );
    let error = apply_states[0].error.as_deref().unwrap_or_default();
    assert!(
        error.contains("spaced_open_loopback_bridge"),
        "diagnostic missing: {error}"
    );
    assert!(
        error.contains("not reachable for loopback bridge"),
        "diagnostic missing: {error}"
    );
}

#[tokio::test]
async fn retryable_expose_failure_still_fails_the_ref() {
    let mut applier = RecordingPortExposureApplier {
        results: std::collections::VecDeque::from([Err(SandboxPortExposureApplyError::Rpc {
            operation: PortExposureRpc::Expose,
            status: tonic::Status::internal("netlink operation timed out after 5s"),
        })]),
        ..RecordingPortExposureApplier::default()
    };
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    let mut apply_states = Vec::new();

    reconcile_sandbox_port_exposures(
        PortExposureReconcileMode {
            action: SandboxDesiredReconcileAction::ApplyPortExposuresAndRetry,
        },
        &mut applier,
        TEST_SANDBOX_ID,
        vec![open_exposure(8_080)],
        &mut stats,
        &mut element_errors,
        &mut apply_states,
    )
    .await;

    let recorded = element_errors
        .get(TEST_SANDBOX_ID)
        .map(String::as_str)
        .unwrap_or_default();
    assert!(recorded.contains("netlink operation timed out"));
    assert!(recorded.contains("local sandbox state unavailable"));
    assert_eq!(apply_states.len(), 1);
    assert_eq!(
        apply_states[0].apply_state,
        SandboxPortApplyStateKind::SandboxPortApplyStateFailed as i32
    );
}

#[tokio::test]
async fn terminal_expose_failure_with_local_state_stays_retryable() {
    // `ApplyAll` means sbx-manager returned local state, which is published
    // into `sandbox_observed_states` and excludes the row from the orphan
    // candidate query — so no live owner would repair a completed ref.
    // A terminal failure here must stay retryable (record the element error),
    // not complete the ref.
    let mut applier = RecordingPortExposureApplier {
        results: std::collections::VecDeque::from([Err(terminal_expose_error())]),
        ..RecordingPortExposureApplier::default()
    };
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    let mut apply_states = Vec::new();

    reconcile_sandbox_port_exposures(
        PortExposureReconcileMode {
            action: SandboxDesiredReconcileAction::ApplyAll,
        },
        &mut applier,
        TEST_SANDBOX_ID,
        vec![open_exposure(8_080)],
        &mut stats,
        &mut element_errors,
        &mut apply_states,
    )
    .await;

    // Ref stays retryable: no orphan owner for a surviving-local-state row.
    let recorded = element_errors
        .get(TEST_SANDBOX_ID)
        .map(String::as_str)
        .unwrap_or_default();
    assert!(
        recorded.contains("pod network namespace is gone"),
        "expected terminal diagnostic recorded as element error: {recorded}"
    );
    assert_eq!(apply_states.len(), 1);
    assert_eq!(
        apply_states[0].apply_state,
        SandboxPortApplyStateKind::SandboxPortApplyStateFailed as i32
    );
}

#[test]
fn port_exposure_errors_classify_terminal_failures_precisely() {
    // Terminal: ExposePort tagged with the stale-pod-netns marker, or
    // ExposePort allocation NotFound.
    assert!(terminal_expose_error().is_terminal());
    assert!(
        SandboxPortExposureApplyError::Rpc {
            operation: PortExposureRpc::Expose,
            status: tonic::Status::not_found("sandbox not allocated"),
        }
        .is_terminal()
    );

    // NOT terminal: a bare ExposePort FailedPrecondition with no marker is
    // the root-namespace ingress-safety rejection — a live allocation the
    // orphan reconciler won't repair, so it must stay retryable.
    assert!(
        !SandboxPortExposureApplyError::Rpc {
            operation: PortExposureRpc::Expose,
            status: tonic::Status::failed_precondition(
                "refusing to expose tcp/9012 in the root network namespace"
            ),
        }
        .is_terminal()
    );
    // Guest-unreachable loopback-bridge open (sandbox failed/suspending/
    // suspended/stopped), marked terminal by sbx-manager, is terminal —
    // the dominant unreachable-guest poison case.
    assert!(terminal_bridge_error().is_terminal());
    // An UNMARKED bridge FailedPrecondition — the transient
    // `guest_not_ready` relayed from a still-initializing guest — is NOT
    // terminal, so the ref keeps retrying at the queue's fast cadence.
    assert!(
        !SandboxPortExposureApplyError::Bridge(OpenLoopbackBridgeError::Rpc(
            tonic::Status::failed_precondition("guest_not_ready"),
        ))
        .is_terminal()
    );

    // Same codes on other RPCs, transport-ish codes on ExposePort, and
    // non-terminal bridge failures all stay retryable.
    assert!(
        !SandboxPortExposureApplyError::Rpc {
            operation: PortExposureRpc::Allow,
            status: tonic::Status::not_found("sandbox not allocated"),
        }
        .is_terminal()
    );
    // Even the stale-pod-netns marker on a non-Expose RPC is not terminal —
    // only ExposePort carries this contract.
    assert!(
        !SandboxPortExposureApplyError::Rpc {
            operation: PortExposureRpc::Allow,
            status: stale_pod_netns_status(),
        }
        .is_terminal()
    );
    assert!(
        !SandboxPortExposureApplyError::Rpc {
            operation: PortExposureRpc::Expose,
            status: tonic::Status::internal("add ingress DNAT failed"),
        }
        .is_terminal()
    );
    assert!(
        !SandboxPortExposureApplyError::Rpc {
            operation: PortExposureRpc::Expose,
            status: tonic::Status::unavailable("node-manager unavailable"),
        }
        .is_terminal()
    );
    assert!(
        !SandboxPortExposureApplyError::Invalid("unsupported protocol".to_string()).is_terminal()
    );
    // A bridge RPC with a transient code, and the bridge not-ready /
    // connect arms, all stay retryable.
    assert!(
        !SandboxPortExposureApplyError::Bridge(OpenLoopbackBridgeError::Rpc(
            tonic::Status::unavailable("sbx-manager draining"),
        ))
        .is_terminal()
    );
    assert!(
        !SandboxPortExposureApplyError::Bridge(OpenLoopbackBridgeError::NotReady(
            "status=WaitingForListener".to_string(),
        ))
        .is_terminal()
    );
    assert!(
        !SandboxPortExposureApplyError::Bridge(OpenLoopbackBridgeError::Connect(
            "socket refused".to_string(),
        ))
        .is_terminal()
    );
}

#[test]
fn local_desired_state_apply_classifies_terminal_codes() {
    // Only a status sbx-manager marked terminal (a stuck auto-lifecycle
    // state that never settles) completes the ref.
    assert!(
        LocalDesiredStateApplyError::Rpc {
            operation: LocalDesiredStateRpc::SetAutoLifecyclePolicy,
            status: pplx_space_rpc_status_protocol::mark_desired_state_apply_terminal(
                tonic::Status::failed_precondition(
                    "cannot update auto lifecycle while sandbox is failed",
                ),
            ),
        }
        .is_terminal()
    );
    // Unmarked statuses all stay retryable: an unmarked FailedPrecondition
    // (a transient transitioning state that settles), a bare NotFound (the
    // startup race where the local row has not appeared yet), transport /
    // Internal / Unimplemented / DeadlineExceeded.
    assert!(
        !LocalDesiredStateApplyError::Rpc {
            operation: LocalDesiredStateRpc::SetAutoLifecyclePolicy,
            status: tonic::Status::failed_precondition(
                "cannot update auto lifecycle while sandbox is resuming",
            ),
        }
        .is_terminal()
    );
    for status in [
        tonic::Status::not_found("sandbox not found"),
        tonic::Status::unavailable("sbx-manager draining for restart"),
        tonic::Status::internal("db transaction commit failed"),
        tonic::Status::unimplemented("rollout skew: RPC not yet served"),
        tonic::Status::deadline_exceeded("timed out"),
    ] {
        assert!(
            !LocalDesiredStateApplyError::Rpc {
                operation: LocalDesiredStateRpc::EnableSnapshots,
                status,
            }
            .is_terminal()
        );
    }
}

#[test]
fn terminal_local_desired_state_apply_completes_ref() {
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    handle_local_desired_state_apply(
        Err(LocalDesiredStateApplyError::Rpc {
            operation: LocalDesiredStateRpc::SetAutoLifecyclePolicy,
            status: pplx_space_rpc_status_protocol::mark_desired_state_apply_terminal(
                tonic::Status::failed_precondition(
                    "cannot update auto lifecycle while sandbox is failed",
                ),
            ),
        }),
        TEST_SANDBOX_ID,
        &mut stats,
        &mut element_errors,
    );
    // Terminal: the ref completes (no element error) and is not counted as
    // an applied sandbox; periodic sync re-applies after state changes.
    assert!(element_errors.is_empty());
    assert_eq!(stats.sandboxes_applied, 0);
}

#[test]
fn retryable_local_desired_state_apply_fails_ref() {
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    handle_local_desired_state_apply(
        Err(LocalDesiredStateApplyError::Rpc {
            operation: LocalDesiredStateRpc::SetAutoLifecyclePolicy,
            status: tonic::Status::unavailable("sbx-manager draining for restart"),
        }),
        TEST_SANDBOX_ID,
        &mut stats,
        &mut element_errors,
    );
    // Transient: an element error is recorded so the queue re-drives the
    // ref, and the diagnostic names the operation.
    let error = element_errors.get(TEST_SANDBOX_ID).map(String::as_str);
    assert_eq!(stats.sandboxes_applied, 0);
    let error = error.unwrap_or_default();
    assert!(
        error.contains("set auto-lifecycle policy"),
        "diagnostic missing operation: {error}"
    );
}

#[test]
fn applied_local_desired_state_counts_as_applied() {
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    handle_local_desired_state_apply(Ok(()), TEST_SANDBOX_ID, &mut stats, &mut element_errors);
    assert!(element_errors.is_empty());
    assert_eq!(stats.sandboxes_applied, 1);
}

#[test]
fn sandbox_policy_apply_filter_skips_matching_policies() {
    let policy = test_network_policy(EgressDefaultAction::Allow);
    let desired_template = desired_sandbox_policy(NetworkPolicySource::Template, policy.clone(), 7);
    let local_template =
        local_sandbox_policy(NetworkPolicySource::Template, true, policy.clone(), 7);
    assert!(!sandbox_policy_needs_apply(
        &desired_template,
        Some(&local_template)
    ));

    let desired_override = desired_sandbox_policy(NetworkPolicySource::Override, policy.clone(), 8);
    let local_override = local_sandbox_policy(NetworkPolicySource::Override, false, policy, 8);
    assert!(!sandbox_policy_needs_apply(
        &desired_override,
        Some(&local_override)
    ));

    let sandbox_id = test_sandbox_id();
    let local_policies =
        LocalSandboxNetworkPolicies::from_policies(BTreeMap::from([(sandbox_id, local_template)]));
    assert_eq!(
        sandbox_policy_reconcile_action(&desired_template, &sandbox_id, &local_policies),
        SandboxPolicyReconcileAction::Skip
    );
}

/// An inherited policy's local generations are the template's counter, not
/// the sandbox generation node-ctl reconciles with, so they never match it
/// once the template has changed. A matching inherited policy is skipped
/// rather than re-applied, and a gateway refresh queued, on every pass.
#[test]
fn sandbox_policy_apply_filter_matches_inherited_policy_by_content() {
    let policy = test_network_policy(EgressDefaultAction::Allow);
    let desired = desired_sandbox_policy(NetworkPolicySource::Template, policy.clone(), 1);
    let local = local_sandbox_policy(NetworkPolicySource::Template, true, policy, 2);
    assert!(!sandbox_policy_needs_apply(&desired, Some(&local)));

    let stale_template = local_sandbox_policy(
        NetworkPolicySource::Template,
        true,
        test_network_policy(EgressDefaultAction::Deny),
        2,
    );
    assert!(sandbox_policy_needs_apply(&desired, Some(&stale_template)));

    // The gateway has not applied the template generation the sandbox now
    // inherits, so the policy is applied again to refresh it.
    let gateway_behind = NetworkPolicyDetail {
        applied_generation: 1,
        ..local_sandbox_policy(
            NetworkPolicySource::Template,
            true,
            test_network_policy(EgressDefaultAction::Allow),
            2,
        )
    };
    assert!(sandbox_policy_needs_apply(&desired, Some(&gateway_behind)));
}

#[test]
fn sandbox_policy_apply_filter_applies_on_missing_or_effective_drift() {
    let desired = desired_sandbox_policy(
        NetworkPolicySource::Override,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );
    assert!(sandbox_policy_needs_apply(&desired, None));

    let stale_generation = local_sandbox_policy(
        NetworkPolicySource::Override,
        false,
        test_network_policy(EgressDefaultAction::Allow),
        6,
    );
    assert!(sandbox_policy_needs_apply(
        &desired,
        Some(&stale_generation)
    ));

    let wrong_policy = local_sandbox_policy(
        NetworkPolicySource::Override,
        false,
        test_network_policy(EgressDefaultAction::Deny),
        7,
    );
    assert!(sandbox_policy_needs_apply(&desired, Some(&wrong_policy)));

    let wrong_source = local_sandbox_policy(
        NetworkPolicySource::Template,
        true,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );
    assert!(sandbox_policy_needs_apply(&desired, Some(&wrong_source)));

    let mut local_authority = local_sandbox_policy(
        NetworkPolicySource::Override,
        false,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );
    local_authority.authority = PolicyAuthority::Local.as_proto_i32();
    assert!(sandbox_policy_needs_apply(&desired, Some(&local_authority)));
}

/// With a reference on both sides, the one the gateway installed decides
/// whether the cluster's policy is installed, in place of the generation
/// checks; Sandbox Manager's stored copy must still match, since it
/// delivers that copy next. Without a reference on either side, the copies
/// are compared as before.
#[test]
fn sandbox_policy_apply_filter_decides_by_references_when_both_sides_have_one() {
    let installed = "cluster:sandbox:s:generation:7:sha256:".to_owned() + &"a".repeat(64);
    let other = "cluster:sandbox:s:generation:8:sha256:".to_owned() + &"a".repeat(64);
    let allow = || test_network_policy(EgressDefaultAction::Allow);
    let deny = || test_network_policy(EgressDefaultAction::Deny);
    let cases = [
        (
            "equal references, matching copy",
            installed.as_str(),
            installed.as_str(),
            allow(),
            false,
        ),
        (
            "equal references, stale copy",
            installed.as_str(),
            installed.as_str(),
            deny(),
            true,
        ),
        (
            "different references, matching copy",
            other.as_str(),
            installed.as_str(),
            allow(),
            true,
        ),
        (
            "no expected reference, stale copy",
            "",
            installed.as_str(),
            deny(),
            true,
        ),
        (
            "no installed reference, matching copy",
            installed.as_str(),
            "",
            allow(),
            false,
        ),
    ];
    for (case, expected, applied, local_policy, needs_apply) in cases {
        let desired = SandboxNetworkPolicyState {
            expected_policy_ref: expected.to_owned(),
            ..desired_sandbox_policy(NetworkPolicySource::Override, allow(), 7)
        };
        let local = NetworkPolicyDetail {
            applied_policy_ref: applied.to_owned(),
            ..local_sandbox_policy(NetworkPolicySource::Override, false, local_policy, 7)
        };
        assert_eq!(
            sandbox_policy_needs_apply(&desired, Some(&local)),
            needs_apply,
            "{case}"
        );
    }
}

/// The cluster clears an override Sandbox Manager has stored but not yet
/// delivered: the gateway still holds the template default the cluster
/// expects, but Sandbox Manager would deliver the stored override next, so
/// the clear is still handed back.
#[test]
fn a_cleared_override_that_was_not_yet_delivered_is_handed_back() {
    let template_default =
        "cluster:template:seed:generation:3:sha256:".to_owned() + &"b".repeat(64);
    let desired = SandboxNetworkPolicyState {
        expected_policy_ref: template_default.clone(),
        ..desired_sandbox_policy(
            NetworkPolicySource::Template,
            test_network_policy(EgressDefaultAction::Deny),
            9,
        )
    };
    let stored_override = NetworkPolicyDetail {
        applied_policy_ref: template_default,
        applied_source: NetworkPolicySource::Template as i32,
        ..local_sandbox_policy(
            NetworkPolicySource::Override,
            false,
            test_network_policy(EgressDefaultAction::Allow),
            8,
        )
    };

    assert!(sandbox_policy_needs_apply(&desired, Some(&stored_override)));
}

#[test]
fn sandbox_policy_reconcile_action_skips_known_missing_local_sandbox() {
    let desired = desired_sandbox_policy(
        NetworkPolicySource::Override,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );
    let sandbox_id = test_sandbox_id();
    let mut local_policies = LocalSandboxNetworkPolicies::default();
    local_policies.insert_missing(sandbox_id);

    assert_eq!(
        sandbox_policy_reconcile_action(&desired, &sandbox_id, &local_policies),
        SandboxPolicyReconcileAction::Skip
    );
}

#[test]
fn sandbox_policy_reconcile_action_applies_when_policy_was_not_prefetched() {
    let desired = desired_sandbox_policy(
        NetworkPolicySource::Override,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );
    let sandbox_id = test_sandbox_id();
    let local_policies = LocalSandboxNetworkPolicies::default();

    assert_eq!(
        sandbox_policy_reconcile_action(&desired, &sandbox_id, &local_policies),
        SandboxPolicyReconcileAction::Apply
    );
}

#[test]
fn sandbox_policy_apply_filter_applies_on_stale_gateway_state() {
    let desired = desired_sandbox_policy(
        NetworkPolicySource::Template,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );

    let mut stale_applied_generation = local_sandbox_policy(
        NetworkPolicySource::Template,
        true,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );
    stale_applied_generation.applied_generation = 6;
    assert!(sandbox_policy_needs_apply(
        &desired,
        Some(&stale_applied_generation)
    ));

    let mut stale_applied_source = local_sandbox_policy(
        NetworkPolicySource::Template,
        true,
        test_network_policy(EgressDefaultAction::Allow),
        7,
    );
    stale_applied_source.applied_source = NetworkPolicySource::Override as i32;
    assert!(sandbox_policy_needs_apply(
        &desired,
        Some(&stale_applied_source)
    ));
}

#[test]
fn published_sandbox_state_uses_batched_enrichment() {
    let execution: pplx_space_execution_common::proto::ExecutionMetadata =
        (&pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
            pplx_space_cpu_arch::Arch::Aarch64,
            vec![],
        ))
            .into();
    let sandbox = SandboxInfo {
        sandbox_id: TEST_SANDBOX_ID.to_string(),
        template: Some("seed".to_string()),
        lifecycle: Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started as i32),
        snapshots_enabled: true,
        state_degraded: true,
        activation_attempt_id: Some(TEST_ACTIVATION_ATTEMPT_ID.to_string()),
        auto_lifecycle_authority: PolicyAuthority::Cluster.as_proto_i32(),
        auto_lifecycle_status: Some(pplx_space_sbx_mgr_client::proto::AutoLifecycleStatus {
            conditions: vec![
                pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionStatus {
                    condition_set:
                        pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionSetId::AccessIdle
                            as i32,
                    last_touched_at: Some(prost_types::Timestamp {
                        seconds: 1,
                        nanos: 0,
                    }),
                    ..Default::default()
                },
                pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionStatus {
                    condition_set:
                        pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionSetId::CommandIdle
                            as i32,
                    last_touched_at: Some(prost_types::Timestamp {
                        seconds: 2,
                        nanos: 0,
                    }),
                    ..Default::default()
                },
            ],
            last_access_at: Some(prost_types::Timestamp {
                seconds: 10,
                nanos: 0,
            }),
            last_command_at: Some(prost_types::Timestamp {
                seconds: 20,
                nanos: 0,
            }),
            next_auto_event_at: Some(prost_types::Timestamp {
                seconds: 40,
                nanos: 0,
            }),
            ..Default::default()
        }),
        execution: Some(execution.clone()),
        state_changed_at: Some(prost_types::Timestamp {
            seconds: 30,
            nanos: 0,
        }),
        quarantine_recovery: Some(
            pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservation {
                local_quarantine_id: "019e6370-cfc9-7a43-9337-399c7b51a1db".to_string(),
                observed_owner: pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservedOwner::LegacyRecovery as i32,
                attempt_count: 3,
                next_attempt_at: Some(prost_types::Timestamp {
                    seconds: 1_786_800_000,
                    nanos: 0,
                }),
                schema_version: 1,
                ..Default::default()
            },
        ),
        ..SandboxInfo::default()
    };
    let policy = NetworkPolicyDetail {
        sandbox_id: sandbox.sandbox_id.clone(),
        applied_generation: 7,
        applied_source: NetworkPolicySource::Override as i32,
        authority: PolicyAuthority::Cluster.as_proto_i32(),
        applied_policy_ref: "cluster:sandbox:installed:generation:7:sha256:00".to_owned(),
        ..NetworkPolicyDetail::default()
    };
    let snapshot = SnapshotDetail {
        id: "d-test".to_string(),
        sandbox_id: sandbox.sandbox_id.clone(),
        ..SnapshotDetail::default()
    };

    let state = published_sandbox_state(&sandbox, Some(42), Some(&policy), vec![snapshot.clone()]);

    assert_eq!(state.sandbox_id, sandbox.sandbox_id);
    assert_eq!(state.status.as_deref(), Some("started"));
    assert_eq!(state.observed_network_policy_generation, 7);
    assert_eq!(state.observed_network_policy_source, policy.applied_source);
    assert_eq!(state.observed_network_policy_authority, policy.authority);
    assert_eq!(state.observed_network_policy_ref, policy.applied_policy_ref);
    assert_eq!(state.disk_usage_bytes, Some(42));
    assert_eq!(state.snapshots, vec![snapshot]);
    assert_eq!(state.execution, Some(execution));
    assert_eq!(
        state.state_changed_at,
        Some(prost_types::Timestamp {
            seconds: 30,
            nanos: 0,
        })
    );
    assert_eq!(state.quarantine_recovery, sandbox.quarantine_recovery);
    assert_eq!(
        state.activation_attempt_id.as_deref(),
        Some(TEST_ACTIVATION_ATTEMPT_ID)
    );
    assert!(state.state_degraded);
    assert_eq!(
        state.last_used_at,
        Some(prost_types::Timestamp {
            seconds: 20,
            nanos: 0,
        })
    );
    assert_eq!(
        state.last_access_at,
        Some(prost_types::Timestamp {
            seconds: 10,
            nanos: 0,
        })
    );
    assert_eq!(
        state.last_command_at,
        Some(prost_types::Timestamp {
            seconds: 20,
            nanos: 0,
        })
    );
    assert_eq!(
        state.next_auto_event_at,
        Some(prost_types::Timestamp {
            seconds: 40,
            nanos: 0,
        })
    );
}

#[test]
fn quarantined_published_sandbox_state_wire_shape() {
    let sandbox = pplx_space_sbx_mgr_client::test_support::with_suspend_artifact(
        pplx_space_sbx_mgr_client::test_support::quarantined_sandbox_info_fixture(
            "local artifact publication failed",
            "suspend_snapshot_publication_failed",
        ),
    );

    let state = published_sandbox_state(&sandbox, None, None, Vec::new());

    insta::assert_debug_snapshot!(state);
}

#[test]
fn missing_or_unknown_lifecycle_preserves_cluster_state() {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
    for (lifecycle, expected, degraded) in [
        (None, None, true),
        (
            Some(SandboxLifecycleState::Suspended as i32),
            Some("suspended"),
            false,
        ),
        (Some(0), None, true),
        (Some(999), None, true),
    ] {
        let sandbox = SandboxInfo {
            sandbox_id: TEST_SANDBOX_ID.to_string(),
            lifecycle,
            state_changed_at: Some(prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            ..Default::default()
        };
        let publication = published_sandbox_state(&sandbox, None, None, Vec::new());
        assert_eq!(publication.status.as_deref(), expected);
        assert_eq!(
            publication.state_changed_at,
            expected.and(sandbox.state_changed_at)
        );
        assert_eq!(publication.state_degraded, degraded);
        assert!(publication.present);
    }
}

/// The control plane still reads a cleanup-owned row's status as
/// `cleanup_required` or `cleanup_failed`, whichever teardown transition
/// sandbox-manager publishes it under.
#[test]
fn a_cleanup_owned_row_publishes_its_cleanup_status() {
    use pplx_space_sbx_mgr_client::proto::{
        SandboxCleanup, SandboxCleanupState, SandboxLifecycleState,
    };
    for (cleanup, expected) in [
        (SandboxCleanupState::Required, "cleanup_required"),
        (SandboxCleanupState::Failed, "cleanup_failed"),
    ] {
        for lifecycle in [
            SandboxLifecycleState::Stopping,
            SandboxLifecycleState::Deleting,
            SandboxLifecycleState::Suspending,
        ] {
            let sandbox = SandboxInfo {
                sandbox_id: TEST_SANDBOX_ID.to_string(),
                lifecycle: Some(lifecycle as i32),
                cleanup: Some(SandboxCleanup {
                    state: cleanup as i32,
                    ..SandboxCleanup::default()
                }),
                ..Default::default()
            };
            let publication = published_sandbox_state(&sandbox, None, None, Vec::new());
            assert_eq!(
                publication.status.as_deref(),
                Some(expected),
                "{lifecycle:?}"
            );
            assert!(!publication.state_degraded);
        }
    }
}

#[test]
fn recovered_suspended_published_sandbox_state_wire_shape() {
    let sandbox = pplx_space_sbx_mgr_client::test_support::with_suspend_artifact(
        pplx_space_sbx_mgr_client::test_support::recovered_suspended_sandbox_info_fixture(),
    );

    let state = published_sandbox_state(&sandbox, None, None, Vec::new());

    insta::assert_debug_snapshot!(state);
}

#[test]
fn published_sandbox_state_ignores_lifecycle_condition_clocks_for_activity() {
    let sandbox = SandboxInfo {
        sandbox_id: TEST_SANDBOX_ID.to_string(),
        template: Some("seed".to_string()),
        lifecycle: Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started as i32),
        auto_lifecycle_status: Some(pplx_space_sbx_mgr_client::proto::AutoLifecycleStatus {
            conditions: vec![
                pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionStatus {
                    condition_set:
                        pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionSetId::AccessIdle
                            as i32,
                    last_touched_at: Some(prost_types::Timestamp {
                        seconds: 10,
                        nanos: 0,
                    }),
                    ..Default::default()
                },
                pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionStatus {
                    condition_set:
                        pplx_space_sbx_mgr_client::proto::AutoLifecycleConditionSetId::CommandIdle
                            as i32,
                    last_touched_at: Some(prost_types::Timestamp {
                        seconds: 20,
                        nanos: 0,
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
        ..SandboxInfo::default()
    };
    let state = published_sandbox_state(&sandbox, None, None, Vec::new());

    assert_eq!(state.observed_network_policy, None);
    assert_eq!(state.observed_network_policy_generation, 0);
    assert_eq!(state.observed_network_policy_source, 0);
    assert_eq!(state.observed_network_policy_authority, 0);
    assert_eq!(state.observed_network_policy_ref, "");
    assert_eq!(state.last_used_at, None);
    assert_eq!(state.last_access_at, None);
    assert_eq!(state.last_command_at, None);
}

/// A fetch that outruns the budget yields no report, never an empty one.
///
/// This is the safety property the whole field rests on: an empty report
/// asserts the disk holds nothing that needs rescuing, and an enumeration
/// that never finished has established no such thing. Nothing in the type
/// system enforces it — both arms return the same `Option`, and
/// `Some(PendingLocalBackupReport::default())` compiles exactly as well as
/// `None`.
///
/// The inner future is what makes this non-vacuous: it *would* answer, and
/// with the empty report that is the dangerous value, so the assertion
/// fails if the budget stops cutting it off. Virtual time keeps it
/// hermetic and instant — the real collector would otherwise reach
/// whatever sandbox-manager happens to be listening on the host socket.
#[tokio::test(start_paused = true)]
async fn a_fetch_that_outruns_the_budget_yields_no_report() {
    let report = bounded_pending_local_backups(async {
        tokio::time::sleep(PENDING_LOCAL_BACKUP_BUDGET * 10).await;
        Some(PendingLocalBackupReport {
            pending: Vec::new(),
        })
    })
    .await;

    assert_eq!(
        report, None,
        "a fetch cut off by the budget must not claim the disk is clean"
    );
}

/// The budget must not swallow an answer that arrives in time.
///
/// What this catches is the `Ok` arm being rewritten to discard its
/// report — `Ok(_) => None`. It is not what stops a zero budget: the test
/// above already fails at zero, because the slow fetch sleeps a multiple
/// of the budget and so returns immediately too.
#[tokio::test(start_paused = true)]
async fn a_fetch_inside_the_budget_is_reported() {
    let report = bounded_pending_local_backups(async {
        tokio::time::sleep(PENDING_LOCAL_BACKUP_BUDGET / 2).await;
        Some(PendingLocalBackupReport {
            pending: Vec::new(),
        })
    })
    .await;

    assert_eq!(
        report,
        Some(PendingLocalBackupReport {
            pending: Vec::new()
        })
    );
}

/// The budget has to stay a small share of the interval it buys time
/// against.
///
/// The two tests above are relative — the slow fetch sleeps a multiple of
/// the budget, so they pass at any non-degenerate value, including one
/// large enough to starve the census they are supposed to protect. They
/// pass at every budget large enough to matter, which is precisely why
/// they can neither floor nor cap it. This pins the absolute property
/// they cannot: the report is
/// regenerated on the next poll, so spending an appreciable fraction of
/// that interval waiting for it trades a publish for a value that is
/// about to be recomputed anyway.
///
/// `DEFAULT_POLL_INTERVAL_SECS` is the last-resort fallback in
/// `resolve_poll_interval`, behind the CLI flag and the config file — but
/// it is the deployed number: `space-node-ctl`'s chart sets
/// `pollIntervalSecs: 60` and passes it as `--poll-interval-secs`. An
/// operator who shortens the interval materially would want to revisit
/// the budget, and this assertion is where that shows up.
#[test]
fn the_budget_stays_a_small_share_of_the_census_interval() {
    let poll_interval = Duration::from_secs(crate::DEFAULT_POLL_INTERVAL_SECS);

    assert!(
        PENDING_LOCAL_BACKUP_BUDGET * 10 <= poll_interval,
        "budget {PENDING_LOCAL_BACKUP_BUDGET:?} is more than a tenth of the {poll_interval:?} census interval"
    );
}

/// A `None` from the fetch reaches the caller as `None`.
///
/// The two tests above both hand the seam a `Some`, so neither can see the
/// `Ok` arm substituting a value of its own: `Ok(_) => Some(empty)` passes
/// both. That substitution is exactly the failure the field exists to
/// avoid: every failure arm inside the fetch produces `None` and all of
/// them pass through here, so an `Ok` arm that manufactured an empty
/// report would convert every one of them into "this disk is clean".
///
/// This pins the seam only. The arms themselves — connect failure, RPC
/// error, `Unimplemented` — have no test; reaching them needs a fake
/// sandbox-manager this crate has no harness for, so each is one
/// `return None` read by eye.
#[tokio::test(start_paused = true)]
async fn a_none_from_the_fetch_is_not_turned_into_an_empty_report() {
    let report = bounded_pending_local_backups(async { None }).await;

    assert_eq!(report, None);
}

/// The budget has to outlast several of `connect()`'s dial attempts.
///
/// [`PENDING_LOCAL_BACKUP_BUDGET`]'s doc says two seconds "still covers
/// several of `connect()`'s retry attempts", which is a claim about
/// another crate's constant rather than about anything in this file — so
/// pin it against that constant instead of restating it. Without a floor,
/// `Duration::from_millis(1)` satisfies every other test here while
/// guaranteeing no real dial ever completes.
///
/// What this sums is the backoff *between* attempts, not three completed
/// dials: it counts neither the policy's jitter nor the dial itself, so
/// it is a lower bound on the time three retries occupy. The headroom is
/// wide enough that the floor holds anyway.
#[test]
fn the_budget_outlasts_several_connect_retry_attempts() {
    let policy = pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY;
    let mut delay = policy.initial_delay;
    let mut backoff = Duration::ZERO;
    for _ in 0..3 {
        backoff += delay;
        delay = delay
            .mul_f64(policy.backoff_multiplier)
            .min(policy.max_delay);
    }

    assert!(
        PENDING_LOCAL_BACKUP_BUDGET > backoff,
        "budget {PENDING_LOCAL_BACKUP_BUDGET:?} does not cover the {backoff:?} of backoff \
         before a fourth dial attempt"
    );
}

/// What a publish attempt on a real tonic channel ran into.
enum PublishTarget {
    /// A local port nothing listens on.
    ClosedPort,
    /// A ClusterApi server that answers every call with this status.
    Answering(tonic::Code, &'static str),
    /// A ClusterApi server whose connection is cut once the call reaches it,
    /// before it answers or after it sent its response headers.
    CutMidCall { after_headers: bool },
}

/// A ClusterApi server that answers every call the way a tonic handler or
/// tower layer rejects one, or holds it, reporting that it arrived, and
/// sends response headers but never the rest of the response.
#[derive(Clone)]
enum ClusterApiAnswer {
    Status(tonic::Code, &'static str),
    Hold(std::sync::Arc<tokio::sync::Notify>),
}

impl tonic::server::NamedService for ClusterApiAnswer {
    const NAME: &'static str = "space.node.api.v1.ClusterApi";
}

/// A response body that never yields a frame.
struct EndlessBody;

impl http_body::Body for EndlessBody {
    type Data = bytes::Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Pending
    }
}

impl tower::Service<http::Request<tonic::body::Body>> for ClusterApiAnswer {
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: http::Request<tonic::body::Body>) -> Self::Future {
        std::future::ready(Ok(match self {
            Self::Status(code, message) => tonic::Status::new(*code, *message).into_http(),
            Self::Hold(reached) => {
                reached.notify_one();
                http::Response::builder()
                    .header("content-type", "application/grpc")
                    .body(tonic::body::Body::new(EndlessBody))
                    .expect("static response")
            }
        }))
    }
}

async fn serve_cluster_api(answer: ClusterApiAnswer) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the ClusterApi stand-in");
    let address = listener.local_addr().expect("ClusterApi stand-in address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(answer)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    address
}

/// When a relay cuts the connection of a call it carries.
enum Cut {
    /// Once the server has the call, before the client has any answer.
    OnArrival(std::sync::Arc<tokio::sync::Notify>),
    /// Once the client has the server's response headers.
    AfterResponseHeaders,
}

/// A TCP relay to `server` for one connection. It passes the server's HTTP/2
/// frames on one at a time, response headers only when the cut comes after
/// them, and, at `cut`, ends the client's side of the connection, as a peer
/// that went away mid-call would.
async fn relay_until_cut(server: std::net::SocketAddr, cut: Cut) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    const HEADERS_FRAME: u8 = 0x1;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the relay");
    let address = listener.local_addr().expect("relay address");
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.expect("accept the client");
        let upstream = tokio::net::TcpStream::connect(server)
            .await
            .expect("dial the ClusterApi stand-in");
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = upstream.into_split();
        let requests = tokio::spawn(async move {
            let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
        });
        let cut_after_headers = matches!(cut, Cut::AfterResponseHeaders);
        let responses = async {
            loop {
                let mut header = [0_u8; 9];
                from_server.read_exact(&mut header).await?;
                let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
                let mut payload = vec![0_u8; length as usize];
                from_server.read_exact(&mut payload).await?;
                let headers = header[3] == HEADERS_FRAME;
                // A cut on arrival leaves the client no answer at all, so the
                // response headers are dropped, not raced against the cut.
                if headers && !cut_after_headers {
                    continue;
                }
                to_client.write_all(&header).await?;
                to_client.write_all(&payload).await?;
                if headers {
                    return Ok::<_, std::io::Error>(());
                }
            }
        };
        let arrived = async {
            match &cut {
                Cut::OnArrival(reached) => reached.notified().await,
                Cut::AfterResponseHeaders => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = responses => {}
            () = arrived => {}
        }
        let _ = to_client.shutdown().await;
        let _ = requests.await;
    });
    address
}

/// The status a `PublishNodeState` call fails with on a channel built as
/// node-ctl builds its ClusterApi channel, with a stand-in bearer.
async fn publish_status_from(target: PublishTarget) -> tonic::Status {
    let address = match target {
        PublishTarget::ClosedPort => {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("reserve a local port");
            listener.local_addr().expect("reserved port")
        }
        PublishTarget::Answering(code, message) => {
            serve_cluster_api(ClusterApiAnswer::Status(code, message)).await
        }
        PublishTarget::CutMidCall { after_headers } => {
            let reached = std::sync::Arc::new(tokio::sync::Notify::new());
            let server = serve_cluster_api(ClusterApiAnswer::Hold(reached.clone())).await;
            let cut = if after_headers {
                Cut::AfterResponseHeaders
            } else {
                Cut::OnArrival(reached)
            };
            relay_until_cut(server, cut).await
        }
    };
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .tcp_nodelay(true)
        .connect_timeout(crate::CLUSTER_CONNECT_TIMEOUT)
        .timeout(crate::CLUSTER_RPC_TIMEOUT);
    let channel = pplx_space_common_grpc::connect_tcp_channel_lazy(endpoint, None)
        .expect("plaintext TCP endpoint");
    let channel =
        tonic::service::interceptor::InterceptedService::new(channel, |mut request: Request<()>| {
            request.metadata_mut().insert(
                "authorization",
                "Bearer stand-in".parse().expect("static metadata"),
            );
            Ok(request)
        });
    let mut client = pplx_space_node_api_client::proto::cluster_api_client::ClusterApiClient::new(
        pplx_space_common_grpc::trace_grpc_client_transport(channel),
    );
    client
        .publish_node_state(PublishNodeStateRequest::default())
        .await
        .expect_err("the publish fails")
}

fn source_chain(status: &tonic::Status) -> Vec<String> {
    let mut chain = Vec::new();
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        chain.push(format!("{error:?}"));
        source = error.source();
    }
    chain
}

/// The same classification on statuses a real tonic client produced. A
/// refused connect and the server's own `Unavailable` share a code, so only
/// who produced the status separates them.
#[tokio::test]
async fn publish_statuses_from_a_real_channel_retry_only_transport_failures() {
    let cases = [
        (PublishTarget::ClosedPort, Code::Unavailable, true),
        (
            PublishTarget::Answering(Code::Unavailable, "token validation is rate limited"),
            Code::Unavailable,
            false,
        ),
        (
            PublishTarget::Answering(
                Code::Internal,
                "commit node state publish: error communicating with database: \
                 Connection reset by peer (os error 104)",
            ),
            Code::Internal,
            false,
        ),
        (
            PublishTarget::Answering(Code::Unknown, "connection closed"),
            Code::Unknown,
            false,
        ),
        (
            PublishTarget::CutMidCall {
                after_headers: false,
            },
            Code::Unknown,
            true,
        ),
        (
            PublishTarget::CutMidCall {
                after_headers: true,
            },
            Code::Unknown,
            true,
        ),
    ];
    let mut misclassified = Vec::new();
    for (target, code, retried) in cases {
        let status = publish_status_from(target).await;
        let retry_soon = OutboundError::from_publish_status(&status).retry_soon();
        if (status.code(), retry_soon) != (code, retried) {
            misclassified.push(format!(
                "{status:?} (sources {:?}): expected {code:?}, retried={retried}",
                source_chain(&status)
            ));
        }
    }
    assert!(misclassified.is_empty(), "{misclassified:#?}");
}

#[test]
fn template_publication_prefers_each_name_s_legacy_build() {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::EnvironmentReference;
    let initial =
        || Some(pplx_space_execution_catalog::catalog::initial_environment_reference().to_string());
    let other = || Some(EnvironmentReference::new(Digest::sha256([2; 32])).to_string());
    // Each build carries the partition its row is in: another environment's
    // build is in that environment's partition, the rest in the legacy one.
    let listed = |name: &str, hash: u8, environment: Option<String>| {
        let cache_partition = if environment == other() {
            other()
        } else {
            Some(String::new())
        };
        pplx_space_template_mgr_client::proto::TemplateFullInfo {
            name: name.into(),
            content_hash: Some(Digest::blake3([hash; 32]).to_string()),
            execution: Some(pplx_space_execution_common::proto::ExecutionMetadata {
                environment,
                ..Default::default()
            }),
            cache_partition,
            ..Default::default()
        }
    };
    let published = |templates| {
        local_state::published_template_builds(templates)
            .into_iter()
            .map(|(name, template)| (name, (template.content_hash.unwrap(), template.execution)))
            .collect::<Vec<_>>()
    };
    let unbound = pplx_space_template_mgr_client::proto::TemplateFullInfo {
        execution: None,
        ..listed("unbound", 4, None)
    };

    assert_eq!(
        published(vec![
            // A twin listed either side of its legacy sibling loses.
            listed("twins", 1, other()),
            listed("twins", 1, initial()),
            listed("twins", 1, other()),
            // Only another environment's build: publish it.
            listed("bound", 3, other()),
            unbound.clone(),
            // The last listed legacy build wins, as before partitions.
            listed("latest", 5, None),
            listed("latest", 6, None),
            // An adopted build is bound to another environment but filed in
            // the legacy partition: it beats a twin listed after it.
            pplx_space_template_mgr_client::proto::TemplateFullInfo {
                cache_partition: Some(String::new()),
                ..listed("adopted", 7, other())
            },
            listed("adopted", 7, other()),
            // A template-manager without partitions names none: legacy.
            pplx_space_template_mgr_client::proto::TemplateFullInfo {
                cache_partition: None,
                ..listed("older", 8, other())
            },
            listed("older", 8, other()),
        ]),
        vec![
            (
                "adopted".into(),
                (
                    Digest::blake3([7; 32]).to_string(),
                    listed("", 0, other()).execution
                )
            ),
            (
                "bound".into(),
                (
                    Digest::blake3([3; 32]).to_string(),
                    listed("", 0, other()).execution
                )
            ),
            (
                "latest".into(),
                (
                    Digest::blake3([6; 32]).to_string(),
                    listed("", 0, None).execution
                )
            ),
            (
                "older".into(),
                (
                    Digest::blake3([8; 32]).to_string(),
                    listed("", 0, other()).execution
                )
            ),
            (
                "twins".into(),
                (
                    Digest::blake3([1; 32]).to_string(),
                    listed("", 0, initial()).execution
                )
            ),
            (
                "unbound".into(),
                (Digest::blake3([4; 32]).to_string(), None)
            ),
        ]
    );
}

/// A Sandbox Manager that cannot enforce a policy's forward rules answers
/// UNSUPPORTED; node-controller must not count that as applied.
#[test]
fn unsupported_apply_decision_is_not_applied() {
    let decision = network_policy::apply_decision_from_proto(5);
    assert_eq!(decision, NetworkPolicyApplyDecision::Unsupported);
    assert!(!network_policy::apply_decision_counts_as_applied(decision));
}

/// A pass asks each Manager whether it takes forward rules at most once, and
/// only when an item needs to know.
#[tokio::test]
async fn forward_rule_readers_ask_each_manager_once_per_pass() {
    use network_policy::{ForwardRuleReaders, Manager};
    let asked = std::sync::Mutex::new(Vec::new());
    let mut readers = ForwardRuleReaders::new(|manager| {
        asked.lock().unwrap().push(manager);
        std::future::ready(manager == Manager::Sandbox)
    });
    assert!(asked.lock().unwrap().is_empty(), "nothing asked up front");
    assert!(readers.accepts(Manager::Sandbox).await);
    assert!(readers.accepts(Manager::Sandbox).await);
    assert!(!readers.accepts(Manager::Template).await);
    assert!(!readers.accepts(Manager::Template).await);
    assert_eq!(
        *asked.lock().unwrap(),
        [Manager::Sandbox, Manager::Template]
    );
}

/// A held item is reported once when it becomes held, released when it is
/// delivered, and forgotten by a full pass that no longer sees it.
#[test]
fn held_forward_rule_items_report_once_and_clear() {
    use network_policy::HeldForwardRules;
    let mut held = HeldForwardRules::default();
    assert!(held.record("sandbox:a", true), "newly held");
    assert!(!held.record("sandbox:a", true), "still held");
    assert!(held.record("template:t", true));
    assert_eq!(held.len(), 2);

    assert!(!held.record("sandbox:a", false), "delivered");
    assert_eq!(held.len(), 1);
    assert!(held.record("sandbox:a", true), "held again after delivery");

    held.retain_seen(&BTreeSet::from(["sandbox:a".to_owned()]));
    assert_eq!(
        held.len(),
        1,
        "a full pass forgets the template it no longer saw"
    );
    assert!(
        held.record("template:t", true),
        "so it would be reported again"
    );
}

/// A pass opens a Manager connection once and keeps it. A failed connect is
/// kept too, so a Template Manager that is down costs a pass one connect
/// budget rather than one per template, and the sandboxes after the
/// templates still get their turn within the facet watchdog.
#[tokio::test(start_paused = true)]
async fn a_pass_connects_to_a_manager_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    let connects = AtomicUsize::new(0);
    let unavailable = || async {
        connects.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(10)).await;
        Err::<usize, _>("connect template-manager: unavailable".to_owned())
    };
    let started = tokio::time::Instant::now();
    let mut connection = network_policy::PassConnection::default();
    for _ in 0..20 {
        assert_eq!(
            connection.get(unavailable()).await.copied(),
            Err("connect template-manager: unavailable".to_owned())
        );
    }
    assert_eq!(connects.load(Ordering::SeqCst), 1, "one connect a pass");
    assert_eq!(started.elapsed(), Duration::from_secs(10));

    let connects = AtomicUsize::new(0);
    let opens = || async { Ok::<_, String>(connects.fetch_add(1, Ordering::SeqCst)) };
    let mut connection = network_policy::PassConnection::default();
    for _ in 0..3 {
        assert_eq!(connection.get(opens()).await.copied(), Ok(0), "reused");
    }
    assert_eq!(connects.load(Ordering::SeqCst), 1);
}

/// Stands in for this node's Managers: answers each template from
/// `templates` (`Apply` when absent) and each sandbox with `Apply`, records
/// what reached them, and has no local sandbox policies, so every sandbox is
/// sent unless its read fails (`unreadable`).
#[derive(Default)]
struct FakeManagers {
    templates: BTreeMap<String, Result<NetworkPolicyApplyDecision, String>>,
    /// The reference Template Manager answers each template with; empty when
    /// absent, as one that predates references answers.
    stored_template_refs: BTreeMap<String, String>,
    /// Templates Template Manager accepts but never answers.
    unanswered_templates: BTreeSet<String>,
    /// How long Template Manager takes to answer each template.
    template_delay: Duration,
    /// Sandboxes whose local policy can't be read, and why.
    unreadable: BTreeMap<SandboxId, String>,
    /// How long the local policy read takes.
    local_read_delay: Duration,
    /// The facet progress marker, and its last touch when the local read
    /// started.
    progress: Option<crate::FacetProgress>,
    progress_at_local_read: Option<tokio::time::Instant>,
    sandbox_decision: Option<NetworkPolicyApplyDecision>,
    /// Sandboxes Sandbox Manager refuses, and how.
    sandbox_refusals: BTreeMap<String, tonic::Status>,
    /// How long Sandbox Manager takes to refuse a sandbox.
    refusal_delay: Duration,
    /// Sandboxes Sandbox Manager accepts but never answers.
    unanswered_sandboxes: BTreeSet<String>,
    applied_templates: Vec<String>,
    /// The expected policy reference each template was sent with.
    expected_template_refs: Vec<(String, String)>,
    applied_sandboxes: Vec<(String, bool)>,
    /// The generation of the template default each sandbox was sent with.
    expected_template_generations: Vec<(String, Option<u64>)>,
    /// The expected policy reference each sandbox was sent with.
    expected_policy_refs: Vec<(String, String)>,
    /// The local policies Sandbox Manager reports.
    local_policies: BTreeMap<SandboxId, NetworkPolicyDetail>,
    /// Sandboxes sent an update to write only while they are orphaned.
    only_if_orphaned: Vec<String>,
}

impl network_policy::PolicyManagers for FakeManagers {
    async fn apply_template(
        &mut self,
        template: &str,
        _policy: ProtoNetworkPolicyV1,
        _generation: u64,
        expected_policy_ref: &str,
    ) -> Result<network_policy::TemplatePolicyAnswer, String> {
        self.applied_templates.push(template.to_owned());
        self.expected_template_refs
            .push((template.to_owned(), expected_policy_ref.to_owned()));
        if self.unanswered_templates.contains(template) {
            std::future::pending::<()>().await;
        }
        if !self.template_delay.is_zero() {
            tokio::time::sleep(self.template_delay).await;
        }
        let decision = self
            .templates
            .get(template)
            .cloned()
            .unwrap_or(Ok(NetworkPolicyApplyDecision::Apply))?;
        Ok(network_policy::TemplatePolicyAnswer {
            decision,
            stored_policy_ref: self
                .stored_template_refs
                .get(template)
                .cloned()
                .unwrap_or_default(),
        })
    }

    async fn local_sandbox_policies(
        &mut self,
        _sandboxes: &[SandboxNetworkPolicyState],
    ) -> Result<network_policy::LocalSandboxNetworkPolicies, String> {
        self.progress_at_local_read = self.progress.as_ref().map(|progress| progress.last());
        tokio::time::sleep(self.local_read_delay).await;
        Ok(network_policy::LocalSandboxNetworkPolicies {
            policies: self.local_policies.clone(),
            failed: self.unreadable.clone(),
            ..Default::default()
        })
    }

    async fn apply_sandbox(
        &mut self,
        sandbox_id: &str,
        _policy: Option<ProtoNetworkPolicyV1>,
        inherit_template: bool,
        expected_template_default: Option<&network_policy::AppliedTemplateDefault>,
        _generation: u64,
        expected_policy_ref: &str,
        only_if_orphaned: bool,
    ) -> Result<NetworkPolicyApplyDecision, tonic::Status> {
        self.applied_sandboxes
            .push((sandbox_id.to_owned(), inherit_template));
        if only_if_orphaned {
            self.only_if_orphaned.push(sandbox_id.to_owned());
        }
        self.expected_policy_refs
            .push((sandbox_id.to_owned(), expected_policy_ref.to_owned()));
        self.expected_template_generations.push((
            sandbox_id.to_owned(),
            expected_template_default.map(|default| default.generation),
        ));
        if self.unanswered_sandboxes.contains(sandbox_id) {
            std::future::pending::<()>().await;
        }
        if let Some(status) = self.sandbox_refusals.get(sandbox_id) {
            tokio::time::sleep(self.refusal_delay).await;
            return Err(status.clone());
        }
        Ok(self
            .sandbox_decision
            .unwrap_or(NetworkPolicyApplyDecision::Apply))
    }
}

/// Templates with forward rules that the node's Managers don't accept are
/// held: the pass still succeeds, nothing is sent, the Managers are asked
/// once, and each held template is an item error, so the cluster retries its
/// queued work instead of counting it delivered.
#[tokio::test]
async fn rule_bearing_templates_are_held_without_failing_the_pass() {
    use network_policy::{ForwardRuleReaders, Manager};
    let rule_policy = || ProtoNetworkPolicyV1 {
        egress_forward_rules: vec![pplx_space_net_common::proto::EgressForwardRuleV1::default()],
        ..ProtoNetworkPolicyV1::default()
    };
    let template = |name: &str| pplx_space_node_api_client::proto::TemplateNetworkPolicyState {
        template: name.to_owned(),
        policy: Some(rule_policy()),
        generation: 3,
        expected_policy_ref: String::new(),
    };
    let asked = std::sync::Mutex::new(Vec::new());
    let mut readers = ForwardRuleReaders::new(|manager| {
        asked.lock().unwrap().push(manager);
        std::future::ready(false)
    });
    let mut stats = ReconcileStats::default();
    let mut pass = network_policy::PassRecord::default();
    let mut element_errors = BTreeMap::new();
    let mut managers = FakeManagers::default();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![template("held-template-a"), template("held-template-b")],
            sandboxes: Vec::new(),
        },
        &mut stats,
        "node-1",
        &mut managers,
        &mut readers,
        &mut pass,
        &mut element_errors,
    )
    .await
    .expect("a held item doesn't fail the pass");
    assert_eq!(
        element_errors.keys().collect::<Vec<_>>(),
        ["template:held-template-a", "template:held-template-b"]
    );

    assert_eq!(*asked.lock().unwrap(), [Manager::Template]);
    assert!(network_policy::forward_rules_held(
        "template:held-template-a"
    ));
    assert!(network_policy::forward_rules_held(
        "template:held-template-b"
    ));
    assert_eq!(stats.templates_applied, 0);
    assert!(managers.applied_templates.is_empty(), "nothing was sent");
}

/// A template default that doesn't reach Template Manager this pass holds
/// back only the sandboxes inheriting it, each an item error for the cluster
/// to retry, while an override goes ahead: Template Manager fails, answers
/// with a conflicting policy at the same generation or no decision, or the
/// internal API leaves the template out.
#[tokio::test]
async fn a_template_default_that_does_not_apply_holds_back_only_its_inheritors() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let sandbox = |template: &str, source: NetworkPolicySource| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: source as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: template.to_owned(),
        expected_policy_ref: String::new(),
    };
    let cases = [
        ("applied", Some(Ok(NetworkPolicyApplyDecision::Apply)), true),
        ("skipped", Some(Ok(NetworkPolicyApplyDecision::Skip)), true),
        (
            "write-fails",
            Some(Err("template-manager unavailable".to_owned())),
            false,
        ),
        (
            "conflicts",
            Some(Ok(NetworkPolicyApplyDecision::Conflict)),
            false,
        ),
        (
            "undecided",
            Some(Ok(NetworkPolicyApplyDecision::Unspecified)),
            false,
        ),
        ("missing", None, false),
    ];
    for (case, answer, inherits) in cases {
        let template = format!("default-{case}");
        let inheritor = sandbox(&template, NetworkPolicySource::Template);
        let override_ = sandbox(&template, NetworkPolicySource::Override);
        let mut managers = FakeManagers::default();
        let mut templates = Vec::new();
        if let Some(answer) = answer {
            managers.templates.insert(template.clone(), answer);
            templates.push(TemplateNetworkPolicyState {
                template: template.clone(),
                policy: Some(ProtoNetworkPolicyV1::default()),
                generation: 2,
                expected_policy_ref: String::new(),
            });
        }
        let mut element_errors = BTreeMap::new();
        network_policy::apply_network_policy_state(
            GetNodeNetworkPolicyStateResponse {
                templates,
                sandboxes: vec![inheritor.clone(), override_.clone()],
            },
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut network_policy::PassRecord::default(),
            &mut element_errors,
        )
        .await
        .expect("a template default that doesn't apply doesn't fail the pass");

        let mut sent = vec![(override_.sandbox_id, false)];
        let inheritor_item = format!("sandbox:{}", inheritor.sandbox_id);
        if inherits {
            sent.insert(0, (inheritor.sandbox_id, true));
        }
        assert_eq!(managers.applied_sandboxes, sent, "{case}");
        assert_eq!(
            element_errors.contains_key(&inheritor_item),
            !inherits,
            "{case}: {element_errors:?}"
        );
        assert!(
            !network_policy::forward_rules_held(&inheritor_item),
            "{case}: not held for forward rules"
        );
    }
}

/// A pass applies a template's default once, in the first batch that needs
/// it. An inheritor in a later batch whose default differs, because the
/// template changed between batches, waits for the next pass instead of
/// taking the default this node holds.
#[tokio::test]
async fn an_inheritor_waits_when_its_template_changed_between_batches() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let inheritor = |action| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(test_network_policy(action)),
        generation: 2,
        template: "edited".to_owned(),
        expected_policy_ref: String::new(),
    };
    let before = inheritor(EgressDefaultAction::Allow);
    let after = inheritor(EgressDefaultAction::Deny);
    let mut managers = FakeManagers::default();
    let mut pass = network_policy::PassRecord::default();
    let mut element_errors = BTreeMap::new();
    let batches = [
        GetNodeNetworkPolicyStateResponse {
            templates: vec![TemplateNetworkPolicyState {
                template: "edited".to_owned(),
                policy: Some(test_network_policy(EgressDefaultAction::Allow)),
                generation: 2,
                expected_policy_ref: String::new(),
            }],
            sandboxes: vec![before.clone()],
        },
        GetNodeNetworkPolicyStateResponse {
            templates: Vec::new(),
            sandboxes: vec![after.clone()],
        },
    ];
    for batch in batches {
        network_policy::apply_network_policy_state(
            batch,
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut pass,
            &mut element_errors,
        )
        .await
        .expect("a changed template doesn't fail the pass");
    }

    assert_eq!(managers.applied_sandboxes, [(before.sandbox_id, true)]);
    assert_eq!(
        element_errors.keys().collect::<Vec<_>>(),
        [&format!("sandbox:{}", after.sandbox_id)]
    );
}

/// A sandbox whose local policy can't be read, such as an inheritor whose
/// default Sandbox Manager can't fetch, is an item error for the cluster to
/// retry, and the rest of its batch still goes out.
#[tokio::test]
async fn an_unreadable_sandbox_policy_does_not_hold_back_its_batch() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let sandbox = |source: NetworkPolicySource| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: source as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "cold".to_owned(),
        expected_policy_ref: String::new(),
    };
    let inheritor = sandbox(NetworkPolicySource::Template);
    let override_ = sandbox(NetworkPolicySource::Override);
    let mut managers = FakeManagers::default();
    managers.unreadable.insert(
        inheritor.sandbox_id.parse().unwrap(),
        "template policy wait timed out".to_owned(),
    );
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![TemplateNetworkPolicyState {
                template: "cold".to_owned(),
                policy: Some(ProtoNetworkPolicyV1::default()),
                generation: 2,
                expected_policy_ref: String::new(),
            }],
            sandboxes: vec![inheritor.clone(), override_.clone()],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("an unreadable sandbox doesn't fail the pass");

    assert_eq!(managers.applied_sandboxes, [(override_.sandbox_id, false)]);
    let item = format!("sandbox:{}", inheritor.sandbox_id);
    assert_eq!(element_errors.keys().collect::<Vec<_>>(), [&item]);
    assert!(element_errors[&item].contains("template policy wait timed out"));
}

/// A Template Manager that stops answering costs a pass one timeout: the
/// template and its inheritors are item errors, later templates aren't sent,
/// and an unrelated override still reaches Sandbox Manager.
#[tokio::test(start_paused = true)]
async fn an_unanswered_template_does_not_hold_back_unrelated_sandboxes() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let template = |name: &str| TemplateNetworkPolicyState {
        template: name.to_owned(),
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        expected_policy_ref: String::new(),
    };
    let sandbox = |source: NetworkPolicySource| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: source as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "stuck".to_owned(),
        expected_policy_ref: String::new(),
    };
    let inheritor = sandbox(NetworkPolicySource::Template);
    let override_ = sandbox(NetworkPolicySource::Override);
    let mut managers = FakeManagers::default();
    managers.unanswered_templates.insert("stuck".to_owned());
    let mut element_errors = BTreeMap::new();
    let started = tokio::time::Instant::now();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![template("stuck"), template("next")],
            sandboxes: vec![inheritor.clone(), override_.clone()],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("an unanswered template doesn't fail the pass");

    assert_eq!(started.elapsed(), Duration::from_secs(5));
    assert_eq!(managers.applied_templates, ["stuck"]);
    assert_eq!(managers.applied_sandboxes, [(override_.sandbox_id, false)]);
    let inheritor_item = format!("sandbox:{}", inheritor.sandbox_id);
    assert_eq!(
        element_errors.keys().collect::<Vec<_>>(),
        [inheritor_item.as_str(), "template:next", "template:stuck"]
    );
}

/// A Template Manager that answers each template just inside its timeout
/// gets 30 seconds of the pass in total. The templates it didn't get to are
/// item errors, and an unrelated override still reaches Sandbox Manager well
/// inside the facet watchdog's 90 seconds.
#[tokio::test(start_paused = true)]
async fn slow_template_answers_leave_the_pass_time_for_sandboxes() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let names = (0..20).map(|i| format!("slow-{i}")).collect::<Vec<_>>();
    let override_ = SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Override as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: names[0].clone(),
        expected_policy_ref: String::new(),
    };
    let mut managers = FakeManagers {
        template_delay: Duration::from_millis(4_600),
        ..Default::default()
    };
    for name in &names {
        managers
            .templates
            .insert(name.clone(), Err("template-manager unavailable".to_owned()));
    }
    let mut element_errors = BTreeMap::new();
    let started = tokio::time::Instant::now();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: names
                .iter()
                .map(|name| TemplateNetworkPolicyState {
                    template: name.clone(),
                    policy: Some(ProtoNetworkPolicyV1::default()),
                    generation: 2,
                    expected_policy_ref: String::new(),
                })
                .collect(),
            sandboxes: vec![override_.clone()],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("slow templates don't fail the pass");

    // Six answers at 4.6 s, then the seventh is cut off at the 30 s mark.
    assert_eq!(started.elapsed(), Duration::from_secs(30));
    assert_eq!(managers.applied_templates, names[..7]);
    assert_eq!(managers.applied_sandboxes, [(override_.sandbox_id, false)]);
    assert_eq!(element_errors.len(), names.len());
    assert!(element_errors["template:slow-19"].contains("30s budget"));
}

/// The templates one pass's budget didn't reach are sent first in the next
/// pass, so a Template Manager that answers every template slowly still
/// gets to each of them.
#[tokio::test(start_paused = true)]
async fn templates_the_budget_cut_off_go_first_next_pass() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    async fn pass(
        managers: &mut FakeManagers,
        names: &[String],
        deferred_templates: Vec<String>,
    ) -> network_policy::PassRecord {
        let mut record = network_policy::PassRecord {
            deferred_templates,
            ..Default::default()
        };
        let response = GetNodeNetworkPolicyStateResponse {
            templates: names
                .iter()
                .map(|name| TemplateNetworkPolicyState {
                    template: name.clone(),
                    policy: Some(ProtoNetworkPolicyV1::default()),
                    generation: 2,
                    expected_policy_ref: String::new(),
                })
                .collect(),
            sandboxes: Vec::new(),
        };
        network_policy::apply_network_policy_state(
            response,
            &mut ReconcileStats::default(),
            "node-1",
            managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut record,
            &mut BTreeMap::new(),
        )
        .await
        .expect("slow templates don't fail the pass");
        record
    }
    let names = (0..9).map(|i| format!("t-{i}")).collect::<Vec<_>>();
    let mut managers = FakeManagers {
        template_delay: Duration::from_secs(4),
        ..Default::default()
    };

    // Seven answers at 4 s; the eighth is cut off at 30 s and the ninth isn't sent.
    let first = pass(&mut managers, &names, Vec::new()).await;
    assert_eq!(
        first.template_defaults.keys().collect::<Vec<_>>(),
        names[..7].iter().collect::<Vec<_>>()
    );
    let second = pass(&mut managers, &names, first.deferred_templates).await;
    assert!(second.template_defaults.contains_key("t-7"));
    assert!(second.template_defaults.contains_key("t-8"));
}

/// An inheriting sandbox goes to Sandbox Manager with the template default
/// this pass applied, so Sandbox Manager keeps the sandbox's override until
/// it serves that default. A sandbox Sandbox Manager refuses for that reason
/// is an item error, and so is every later inheritor of that template in the
/// pass, without asking again. The rest of the batch still goes out.
#[tokio::test]
async fn an_inheritor_is_sent_with_the_default_this_pass_applied() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let sandbox = |source: NetworkPolicySource| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: source as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "cold".to_owned(),
        expected_policy_ref: String::new(),
    };
    let inheritor = sandbox(NetworkPolicySource::Template);
    let waiting = sandbox(NetworkPolicySource::Template);
    let later = sandbox(NetworkPolicySource::Template);
    let override_ = sandbox(NetworkPolicySource::Override);
    let mut managers = FakeManagers::default();
    managers.sandbox_refusals.insert(
        waiting.sandbox_id.clone(),
        pplx_space_sbx_mgr_client::template_policy_dependency_status(tonic::Status::unavailable(
            "template-manager has not reconciled the requested template policy generation; retry",
        )),
    );
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![TemplateNetworkPolicyState {
                template: "cold".to_owned(),
                policy: Some(ProtoNetworkPolicyV1::default()),
                generation: 7,
                expected_policy_ref: String::new(),
            }],
            sandboxes: vec![
                inheritor.clone(),
                waiting.clone(),
                later.clone(),
                override_.clone(),
            ],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("a sandbox waiting on its template's default doesn't fail the pass");

    assert_eq!(
        managers.expected_template_generations,
        [
            (inheritor.sandbox_id, Some(7)),
            (waiting.sandbox_id.clone(), Some(7)),
            (override_.sandbox_id, None),
        ]
    );
    let waiting = format!("sandbox:{}", waiting.sandbox_id);
    let later = format!("sandbox:{}", later.sandbox_id);
    assert_eq!(
        element_errors.keys().collect::<BTreeSet<_>>(),
        BTreeSet::from([&waiting, &later])
    );
    assert!(element_errors[&waiting].contains("has not reconciled"));
    assert!(element_errors[&later].contains("earlier in this pass"));
}

/// A reference naming template `base`'s default, whose digest repeats
/// `digit`: a cluster one at `generation`, or a local one without it.
fn template_ref(generation: Option<u64>, digit: char) -> String {
    template_ref_with_digest(generation, digit.to_string().repeat(64))
}

/// A [`template_ref`] naming `policy`.
fn template_ref_to(
    generation: Option<u64>,
    policy: &pplx_space_net_common::NetworkPolicyV1,
) -> String {
    template_ref_with_digest(
        generation,
        pplx_space_net_common::network_policy_hash(policy),
    )
}

fn template_ref_with_digest(generation: Option<u64>, digest: String) -> String {
    use pplx_space_net_common::{EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope};
    let scope = EffectiveNetworkPolicyRefScope::Template;
    match generation {
        Some(generation) => EffectiveNetworkPolicyRef::cluster(scope, "base", generation, digest),
        None => EffectiveNetworkPolicyRef::local(scope, "base", digest),
    }
    .unwrap()
    .to_string()
}

/// A sandbox of template `base` that the cluster gives `source`'s policy.
fn sandbox_of_base(source: NetworkPolicySource) -> SandboxNetworkPolicyState {
    SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: source as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "base".to_owned(),
        expected_policy_ref: String::new(),
    }
}

/// Runs a pass over template `base`, expected under `expected_ref`, and
/// `sandboxes`. Returns its item errors and how many templates it applied.
async fn pass_over_base(
    managers: &mut FakeManagers,
    expected_ref: &str,
    sandboxes: Vec<SandboxNetworkPolicyState>,
) -> (BTreeMap<String, String>, u64) {
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![
                pplx_space_node_api_client::proto::TemplateNetworkPolicyState {
                    template: "base".to_owned(),
                    policy: Some(ProtoNetworkPolicyV1::default()),
                    generation: 2,
                    expected_policy_ref: expected_ref.to_owned(),
                },
            ],
            sandboxes,
        },
        &mut stats,
        "node-1",
        managers,
        &mut network_policy::ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("another stored default doesn't fail the pass");
    (element_errors, stats.templates_applied)
}

/// Each template default goes to Template Manager with the reference the
/// cluster expects it to be stored under. An answer that names another stored
/// default, whatever its decision, is an item error. It holds back the
/// template's inheritors, while an override goes ahead, unless the stored
/// default has the expected content or is the template's own deny-all. An
/// answer without a reference, or a default the cluster sent without one, is
/// judged by its decision alone.
#[tokio::test]
async fn a_template_stored_under_another_reference_holds_back_inheritors_of_other_content() {
    use NetworkPolicyApplyDecision::{Apply, Conflict, Skip};
    let expected = template_ref(Some(2), 'a');
    let uppercase = template_ref(Some(2), 'a').replace(&"a".repeat(64), &"A".repeat(64));
    let newer = template_ref(Some(3), 'b');
    let local = template_ref(None, 'b');
    let newer_same_content = template_ref(Some(3), 'a');
    let local_same_content = template_ref(None, 'a');
    let another_owner = local_same_content.replace("base", "other");
    let deny_all = pplx_space_net_common::NetworkPolicyV1::deny_all();
    let mut deny_all_with_a_rule = deny_all.clone();
    deny_all_with_a_rule
        .egress
        .deny
        .push(pplx_space_net_common::EgressDestinationV1::Cidr(
            "203.0.113.0/24".parse().unwrap(),
        ));
    let local_deny_all = template_ref_to(None, &deny_all);
    let newer_deny_all = template_ref_to(Some(3), &deny_all);
    let another_owner_deny_all = local_deny_all.replace("base", "other");
    let local_deny_all_with_a_rule = template_ref_to(None, &deny_all_with_a_rule);
    let none = String::new();
    let conflict = "different policy at this generation";
    // The case, the expected reference, Template Manager's decision and
    // stored reference, the template's error, and whether inheritors wait.
    let cases = [
        ("matching", &expected, Apply, &expected, None, false),
        ("matching skip", &expected, Skip, &expected, None, false),
        (
            "matching in uppercase",
            &expected,
            Apply,
            &uppercase,
            None,
            false,
        ),
        (
            "differs",
            &expected,
            Apply,
            &newer,
            Some(newer.as_str()),
            true,
        ),
        ("newer", &expected, Skip, &newer, Some(newer.as_str()), true),
        ("local", &expected, Skip, &local, Some(local.as_str()), true),
        (
            "newer, same content",
            &expected,
            Skip,
            &newer_same_content,
            Some(newer_same_content.as_str()),
            false,
        ),
        (
            "local, same content",
            &expected,
            Skip,
            &local_same_content,
            Some(local_same_content.as_str()),
            false,
        ),
        (
            "same content of another template",
            &expected,
            Skip,
            &another_owner,
            Some(another_owner.as_str()),
            true,
        ),
        (
            "local deny-all",
            &expected,
            Skip,
            &local_deny_all,
            Some(local_deny_all.as_str()),
            false,
        ),
        (
            "newer deny-all",
            &expected,
            Skip,
            &newer_deny_all,
            Some(newer_deny_all.as_str()),
            false,
        ),
        (
            "deny-all of another template",
            &expected,
            Skip,
            &another_owner_deny_all,
            Some(another_owner_deny_all.as_str()),
            true,
        ),
        (
            "deny-all with a deny rule",
            &expected,
            Skip,
            &local_deny_all_with_a_rule,
            Some(local_deny_all_with_a_rule.as_str()),
            true,
        ),
        (
            "conflict, deny-all",
            &expected,
            Conflict,
            &local_deny_all,
            Some(conflict),
            true,
        ),
        (
            "conflict",
            &expected,
            Conflict,
            &newer,
            Some(conflict),
            true,
        ),
        (
            "conflict, same content",
            &expected,
            Conflict,
            &local_same_content,
            Some(conflict),
            true,
        ),
        ("no answer", &expected, Apply, &none, None, false),
        ("no answer, skip", &expected, Skip, &none, None, false),
        ("not expected", &none, Skip, &newer, None, false),
    ];
    for (case, expected_ref, decision, stored_ref, error, held) in cases {
        let inheritor = sandbox_of_base(NetworkPolicySource::Template);
        let override_ = sandbox_of_base(NetworkPolicySource::Override);
        let mut managers = FakeManagers::default();
        managers.templates.insert("base".to_owned(), Ok(decision));
        managers
            .stored_template_refs
            .insert("base".to_owned(), stored_ref.clone());
        let (element_errors, templates_applied) = pass_over_base(
            &mut managers,
            expected_ref,
            vec![inheritor.clone(), override_.clone()],
        )
        .await;

        assert_eq!(
            managers.expected_template_refs,
            [("base".to_owned(), expected_ref.clone())],
            "{case}"
        );
        let mut sent = vec![(override_.sandbox_id, false)];
        let mut errors = Vec::new();
        if held {
            errors.push(format!("sandbox:{}", inheritor.sandbox_id));
        } else {
            sent.insert(0, (inheritor.sandbox_id, true));
        }
        if let Some(error) = error {
            errors.push("template:base".to_owned());
            assert!(
                element_errors["template:base"].contains(error),
                "{case}: {element_errors:?}"
            );
        }
        assert_eq!(managers.applied_sandboxes, sent, "{case}");
        assert_eq!(
            element_errors.into_keys().collect::<Vec<_>>(),
            errors,
            "{case}"
        );
        assert_eq!(
            templates_applied,
            u64::from(error.is_none() && decision == Apply),
            "{case}"
        );
    }
}

/// The cluster clears a sandbox's override while the node keeps a locally set
/// default for its template. With the expected content or deny-all, the clear
/// is sent with its reference each pass, and the template stays an item
/// error. With other content, the clear is held each pass, and the sandbox
/// keeps its override.
#[tokio::test]
async fn a_cleared_override_is_sent_over_a_local_default_with_the_expected_content_or_deny_all() {
    let expected = template_ref(Some(2), 'a');
    let deny_all = pplx_space_net_common::NetworkPolicyV1::deny_all();
    for (case, stored, sent) in [
        ("same content", template_ref(None, 'a'), true),
        ("other content", template_ref(None, 'b'), false),
        ("deny-all", template_ref_to(None, &deny_all), true),
    ] {
        let mut cleared = sandbox_of_base(NetworkPolicySource::Template);
        cleared.expected_policy_ref.clone_from(&expected);
        let sandbox_id: SandboxId = cleared.sandbox_id.parse().unwrap();
        let mut managers = FakeManagers::default();
        managers
            .templates
            .insert("base".to_owned(), Ok(NetworkPolicyApplyDecision::Skip));
        managers
            .stored_template_refs
            .insert("base".to_owned(), stored.clone());
        managers.local_policies.insert(
            sandbox_id,
            NetworkPolicyDetail {
                sandbox_id: cleared.sandbox_id.clone(),
                effective_policy: Some(ProtoNetworkPolicyV1::default()),
                effective_generation: 1,
                applied_generation: 1,
                applied_source: NetworkPolicySource::Override as i32,
                authority: PolicyAuthority::Cluster.as_proto_i32(),
                ..Default::default()
            },
        );
        for pass in 1..=2 {
            managers.applied_sandboxes.clear();
            managers.expected_template_generations.clear();
            managers.expected_policy_refs.clear();
            let (element_errors, _) =
                pass_over_base(&mut managers, &expected, vec![cleared.clone()]).await;

            assert!(
                element_errors["template:base"].contains(&stored),
                "{case}, pass {pass}: {element_errors:?}"
            );
            let (clears, defaults, references) = if sent {
                (
                    vec![(cleared.sandbox_id.clone(), true)],
                    vec![(cleared.sandbox_id.clone(), Some(2))],
                    vec![(cleared.sandbox_id.clone(), expected.clone())],
                )
            } else {
                (Vec::new(), Vec::new(), Vec::new())
            };
            assert_eq!(managers.applied_sandboxes, clears, "{case}, pass {pass}");
            assert_eq!(
                managers.expected_template_generations, defaults,
                "{case}, pass {pass}"
            );
            assert_eq!(
                managers.expected_policy_refs, references,
                "{case}, pass {pass}"
            );
            assert_eq!(
                element_errors.contains_key(&format!("sandbox:{}", cleared.sandbox_id)),
                !sent,
                "{case}, pass {pass}"
            );
        }
    }
}

/// The reference goes into the update Template Manager checks, and the one
/// it answers with is the one compared.
#[test]
fn a_template_update_carries_the_expected_reference_and_reads_the_stored_one() {
    let request = network_policy::template_policy_request(
        "base",
        ProtoNetworkPolicyV1::default(),
        2,
        "expected",
    );
    assert_eq!(request.expected_policy_ref, "expected");
    assert_eq!(request.network_policy_generation, 2);

    let answer = network_policy::TemplatePolicyAnswer::from(
        pplx_space_template_mgr_client::proto::UpdateTemplateSettingsResponse {
            network_policy_apply_decision: NetworkPolicyApplyDecision::Skip as i32,
            network_policy_ref: "stored".to_owned(),
        },
    );
    assert_eq!(answer.decision, NetworkPolicyApplyDecision::Skip);
    assert_eq!(answer.stored_policy_ref, "stored");
}

/// Each sandbox goes to Sandbox Manager with the reference the cluster
/// expects it to install. A policy that doesn't match its reference is an
/// item error for the cluster to retry, not a failure of the node's pass.
#[tokio::test]
async fn a_sandbox_is_sent_with_its_expected_reference_and_a_mismatch_is_an_item_error() {
    use network_policy::ForwardRuleReaders;
    let sandbox = |reference: &str| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Override as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "base".to_owned(),
        expected_policy_ref: reference.to_owned(),
    };
    let matching = sandbox("cluster:sandbox:a:generation:2:sha256:matching");
    let mismatched = sandbox("cluster:sandbox:b:generation:2:sha256:mismatched");
    let unguarded = sandbox("");
    let mut managers = FakeManagers::default();
    managers.sandbox_refusals.insert(
        mismatched.sandbox_id.clone(),
        pplx_space_sbx_mgr_client::policy_ref_mismatch_status(tonic::Status::failed_precondition(
            "network policy doesn't match its expected_policy_ref",
        )),
    );
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: Vec::new(),
            sandboxes: vec![matching.clone(), mismatched.clone(), unguarded.clone()],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("a reference mismatch doesn't fail the pass");

    assert_eq!(
        managers.expected_policy_refs,
        [
            (matching.sandbox_id, matching.expected_policy_ref),
            (
                mismatched.sandbox_id.clone(),
                mismatched.expected_policy_ref
            ),
            (unguarded.sandbox_id, String::new()),
        ]
    );
    assert_eq!(
        element_errors.keys().collect::<Vec<_>>(),
        [&format!("sandbox:{}", mismatched.sandbox_id)]
    );
}

/// Sandbox Manager's refusal of an update without an expected reference over
/// stored forward rules is an item error for that sandbox, not a failure of
/// the node's pass: the rest of the batch still goes.
#[tokio::test]
async fn an_unguarded_forward_rules_refusal_is_an_item_error() {
    use network_policy::ForwardRuleReaders;
    let sandbox = || SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Override as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "base".to_owned(),
        expected_policy_ref: String::new(),
    };
    let refused = sandbox();
    let after = sandbox();
    let mut managers = FakeManagers::default();
    managers.sandbox_refusals.insert(
        refused.sandbox_id.clone(),
        pplx_space_sbx_mgr_client::unguarded_forward_rules_refusal_status(
            tonic::Status::failed_precondition(
                "a network policy change involving forward rules needs an expected policy reference",
            ),
        ),
    );
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: Vec::new(),
            sandboxes: vec![refused.clone(), after.clone()],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("the refusal doesn't fail the pass");

    assert_eq!(
        managers
            .expected_policy_refs
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>(),
        [refused.sandbox_id.clone(), after.sandbox_id]
    );
    assert_eq!(
        element_errors.keys().collect::<Vec<_>>(),
        [&format!("sandbox:{}", refused.sandbox_id)]
    );
}

/// An inheritor without a template identity has no default to be checked
/// against, so it is never sent: it keeps its override and is an item error,
/// and the rest of the batch still goes.
#[tokio::test]
async fn an_inheritor_without_a_template_keeps_its_override() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let sandbox = |template: &str| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: template.to_owned(),
        expected_policy_ref: String::new(),
    };
    let unnamed = sandbox("");
    let sibling = sandbox("cold");
    let mut managers = FakeManagers::default();
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![TemplateNetworkPolicyState {
                template: "cold".to_owned(),
                policy: Some(ProtoNetworkPolicyV1::default()),
                generation: 7,
                expected_policy_ref: String::new(),
            }],
            sandboxes: vec![unnamed.clone(), sibling.clone()],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("an inheritor without a template doesn't fail the pass");

    assert_eq!(
        managers.expected_template_generations,
        [(sibling.sandbox_id, Some(7))]
    );
    assert_eq!(
        element_errors.keys().collect::<Vec<_>>(),
        [&format!("sandbox:{}", unnamed.sandbox_id)]
    );
}

/// With the switch on, an orphaned sandbox whose record names no template has
/// its override cleared, without a template default: an orphan inherits
/// deny-all, whatever its template. Off, or for a sandbox Sandbox Manager
/// doesn't report orphaned, the sandbox keeps its override and is an item
/// error.
#[tokio::test]
async fn an_orphan_whose_record_names_no_template_is_cleared_only_when_switched_on() {
    use network_policy::ForwardRuleReaders;
    let unnamed = || SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: String::new(),
        expected_policy_ref: String::new(),
    };
    let orphan = unnamed();
    let named_locally = unnamed();
    // Each holds a cluster override.
    let local = |sandbox: &SandboxNetworkPolicyState, orphaned| {
        let mut detail = local_sandbox_policy(
            NetworkPolicySource::Override,
            false,
            ProtoNetworkPolicyV1::default(),
            1,
        );
        detail.sandbox_id.clone_from(&sandbox.sandbox_id);
        detail.orphaned = orphaned;
        (sandbox.sandbox_id.parse::<SandboxId>().unwrap(), detail)
    };
    for clears in [false, true] {
        let mut managers = FakeManagers {
            local_policies: BTreeMap::from([local(&orphan, true), local(&named_locally, false)]),
            ..FakeManagers::default()
        };
        let mut pass = network_policy::PassRecord {
            clears_orphaned_overrides: clears,
            ..network_policy::PassRecord::default()
        };
        let mut element_errors = BTreeMap::new();
        network_policy::apply_network_policy_state(
            GetNodeNetworkPolicyStateResponse {
                templates: Vec::new(),
                sandboxes: vec![orphan.clone(), named_locally.clone()],
            },
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut pass,
            &mut element_errors,
        )
        .await
        .expect("an inheritor without a template doesn't fail the pass");

        let mut held = vec![format!("sandbox:{}", named_locally.sandbox_id)];
        if clears {
            assert_eq!(
                managers.applied_sandboxes,
                [(orphan.sandbox_id.clone(), true)]
            );
            assert_eq!(
                managers.expected_template_generations,
                [(orphan.sandbox_id.clone(), None)]
            );
            // Written only if the sandbox is still orphaned then.
            assert_eq!(
                managers.only_if_orphaned,
                std::slice::from_ref(&orphan.sandbox_id)
            );
        } else {
            assert!(managers.applied_sandboxes.is_empty());
            held.push(format!("sandbox:{}", orphan.sandbox_id));
        }
        held.sort();
        assert_eq!(element_errors.into_keys().collect::<Vec<_>>(), held);
    }
}

/// An orphan deleted after the pass read it is answered NOT_FOUND. That
/// fails only its own item: the sandboxes after it are still sent.
#[tokio::test]
async fn a_deleted_orphans_clear_fails_only_its_item() {
    use network_policy::ForwardRuleReaders;
    let orphan = SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: String::new(),
        expected_policy_ref: String::new(),
    };
    let after = SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Override as i32,
        template: "seed".to_owned(),
        ..orphan.clone()
    };
    let mut local = local_sandbox_policy(
        NetworkPolicySource::Override,
        false,
        ProtoNetworkPolicyV1::default(),
        1,
    );
    local.sandbox_id.clone_from(&orphan.sandbox_id);
    local.orphaned = true;
    let mut managers = FakeManagers {
        local_policies: BTreeMap::from([(orphan.sandbox_id.parse::<SandboxId>().unwrap(), local)]),
        sandbox_refusals: BTreeMap::from([(
            orphan.sandbox_id.clone(),
            tonic::Status::not_found("sandbox not found"),
        )]),
        ..FakeManagers::default()
    };
    let mut pass = network_policy::PassRecord {
        clears_orphaned_overrides: true,
        ..network_policy::PassRecord::default()
    };
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: Vec::new(),
            sandboxes: vec![orphan.clone(), after.clone()],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut pass,
        &mut element_errors,
    )
    .await
    .expect("a deleted orphan doesn't fail the pass");

    assert_eq!(
        managers.applied_sandboxes,
        [
            (orphan.sandbox_id.clone(), true),
            (after.sandbox_id.clone(), false)
        ]
    );
    assert_eq!(
        element_errors.into_keys().collect::<Vec<_>>(),
        [format!("sandbox:{}", orphan.sandbox_id)]
    );
}

/// An orphan whose record names no template and that holds no cluster
/// override already has the policy the cluster gives it: Sandbox Manager
/// reports deny-all under local authority. A local override that differs
/// still needs the send, which Sandbox Manager skips: local authority keeps it.
#[test]
fn an_orphan_without_a_cluster_override_needs_no_clear() {
    let desired = SandboxNetworkPolicyState {
        sandbox_id: TEST_SANDBOX_ID.to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: String::new(),
        expected_policy_ref: String::new(),
    };
    // Sandbox Manager records the gateway's deny-all as its own policy.
    let mut local = local_sandbox_policy(
        NetworkPolicySource::Override,
        false,
        ProtoNetworkPolicyV1::default(),
        0,
    );
    local.authority = PolicyAuthority::Local.as_proto_i32();
    local.orphaned = true;
    assert!(!network_policy::sandbox_policy_needs_apply(
        &desired,
        Some(&local)
    ));

    // A local override other than deny-all isn't the cluster's policy.
    local.effective_policy = Some(test_network_policy(EgressDefaultAction::Allow));
    assert!(network_policy::sandbox_policy_needs_apply(
        &desired,
        Some(&local)
    ));
    local.effective_policy = desired.policy.clone();
    // Nor is a deny-all the gateway hasn't applied yet: it still holds the
    // cleared override's generation.
    local.applied_generation = 3;
    assert!(network_policy::sandbox_policy_needs_apply(
        &desired,
        Some(&local)
    ));
    local.applied_generation = local.effective_generation;
    // Nor is one a replacement gateway hasn't applied: Sandbox Manager resets
    // the applied record to generation 0 with no source.
    local.applied_source = NetworkPolicySource::Unspecified as i32;
    assert!(network_policy::sandbox_policy_needs_apply(
        &desired,
        Some(&local)
    ));
    local.applied_source = NetworkPolicySource::Override as i32;

    local.authority = PolicyAuthority::Cluster.as_proto_i32();
    assert!(network_policy::sandbox_policy_needs_apply(
        &desired,
        Some(&local)
    ));
    // Nor does a sandbox Sandbox Manager doesn't report orphaned skip it.
    local.authority = PolicyAuthority::Local.as_proto_i32();
    local.orphaned = false;
    assert!(network_policy::sandbox_policy_needs_apply(
        &desired,
        Some(&local)
    ));
}

/// A sandbox whose own wait for its template's default timed out, or whose
/// row changed while its update waited, doesn't hold back the template's
/// other inheritors: neither says the template's default can't be served.
/// They are still sent this pass, and only the refused one is an item error.
#[tokio::test]
async fn a_wait_timeout_leaves_the_templates_other_inheritors_their_turn() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let inheritor = || SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "cold".to_owned(),
        expected_policy_ref: String::new(),
    };
    for refusal in [
        tonic::Status::deadline_exceeded("template policy wait timed out"),
        tonic::Status::aborted("the sandbox changed while the update waited; send it again"),
    ] {
        let code = refusal.code();
        let waiting = inheritor();
        let later = inheritor();
        let mut managers = FakeManagers::default();
        managers.sandbox_refusals.insert(
            waiting.sandbox_id.clone(),
            pplx_space_sbx_mgr_client::template_policy_dependency_status(refusal),
        );
        let mut element_errors = BTreeMap::new();
        network_policy::apply_network_policy_state(
            GetNodeNetworkPolicyStateResponse {
                templates: vec![TemplateNetworkPolicyState {
                    template: "cold".to_owned(),
                    policy: Some(ProtoNetworkPolicyV1::default()),
                    generation: 7,
                    expected_policy_ref: String::new(),
                }],
                sandboxes: vec![waiting.clone(), later.clone()],
            },
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut network_policy::PassRecord::default(),
            &mut element_errors,
        )
        .await
        .expect("a sandbox-only refusal doesn't fail the pass");

        assert!(
            managers
                .applied_sandboxes
                .iter()
                .any(|(sandbox_id, _)| *sandbox_id == later.sandbox_id),
            "{code:?}"
        );
        assert_eq!(
            element_errors.keys().collect::<Vec<_>>(),
            [&format!("sandbox:{}", waiting.sandbox_id)],
            "{code:?}"
        );
    }
}

/// Templates deferred again wait behind the ones already waiting, so a
/// backlog longer than two budgets still reaches every template, and a
/// sandbox inheriting the last one is delivered.
#[tokio::test(start_paused = true)]
async fn a_deferred_backlog_is_served_oldest_first() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let names = (0..15).map(|i| format!("t-{i}")).collect::<Vec<_>>();
    let inheritor = SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "t-14".to_owned(),
        expected_policy_ref: String::new(),
    };
    let mut managers = FakeManagers {
        template_delay: Duration::from_secs(4),
        ..Default::default()
    };
    let mut deferred_templates = Default::default();
    for _ in 0..3 {
        let mut record = network_policy::PassRecord {
            deferred_templates,
            ..Default::default()
        };
        network_policy::apply_network_policy_state(
            GetNodeNetworkPolicyStateResponse {
                templates: names
                    .iter()
                    .map(|name| TemplateNetworkPolicyState {
                        template: name.clone(),
                        policy: Some(ProtoNetworkPolicyV1::default()),
                        generation: 2,
                        expected_policy_ref: String::new(),
                    })
                    .collect(),
                sandboxes: vec![inheritor.clone()],
            },
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut record,
            &mut BTreeMap::new(),
        )
        .await
        .unwrap();
        deferred_templates = record.deferred_templates;
    }
    assert!(
        managers
            .applied_sandboxes
            .iter()
            .any(|(sandbox_id, _)| *sandbox_id == inheritor.sandbox_id),
        "the inheritor of the last template is delivered by the third pass"
    );
}

/// A template only an inheriting sandbox names is fetched with that
/// sandbox's batch. When the budget runs out before it, the next pass puts
/// the sandbox in its first batch, so the template comes with the first
/// response and goes ahead of the templates the node lists.
#[tokio::test(start_paused = true)]
async fn an_inheritor_whose_template_was_deferred_goes_in_the_first_batch() {
    use network_policy::{ForwardRuleReaders, add_inherited_templates};
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let state = |name: &str| TemplateNetworkPolicyState {
        template: name.to_owned(),
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        expected_policy_ref: String::new(),
    };
    let fetch =
        |names: Vec<String>| std::future::ready(Ok(names.iter().map(|name| state(name)).collect()));
    let listed = (0..8).map(|i| format!("t-{i}")).collect::<Vec<_>>();
    let inheritor_id = SandboxId::new();
    let inheritor = SandboxNetworkPolicyState {
        sandbox_id: inheritor_id.to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "late".to_owned(),
        expected_policy_ref: String::new(),
    };
    let mut managers = FakeManagers {
        template_delay: Duration::from_secs(4),
        ..Default::default()
    };
    let mut readers = ForwardRuleReaders::new(|_| std::future::ready(true));

    // First pass: the listed templates use the budget in the first batch, so
    // the template the second batch's inheritor names isn't sent.
    let mut first = network_policy::PassRecord::default();
    let mut asked: BTreeSet<String> = listed.iter().cloned().collect();
    let batches = [
        GetNodeNetworkPolicyStateResponse {
            templates: listed.iter().map(|name| state(name)).collect(),
            sandboxes: Vec::new(),
        },
        GetNodeNetworkPolicyStateResponse {
            templates: Vec::new(),
            sandboxes: vec![inheritor.clone()],
        },
    ];
    for mut response in batches {
        add_inherited_templates(&mut response, &mut asked, &mut BTreeMap::new(), fetch).await;
        network_policy::apply_network_policy_state(
            response,
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut readers,
            &mut first,
            &mut BTreeMap::new(),
        )
        .await
        .unwrap();
    }
    assert!(first.deferred_templates.contains(&"late".to_owned()));
    assert!(first.deferred_inheritors.contains_key(&inheritor_id));

    // Next pass: the inheritor is in the first batch, and its template is
    // sent first.
    let mut sandbox_ids = vec![SandboxId::new().to_string(), inheritor.sandbox_id.clone()];
    network_policy::deferred_inheritors_first(
        &mut sandbox_ids,
        &first.deferred_inheritors,
        String::as_str,
    );
    let requests = network_policy::network_policy_state_requests(
        "node-1",
        None,
        listed.clone(),
        sandbox_ids,
        1,
    );
    assert_eq!(
        requests[0].sandbox_ids,
        std::slice::from_ref(&inheritor.sandbox_id)
    );
    let mut response = GetNodeNetworkPolicyStateResponse {
        templates: requests[0]
            .templates
            .iter()
            .map(|name| state(name))
            .collect(),
        sandboxes: vec![inheritor.clone()],
    };
    let mut asked: BTreeSet<String> = listed.iter().cloned().collect();
    add_inherited_templates(&mut response, &mut asked, &mut BTreeMap::new(), fetch).await;
    let mut second = network_policy::PassRecord {
        deferred_templates: first.deferred_templates.clone(),
        deferred_inheritors: first.deferred_inheritors.clone(),
        ..Default::default()
    };
    network_policy::apply_network_policy_state(
        response,
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut readers,
        &mut second,
        &mut BTreeMap::new(),
    )
    .await
    .unwrap();
    assert!(second.template_defaults.contains_key("late"));
    assert!(
        managers
            .applied_sandboxes
            .iter()
            .any(|(sandbox_id, _)| *sandbox_id == inheritor.sandbox_id)
    );
    assert!(second.deferred_inheritors.is_empty());
}

/// Sandbox Manager checks an inheriting sandbox against Template Manager's
/// stored default, and a slow lookup refuses it after its wait. Those waits
/// share one pass budget, so inheritors of many distinct templates can't keep
/// an unrelated override from Sandbox Manager.
#[tokio::test(start_paused = true)]
async fn slow_inheritance_checks_share_a_pass_budget() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let names = (0..20).map(|i| format!("slow-{i}")).collect::<Vec<_>>();
    let inheritors = names
        .iter()
        .map(|name| SandboxNetworkPolicyState {
            sandbox_id: SandboxId::new().to_string(),
            source: NetworkPolicySource::Template as i32,
            policy: Some(ProtoNetworkPolicyV1::default()),
            generation: 2,
            template: name.clone(),
            expected_policy_ref: String::new(),
        })
        .collect::<Vec<_>>();
    let override_ = SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Override as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: names[0].clone(),
        expected_policy_ref: String::new(),
    };
    let mut managers = FakeManagers {
        refusal_delay: Duration::from_secs(5),
        ..Default::default()
    };
    for inheritor in &inheritors {
        managers.sandbox_refusals.insert(
            inheritor.sandbox_id.clone(),
            pplx_space_sbx_mgr_client::template_policy_dependency_status(
                tonic::Status::deadline_exceeded("template policy wait timed out"),
            ),
        );
    }
    let mut sandboxes = inheritors.clone();
    sandboxes.push(override_.clone());
    let progress = crate::FacetProgress::new();
    let mut pass = network_policy::PassRecord {
        progress: Some(progress.clone()),
        ..Default::default()
    };
    let mut element_errors = BTreeMap::new();
    let started = tokio::time::Instant::now();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: names
                .iter()
                .map(|name| TemplateNetworkPolicyState {
                    template: name.clone(),
                    policy: Some(ProtoNetworkPolicyV1::default()),
                    generation: 2,
                    expected_policy_ref: String::new(),
                })
                .collect(),
            sandboxes,
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut pass,
        &mut element_errors,
    )
    .await
    .expect("slow inheritance checks don't fail the pass");

    // Four refusals at 5 s use the 20 s budget; the rest wait for the next
    // pass's first batch, and the override still goes out.
    assert_eq!(started.elapsed(), Duration::from_secs(20));
    assert!(
        managers
            .applied_sandboxes
            .iter()
            .any(|(sandbox_id, _)| *sandbox_id == override_.sandbox_id)
    );
    // They weren't sent, so the cluster gets them back without an attempt
    // counted against them, even if the pass is then ended early.
    let last = inheritors[19].sandbox_id.parse::<SandboxId>().unwrap();
    assert!(pass.deferred_inheritors.contains_key(&last));
    let last_item = format!("sandbox:{}", inheritors[19].sandbox_id);
    assert!(pass.unattempted.contains(&last_item));
    assert!(progress.handed_back().contains(&last_item));
    assert!(!element_errors.contains_key(&last_item));
}

/// The inheritance budget bounds the time spent, not only the checks started:
/// a check still running when it runs out is cut off. Its write may have
/// landed, so it counts as attempted and goes first next pass rather than
/// back unattempted, and the override after it still goes out.
#[tokio::test(start_paused = true)]
async fn an_inheritance_check_that_outlasts_the_budget_is_cut_off() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let inheritors = ["slow-0", "slow-1"]
        .map(|name| SandboxNetworkPolicyState {
            sandbox_id: SandboxId::new().to_string(),
            source: NetworkPolicySource::Template as i32,
            policy: Some(ProtoNetworkPolicyV1::default()),
            generation: 2,
            template: name.to_owned(),
            expected_policy_ref: String::new(),
        })
        .to_vec();
    let override_ = SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Override as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: "slow-0".to_owned(),
        expected_policy_ref: String::new(),
    };
    let mut managers = FakeManagers {
        refusal_delay: Duration::from_secs(30),
        ..Default::default()
    };
    for inheritor in &inheritors {
        managers.sandbox_refusals.insert(
            inheritor.sandbox_id.clone(),
            pplx_space_sbx_mgr_client::template_policy_dependency_status(
                tonic::Status::deadline_exceeded("template policy wait timed out"),
            ),
        );
    }
    let mut sandboxes = inheritors.clone();
    sandboxes.push(override_.clone());
    let mut pass = network_policy::PassRecord::default();
    let mut element_errors = BTreeMap::new();
    let started = tokio::time::Instant::now();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: ["slow-0", "slow-1"]
                .map(|name| TemplateNetworkPolicyState {
                    template: name.to_owned(),
                    policy: Some(ProtoNetworkPolicyV1::default()),
                    generation: 2,
                    expected_policy_ref: String::new(),
                })
                .to_vec(),
            sandboxes,
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut pass,
        &mut element_errors,
    )
    .await
    .expect("a check cut off by the budget doesn't fail the pass");

    assert_eq!(started.elapsed(), Duration::from_secs(20));
    assert!(
        managers
            .applied_sandboxes
            .iter()
            .any(|(sandbox_id, _)| *sandbox_id == override_.sandbox_id)
    );
    let [cut_off, waiting] = [0, 1].map(|i| {
        (
            inheritors[i].sandbox_id.parse::<SandboxId>().unwrap(),
            format!("sandbox:{}", inheritors[i].sandbox_id),
        )
    });
    assert!(pass.deferred_inheritors.contains_key(&cut_off.0));
    assert!(!pass.unattempted.contains(&cut_off.1));
    assert!(element_errors.contains_key(&cut_off.1));
    assert!(pass.deferred_inheritors.contains_key(&waiting.0));
    assert!(pass.unattempted.contains(&waiting.1));
}

/// A deferred inheritor keeps the place it took when first deferred, so
/// inheritors deferred after it, in any answer order, can't use the budget
/// ahead of it in every later pass.
#[tokio::test(start_paused = true)]
async fn a_deferred_inheritor_keeps_its_place_until_it_is_sent() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let inheritor = |template: String| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template,
        expected_policy_ref: String::new(),
    };
    let mut names = (0..8).map(|i| format!("slow-{i}")).collect::<Vec<_>>();
    names.push("healthy".to_owned());
    let sandboxes = names.iter().cloned().map(inheritor).collect::<Vec<_>>();
    let healthy = sandboxes[8].sandbox_id.clone();
    let mut managers = FakeManagers {
        refusal_delay: Duration::from_secs(5),
        ..Default::default()
    };
    for slow in &sandboxes[..8] {
        managers.sandbox_refusals.insert(
            slow.sandbox_id.clone(),
            pplx_space_sbx_mgr_client::template_policy_dependency_status(
                tonic::Status::deadline_exceeded("template policy wait timed out"),
            ),
        );
    }
    // Every pass gets the same answer, the healthy inheritor last. Four
    // refusals use each pass's budget.
    let mut pass = network_policy::PassRecord::default();
    for _ in 0..3 {
        let mut next = network_policy::PassRecord {
            deferred_inheritors: pass.deferred_inheritors.clone(),
            ..Default::default()
        };
        network_policy::apply_network_policy_state(
            GetNodeNetworkPolicyStateResponse {
                templates: names
                    .iter()
                    .map(|name| TemplateNetworkPolicyState {
                        template: name.clone(),
                        policy: Some(ProtoNetworkPolicyV1::default()),
                        generation: 2,
                        expected_policy_ref: String::new(),
                    })
                    .collect(),
                sandboxes: sandboxes.clone(),
            },
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut next,
            &mut BTreeMap::new(),
        )
        .await
        .unwrap();
        pass = next;
    }

    // Deferred in the first pass behind four refusals and again in the
    // second behind the four deferred ahead of it, it goes first in the
    // third.
    assert!(
        managers
            .applied_sandboxes
            .iter()
            .any(|(sandbox_id, _)| *sandbox_id == healthy)
    );
}

/// A send cut off having had the whole inheritance budget goes behind the
/// inheritors that waited for it, so one sandbox whose update never answers
/// in time, say one waiting on its wake lock, can't take every pass's budget
/// from an unrelated inheritor.
#[tokio::test(start_paused = true)]
async fn a_send_that_used_the_whole_budget_goes_behind_the_inheritors_that_waited() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let inheritor = |template: &str| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: template.to_owned(),
        expected_policy_ref: String::new(),
    };
    let slow = inheritor("slow");
    let healthy = inheritor("healthy");
    let mut managers = FakeManagers {
        refusal_delay: Duration::from_secs(30),
        ..Default::default()
    };
    managers.sandbox_refusals.insert(
        slow.sandbox_id.clone(),
        tonic::Status::unavailable("sandbox-manager answered late"),
    );
    // Every pass gets the same answer, the slow inheritor first.
    let mut pass = network_policy::PassRecord::default();
    let mut healthy_sends = 0;
    for _ in 0..4 {
        let mut next = network_policy::PassRecord {
            deferred_inheritors: pass.deferred_inheritors.clone(),
            ..Default::default()
        };
        let sent_before = managers.applied_sandboxes.len();
        network_policy::apply_network_policy_state(
            GetNodeNetworkPolicyStateResponse {
                templates: ["slow", "healthy"]
                    .map(|name| TemplateNetworkPolicyState {
                        template: name.to_owned(),
                        policy: Some(ProtoNetworkPolicyV1::default()),
                        generation: 2,
                        expected_policy_ref: String::new(),
                    })
                    .to_vec(),
                sandboxes: vec![slow.clone(), healthy.clone()],
            },
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut next,
            &mut BTreeMap::new(),
        )
        .await
        .unwrap();
        next.end();
        healthy_sends += managers.applied_sandboxes[sent_before..]
            .iter()
            .filter(|(sandbox_id, _)| *sandbox_id == healthy.sandbox_id)
            .count();
        pass = next;
    }

    assert_eq!(healthy_sends, 2);
}

/// A pass the watchdog or shutdown ends, here while a later send waits, still
/// puts a send cut off having had the whole budget behind the inheritors that
/// waited for it, so the next pass starts with them.
#[tokio::test(start_paused = true)]
async fn an_ended_pass_still_puts_a_whole_budget_send_behind_the_inheritors_that_waited() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let inheritor = |template: &str| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: NetworkPolicySource::Template as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: template.to_owned(),
        expected_policy_ref: String::new(),
    };
    let slow = inheritor("slow");
    let healthy = inheritor("healthy");
    let stuck = SandboxNetworkPolicyState {
        source: NetworkPolicySource::Override as i32,
        template: String::new(),
        ..inheritor("")
    };
    let mut managers = FakeManagers {
        refusal_delay: Duration::from_secs(30),
        unanswered_sandboxes: BTreeSet::from([stuck.sandbox_id.clone()]),
        ..Default::default()
    };
    managers.sandbox_refusals.insert(
        slow.sandbox_id.clone(),
        tonic::Status::unavailable("sandbox-manager answered late"),
    );
    let response = |sandboxes: Vec<SandboxNetworkPolicyState>| GetNodeNetworkPolicyStateResponse {
        templates: ["slow", "healthy"]
            .map(|name| TemplateNetworkPolicyState {
                template: name.to_owned(),
                policy: Some(ProtoNetworkPolicyV1::default()),
                generation: 2,
                expected_policy_ref: String::new(),
            })
            .to_vec(),
        sandboxes,
    };
    let mut pass = network_policy::PassRecordGuard::start(None);
    pass.deferred_templates.clear();
    pass.deferred_inheritors.clear();

    let ended = tokio::time::timeout(
        Duration::from_secs(90),
        network_policy::apply_network_policy_state(
            response(vec![slow.clone(), healthy.clone(), stuck]),
            &mut ReconcileStats::default(),
            "node-1",
            &mut managers,
            &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
            &mut pass,
            &mut BTreeMap::new(),
        ),
    )
    .await;
    assert!(ended.is_err(), "the unanswered send keeps the pass waiting");
    drop(pass);
    let mut next = network_policy::PassRecordGuard::start(None);
    let sent_before = managers.applied_sandboxes.len();
    network_policy::apply_network_policy_state(
        response(vec![slow, healthy.clone()]),
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut next,
        &mut BTreeMap::new(),
    )
    .await
    .unwrap();

    assert_eq!(
        managers.applied_sandboxes[sent_before].0,
        healthy.sandbox_id
    );
}

/// A template whose default fails to apply doesn't stop the pass: the next
/// template is still sent, and only the failed one is an item error.
#[tokio::test]
async fn a_template_that_fails_to_apply_does_not_stop_the_next() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let template = |name: &str| TemplateNetworkPolicyState {
        template: name.to_owned(),
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        expected_policy_ref: String::new(),
    };
    let mut managers = FakeManagers::default();
    managers.templates.insert(
        "failing".to_owned(),
        Err("template-manager unavailable".to_owned()),
    );
    let mut stats = ReconcileStats::default();
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![template("failing"), template("next")],
            sandboxes: Vec::new(),
        },
        &mut stats,
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .expect("a template that fails to apply doesn't fail the pass");

    assert_eq!(managers.applied_templates, ["failing", "next"]);
    assert_eq!(stats.templates_applied, 1);
    assert_eq!(
        element_errors.keys().collect::<Vec<_>>(),
        ["template:failing"]
    );
}

/// A sandbox policy Sandbox Manager answers UNSUPPORTED for was sent, so
/// Sandbox Manager can close the gateway, and is held and an item error, so
/// the cluster retries it.
#[tokio::test]
async fn a_sandbox_policy_answered_unsupported_is_held_and_retried() {
    use network_policy::ForwardRuleReaders;
    let sandbox_id = SandboxId::new().to_string();
    let mut managers = FakeManagers {
        sandbox_decision: Some(NetworkPolicyApplyDecision::Unsupported),
        ..FakeManagers::default()
    };
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: Vec::new(),
            sandboxes: vec![SandboxNetworkPolicyState {
                sandbox_id: sandbox_id.clone(),
                source: NetworkPolicySource::Override as i32,
                policy: Some(ProtoNetworkPolicyV1 {
                    egress_forward_rules: vec![
                        pplx_space_net_common::proto::EgressForwardRuleV1::default(),
                    ],
                    ..ProtoNetworkPolicyV1::default()
                }),
                generation: 2,
                template: String::new(),
                expected_policy_ref: String::new(),
            }],
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .unwrap();
    let item = format!("sandbox:{sandbox_id}");
    assert_eq!(managers.applied_sandboxes, [(sandbox_id, false)]);
    assert!(network_policy::forward_rules_held(&item));
    assert!(element_errors.contains_key(&item));
}

/// A template lookup that fails is an item error for each template it asked
/// for, so their inheritors wait while the rest of the batch goes on.
#[tokio::test]
async fn a_template_lookup_that_fails_holds_back_only_its_inheritors() {
    use network_policy::{ForwardRuleReaders, add_inherited_templates};
    let sandbox = |template: &str, source: NetworkPolicySource| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: source as i32,
        policy: Some(ProtoNetworkPolicyV1::default()),
        generation: 2,
        template: template.to_owned(),
        expected_policy_ref: String::new(),
    };
    let inheritor = sandbox("unanswered-template", NetworkPolicySource::Template);
    let override_ = sandbox("unanswered-template", NetworkPolicySource::Override);
    let mut response = GetNodeNetworkPolicyStateResponse {
        templates: Vec::new(),
        sandboxes: vec![inheritor.clone(), override_.clone()],
    };
    let mut element_errors = BTreeMap::new();
    let added = add_inherited_templates(
        &mut response,
        &mut BTreeSet::new(),
        &mut element_errors,
        |_| std::future::ready(Err("cluster network policy refresh failed".to_owned())),
    )
    .await;
    assert_eq!(added, 0, "a failed lookup adds nothing");
    assert!(element_errors.contains_key("template:unanswered-template"));

    let mut managers = FakeManagers::default();
    network_policy::apply_network_policy_state(
        response,
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .unwrap();
    assert_eq!(managers.applied_sandboxes, [(override_.sandbox_id, false)]);
    assert!(element_errors.contains_key(&format!("sandbox:{}", inheritor.sandbox_id)));
}

/// A template default reaches every inheriting sandbox through Sandbox
/// Manager, so it is held unless both Managers accept forward rules.
#[tokio::test]
async fn a_rule_bearing_template_needs_both_managers_to_accept() {
    use network_policy::{ForwardRuleReaders, Manager};
    let asked = std::sync::Mutex::new(Vec::new());
    let mut readers = ForwardRuleReaders::new(|manager| {
        asked.lock().unwrap().push(manager);
        std::future::ready(manager == Manager::Template)
    });
    let mut stats = ReconcileStats::default();
    let mut pass = network_policy::PassRecord::default();
    let mut managers = FakeManagers::default();
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![
                pplx_space_node_api_client::proto::TemplateNetworkPolicyState {
                    template: "held-template-c".to_owned(),
                    policy: Some(ProtoNetworkPolicyV1 {
                        egress_forward_rules: vec![
                            pplx_space_net_common::proto::EgressForwardRuleV1::default(),
                        ],
                        ..ProtoNetworkPolicyV1::default()
                    }),
                    generation: 3,
                    expected_policy_ref: String::new(),
                },
            ],
            sandboxes: Vec::new(),
        },
        &mut stats,
        "node-1",
        &mut managers,
        &mut readers,
        &mut pass,
        &mut BTreeMap::new(),
    )
    .await
    .expect("a held item doesn't fail the pass");

    assert_eq!(
        *asked.lock().unwrap(),
        [Manager::Template, Manager::Sandbox]
    );
    assert!(network_policy::forward_rules_held(
        "template:held-template-c"
    ));
    assert!(managers.applied_templates.is_empty(), "nothing was sent");
}

/// An inheriting sandbox waits while its template's policy is held or failed
/// to apply, since inheriting would swap its override for the older default
/// the node still has; only the held case counts as held for forward rules.
/// A sandbox's own forward rules are held only when Sandbox Manager doesn't
/// accept them, and a rule-free policy asks nothing.
#[tokio::test]
async fn a_sandbox_inheriting_a_held_template_is_held() {
    use network_policy::{ForwardRuleReaders, SandboxWait, sandbox_hold};
    use pplx_space_net_common::proto::{EgressForwardRuleV1, NetworkPolicyV1};
    let rules = NetworkPolicyV1 {
        egress_forward_rules: vec![EgressForwardRuleV1::default()],
        ..Default::default()
    };
    let asked = std::sync::Mutex::new(0);
    let mut refusing = ForwardRuleReaders::new(|_| {
        *asked.lock().unwrap() += 1;
        std::future::ready(false)
    });
    assert!(
        matches!(
            sandbox_hold(None, true, true, &mut refusing).await,
            Some(SandboxWait::Held(_))
        ),
        "inherits a held template"
    );
    assert_eq!(
        sandbox_hold(None, true, false, &mut refusing).await,
        Some(SandboxWait::TemplateFailed),
        "inherits a template that failed to apply"
    );
    assert_eq!(
        sandbox_hold(None, false, false, &mut refusing).await,
        None,
        "inherits a template that applied"
    );
    assert_eq!(
        sandbox_hold(
            Some(&NetworkPolicyV1::default()),
            false,
            false,
            &mut refusing
        )
        .await,
        None,
        "a rule-free override doesn't wait for its template"
    );
    assert_eq!(*asked.lock().unwrap(), 0, "nothing needed asking");
    assert!(
        sandbox_hold(Some(&rules), false, false, &mut refusing)
            .await
            .is_some(),
        "forward rules Sandbox Manager doesn't accept"
    );
    let mut accepting = ForwardRuleReaders::new(|_| std::future::ready(true));
    assert_eq!(
        sandbox_hold(Some(&rules), false, false, &mut accepting).await,
        None,
        "forward rules Sandbox Manager accepts"
    );
}

/// A sandbox-only pass can run before the pass for its template's update.
/// It fetches an inheriting sandbox's template first, once per pass, so a
/// template held for its forward rules holds the sandbox too, instead of the
/// sandbox swapping its override for the older default the node still has.
#[tokio::test]
async fn a_sandbox_only_pass_reconciles_the_inherited_template_first() {
    use network_policy::{ForwardRuleReaders, add_inherited_templates};
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let sandbox = |template: &str, source: NetworkPolicySource| SandboxNetworkPolicyState {
        sandbox_id: SandboxId::new().to_string(),
        source: source as i32,
        policy: None,
        generation: 2,
        template: template.to_owned(),
        expected_policy_ref: String::new(),
    };
    let mut response = GetNodeNetworkPolicyStateResponse {
        templates: Vec::new(),
        sandboxes: vec![
            sandbox("late-template", NetworkPolicySource::Template),
            sandbox("late-template", NetworkPolicySource::Template),
            sandbox("own-policy-template", NetworkPolicySource::Override),
            sandbox("asked-template", NetworkPolicySource::Template),
        ],
    };
    let mut asked = BTreeSet::from(["asked-template".to_owned()]);
    let fetched = std::sync::Mutex::new(Vec::new());
    let added = add_inherited_templates(
        &mut response,
        &mut asked,
        &mut BTreeMap::new(),
        |templates| {
            fetched.lock().unwrap().push(templates);
            std::future::ready(Ok(vec![TemplateNetworkPolicyState {
                template: "late-template".to_owned(),
                policy: Some(ProtoNetworkPolicyV1 {
                    egress_forward_rules: vec![
                        pplx_space_net_common::proto::EgressForwardRuleV1::default(),
                    ],
                    ..ProtoNetworkPolicyV1::default()
                }),
                generation: 4,
                expected_policy_ref: String::new(),
            }]))
        },
    )
    .await;
    assert_eq!(*fetched.lock().unwrap(), [vec!["late-template".to_owned()]]);
    assert_eq!(added, 1);
    let mut later_batch = GetNodeNetworkPolicyStateResponse {
        templates: Vec::new(),
        sandboxes: vec![sandbox("late-template", NetworkPolicySource::Template)],
    };
    add_inherited_templates(
        &mut later_batch,
        &mut asked,
        &mut BTreeMap::new(),
        |_| async { panic!("a later batch asks again") },
    )
    .await;

    let inheritors: Vec<String> = response.sandboxes[..2]
        .iter()
        .map(|sandbox| format!("sandbox:{}", sandbox.sandbox_id))
        .collect();
    let override_id = response.sandboxes[2].sandbox_id.clone();
    let mut managers = FakeManagers::default();
    let mut element_errors = BTreeMap::new();
    network_policy::apply_network_policy_state(
        response,
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(false)),
        &mut network_policy::PassRecord::default(),
        &mut element_errors,
    )
    .await
    .unwrap();
    assert!(network_policy::forward_rules_held("template:late-template"));
    for item in &inheritors {
        assert!(network_policy::forward_rules_held(item), "{item} held");
        assert!(element_errors.contains_key(item), "{item} retried");
    }
    assert!(managers.applied_templates.is_empty(), "nothing sent");
    assert_eq!(
        managers.applied_sandboxes,
        [(override_id, false)],
        "only the override reaches Sandbox Manager"
    );
}

/// Applying a batch's templates and the local policy read each count as
/// progress for the facet watchdog, so Template Manager's budget and a slow
/// local read don't add up against one quiet period.
#[tokio::test(start_paused = true)]
async fn a_pass_reports_progress_around_the_local_read() {
    use network_policy::ForwardRuleReaders;
    use pplx_space_node_api_client::proto::TemplateNetworkPolicyState;
    let progress = crate::FacetProgress::new();
    let started = progress.last();
    let mut managers = FakeManagers {
        template_delay: Duration::from_secs(4),
        local_read_delay: Duration::from_secs(60),
        progress: Some(progress.clone()),
        ..Default::default()
    };
    let mut record = network_policy::PassRecord {
        progress: Some(progress.clone()),
        ..Default::default()
    };
    network_policy::apply_network_policy_state(
        GetNodeNetworkPolicyStateResponse {
            templates: vec![TemplateNetworkPolicyState {
                template: "t-1".to_owned(),
                policy: Some(ProtoNetworkPolicyV1::default()),
                generation: 2,
                expected_policy_ref: String::new(),
            }],
            sandboxes: Vec::new(),
        },
        &mut ReconcileStats::default(),
        "node-1",
        &mut managers,
        &mut ForwardRuleReaders::new(|_| std::future::ready(true)),
        &mut record,
        &mut BTreeMap::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        managers.progress_at_local_read,
        Some(started + Duration::from_secs(4)),
        "touched once the templates are applied, before the local read"
    );
    assert_eq!(
        progress.last(),
        started + Duration::from_secs(64),
        "touched again once the local read returns"
    );
}
