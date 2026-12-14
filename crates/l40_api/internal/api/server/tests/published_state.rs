//! Sandbox publication behavior through the public internal API. Keep private
//! implementation tests in the library so this target reuses its normal rlib.

#![cfg(test)]

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage,
};
use pplx_space_auto_lifecycle_receipt::AutoLifecyclePolicyFingerprint;
use pplx_space_cluster_pool::WarmPoolStore;
use pplx_space_cluster_trigger_queue::test_support::node_refs;
use pplx_space_cpu_arch::Arch;
use pplx_space_db_test_fixtures::{
    insert_pool_slot_receipt, insert_ready_worker_node, pg_test_db, pool_slot_receipt_state,
    publish_ready_disk_artifact, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_execution_spec::ExecutionMetadata;
use pplx_space_internal_api_server::{
    ClusterApiService,
    proto::{
        GetQuarantineRecoveryPlanRequest, NodeRole as ProtoNodeRole, PublishNodeStateRequest,
        PublishedSandboxState, PublishedTemplateState, cluster_api_server::ClusterApi,
    },
    publish_sandbox_states, publish_sandbox_states_with_retirement,
};
use pplx_space_net_common::proto::NetworkPolicySource;
use pplx_space_node_model::{NodeManagedBy, NodeRole};
use pplx_space_node_registration_store::K8sNodeRegistration;
use pplx_space_node_status_store::test_support::snapshot_stamps;
use pplx_space_node_template_inventory_store::node_template_builds;
use pplx_space_policy_authority::PolicyAuthority;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{
    AbandonedRestoreRetirement, AutoLifecycleDeleteReceiptId, ExecutionGeneration, RouteGeneration,
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxQuarantineHistoryAction,
    SandboxQuarantineNextAction, SandboxQuarantineReasonCode, SandboxQuarantineSource,
    SandboxRouteIdentity,
};
use pplx_space_sandbox_quarantine_store::{
    active_quarantine, published_quarantine, quarantine_history,
};
use pplx_space_sandbox_store::debug_reads::{self, ExecutionRow, SandboxDebugRecord};
use pplx_space_sandbox_store::k8s_executions::activation_fence::{
    AttemptOwner, claim_attempt_adopting_legacy_route, claim_attempt_with_published_route,
    lock_attempt_owner, publish_acknowledged_legacy_route,
};
use pplx_space_sandbox_store::port_exposures::ApplyStateReport;
use pplx_space_sandbox_teardown::direct::observed_publication::{
    PublishedObservedState, write_published_observed_states,
};
use pplx_space_sandbox_teardown::direct::observed_reads;
use pplx_space_sandbox_teardown::observed_states::{self, ObservedStateWithNode};
use pplx_space_sandbox_teardown::observed_status::{self, ObservedStatusKey};
use pplx_space_sandbox_teardown::test_support::facet_status;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use pplx_space_sql_locator::sql;
use pplx_space_state_reconciliation::{
    FACET_NETWORK_POLICY, FACET_SANDBOX_DESIRED_STATE, NetworkPolicyTarget,
    SANDBOX_FAILURE_ACTIVATION_ATTEMPT_ID_KEY, SANDBOX_FAILURE_EPISODE_KEY,
    SANDBOX_FAILURE_EXECUTION_GENERATION_KEY, SANDBOX_LOCAL_SUSPEND_KEY,
};
use pplx_space_template_model::{
    TemplateDesiredState, TemplateId, TemplateName, TemplateVisibility,
};
use pplx_space_template_store::templates::{self, NewTemplate};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use tonic::Request;
use uuid::Uuid;

#[path = "support/published_state.rs"]
mod support;
use support::*;

/// Typed reader for the placement columns a suspend finalization clears,
/// alongside the execution's own active/state columns.
#[derive(Debug, serde::Serialize)]
struct SandboxExecutionPlacementRow {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
    active: bool,
    state: String,
}

async fn sandbox_execution_placement_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<SandboxExecutionPlacementRow> {
    let record = sandbox_row(pool, sandbox_id).await?;
    let execution = sole_execution(pool, sandbox_id).await?;
    Ok(SandboxExecutionPlacementRow {
        lifecycle: record.lifecycle,
        placement: record.placement,
        active_node_id: record.active_node_id,
        active: execution.active,
        state: execution.state,
    })
}

async fn insert_ready_legacy_suspend_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    register_snapshot(
        pool,
        NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            SnapshotState::Ready,
            OrgId::from_uuid(TEST_ORG_ID),
            ExactStorageUri::parse(LEGACY_SUSPEND_SNAPSHOT_URI)?,
        )
        .with_source_node_id(Some(node_id)),
    )
    .await?;
    Ok(snapshot_id)
}

/// Register a full suspend snapshot of `local_artifact_id` in `failed`,
/// stamped now: the row a failed upload of that artifact leaves (a node's
/// backup registers it `creating` and finalizes it `failed`).
async fn insert_failed_suspend_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    local_artifact_id: LocalArtifactId,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    register_snapshot(
        pool,
        NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            SnapshotState::Failed,
            OrgId::from_uuid(TEST_ORG_ID),
            ExactStorageUri::parse(&format!(
                "s3://space-test/failed-{snapshot_id}?region=us-east-1"
            ))?,
        )
        .with_source_node_id(Some(node_id))
        .with_artifact(SnapshotArtifact::new(
            Some(local_artifact_id),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?),
    )
    .await?;
    Ok(snapshot_id)
}

/// Where [`insert_ready_legacy_suspend_snapshot`] registers the snapshot.
const LEGACY_SUSPEND_SNAPSHOT_URI: &str =
    "s3://space-test/legacy-suspend-snapshot?region=us-east-1";

fn quarantine_recovery_plan_request(
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> Request<GetQuarantineRecoveryPlanRequest> {
    let mut request = Request::new(GetQuarantineRecoveryPlanRequest {
        node_id: node_id.to_string(),
        sandbox_id: sandbox_id.to_string(),
        role: Some(ProtoNodeRole::Worker as i32),
    });
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
        });
    request
}

fn assert_quarantine_recovery_rejection_cause(
    captured: Vec<pplx_space_metrics_emit::test_capture::CapturedCounter>,
    expected: &str,
) {
    let rejected = captured
        .into_iter()
        .filter(|counter| counter.name == "internal_api.quarantine_recovery_plan.rejected")
        .collect::<Vec<_>>();
    assert_eq!(
        rejected.len(),
        1,
        "expected one quarantine-recovery rejection counter: {rejected:?}"
    );
    assert_eq!(rejected[0].tags, [format!("cause:{expected}")]);
}

async fn pin_suspend_snapshot_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
) -> TestResult {
    let snapshot = pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .filter(|snapshot| snapshot.sandbox_id() == sandbox_id)
        .ok_or_else(|| format!("sandbox {sandbox_id} has no snapshot {snapshot_id}"))?;
    let artifact = snapshot
        .artifact()
        .ok_or_else(|| format!("snapshot {snapshot_id} has no artifact"))?;
    let local_artifact_id = artifact
        .local_artifact_id()
        .ok_or_else(|| format!("snapshot {snapshot_id} has no local artifact id"))?;
    set_local_artifact(
        pool,
        sandbox_id,
        Some((local_artifact_id, artifact.kind())),
        artifact.origin(),
    )
    .await
}

/// Set (or, with `None`, clear) the sandbox's current local artifact marker,
/// and fail unless the row now carries that artifact id.
async fn set_local_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact: Option<(LocalArtifactId, ArtifactKind)>,
    origin: ArtifactOrigin,
) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut tx, sandbox_id, artifact, origin,
    )
    .await?;
    tx.commit().await?;
    let marker = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?
        .current_local_artifact_id;
    if marker != artifact.map(|(id, _)| id) {
        return Err(format!("sandbox {sandbox_id} marks {marker:?}, not {artifact:?}").into());
    }
    Ok(())
}

fn failed_sandbox_state(sandbox_id: SandboxId) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some("failed".to_string()),
        template: Some("app-runtime".to_string()),
        content_hash: Some("sha256:test".to_string()),
        runtime: Some("fc".to_string()),
        snapshots_enabled: true,
        failure_reason: Some("guest bridge health probe timed out".to_string()),
        ..PublishedSandboxState::default()
    }
}

fn quarantined_sandbox_state(sandbox_id: SandboxId) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some("quarantined".to_string()),
        template: Some("app-runtime".to_string()),
        content_hash: Some("sha256:test".to_string()),
        runtime: Some("fc".to_string()),
        snapshots_enabled: true,
        failure_reason: Some("sync path found conflicting local artifacts".to_string()),
        quarantine_reason_code: Some("suspend_snapshot_publication_failed".to_string()),
        ..PublishedSandboxState::default()
    }
}

fn recovered_suspended_state(
    sandbox_id: SandboxId,
    receipt_id: Uuid,
    execution_generation: i64,
    activation_attempt_id: Option<Uuid>,
    reason_code: SandboxQuarantineReasonCode,
    local_artifact_id: LocalArtifactId,
) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some("suspended".to_string()),
        transition_receipt: Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
            id: receipt_id.to_string(),
            kind: "quarantine_recovery".to_string(),
            target_state: "suspended".to_string(),
            execution_generation,
            reason_code: reason_code.to_string(),
            activation_attempt_id: activation_attempt_id.map(|id| id.to_string()),
        }),
        current_local_artifact_id: Some(local_artifact_id.to_string()),
        current_local_artifact_kind: Some(
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32,
        ),
        current_local_artifact_origin: Some(
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32,
        ),
        ..PublishedSandboxState::default()
    }
}

fn recovered_legacy_suspended_state(
    sandbox_id: SandboxId,
    receipt_id: Uuid,
    execution_generation: i64,
) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some("suspended".to_string()),
        transition_receipt: Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
            id: receipt_id.to_string(),
            kind: "quarantine_recovery".to_string(),
            target_state: "suspended".to_string(),
            execution_generation,
            reason_code: SandboxQuarantineReasonCode::OrphanedSandboxRowMissing.to_string(),
            activation_attempt_id: None,
        }),
        ..PublishedSandboxState::default()
    }
}

fn activation_completed_state(
    sandbox_id: SandboxId,
    receipt_id: Uuid,
    target_state: &str,
    execution_generation: i64,
    activation_attempt_id: Uuid,
) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some(target_state.to_string()),
        transition_receipt: Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
            id: receipt_id.to_string(),
            kind: "activation_completed".to_string(),
            target_state: target_state.to_string(),
            execution_generation,
            reason_code: String::new(),
            activation_attempt_id: Some(activation_attempt_id.to_string()),
        }),
        ..PublishedSandboxState::default()
    }
}

fn activation_rollback_state(
    sandbox_id: SandboxId,
    receipt_id: Uuid,
    target_state: &str,
    execution_generation: i64,
    activation_attempt_id: Uuid,
    reason_code: SandboxQuarantineReasonCode,
) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some(target_state.to_string()),
        transition_receipt: Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
            id: receipt_id.to_string(),
            kind: "activation_rollback".to_string(),
            target_state: target_state.to_string(),
            execution_generation,
            reason_code: reason_code.to_string(),
            activation_attempt_id: Some(activation_attempt_id.to_string()),
        }),
        ..PublishedSandboxState::default()
    }
}

fn published_sandbox_state_with_network_policy(
    sandbox_id: SandboxId,
    generation: u64,
) -> PublishedSandboxState {
    let mut state = published_sandbox_state(sandbox_id, "started");
    state.observed_network_policy = Some(pplx_space_net_common::proto::NetworkPolicyV1 {
        version: pplx_space_net_common::proto::NetworkPolicyVersion::V1 as i32,
        egress_default_action: pplx_space_net_common::proto::EgressDefaultAction::Allow as i32,
        ..pplx_space_net_common::proto::NetworkPolicyV1::default()
    });
    state.observed_network_policy_generation = generation;
    state.observed_network_policy_source = NetworkPolicySource::Override as i32;
    state.observed_network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
    state
}

fn absent_sandbox_state(sandbox_id: SandboxId) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: false,
        ..PublishedSandboxState::default()
    }
}

async fn sandbox_lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(sandbox_row(pool, sandbox_id).await?.lifecycle)
}

/// The sandbox's debug record, for the columns [`sandbox_row`] lacks
/// (`last_used_at`, `next_auto_event_at`, `placement_changed_at`); a missing
/// row is a fixture error.
async fn sandbox_record(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<SandboxDebugRecord> {
    Ok(debug_reads::record(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?)
}

async fn sandbox_exists(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .is_some())
}

async fn sandbox_last_used_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Option<time::OffsetDateTime>> {
    Ok(sandbox_record(pool, sandbox_id).await?.last_used_at)
}

async fn sandbox_activity_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<(
    Option<time::OffsetDateTime>,
    Option<time::OffsetDateTime>,
    Option<time::OffsetDateTime>,
)> {
    let sandbox = pplx_space_sandbox_store::direct::sandbox_listing::by_id(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?;
    Ok((
        sandbox.last_used_at,
        sandbox.last_access_at,
        sandbox.last_command_at,
    ))
}

async fn sandbox_updated_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<time::OffsetDateTime> {
    Ok(sandbox_row(pool, sandbox_id).await?.updated_at)
}

/// The sandbox's published observed state; a missing one is a fixture error.
async fn observed_state(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<ObservedStateWithNode> {
    Ok(observed_states::get_with_node(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no observed state"))?)
}

/// The spaced version the sandbox's observed state stores; a missing state
/// is a fixture error, and a stored value that isn't a version fails to read.
async fn observed_spaced_version(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Option<String>> {
    let mut observed =
        observed_reads::observed_states(pool, &[sandbox_id], FACET_NETWORK_POLICY).await?;
    match observed.len() {
        1 => Ok(observed
            .remove(0)
            .version
            .spaced_version
            .map(|version| version.to_string())),
        count => Err(format!("sandbox {sandbox_id} has {count} observed states").into()),
    }
}

async fn network_policy_facet_count(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult<i64> {
    observed_status_rows(
        pool,
        node_id,
        FACET_NETWORK_POLICY,
        &NetworkPolicyTarget::sandbox(sandbox_id).as_element_string(),
    )
    .await
}

/// How many `node_facet_observed_status` rows `node_id` has for `facet` and
/// `element`: the keys of that node's facet up to `element`, through the
/// observed-status sweep's key scan, counted where the whole key matches.
async fn observed_status_rows(
    pool: &PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> TestResult<i64> {
    const LIMIT: i64 = 1_000;
    let key = |element: &str| ObservedStatusKey {
        node_id,
        facet: facet.to_owned(),
        element: element.to_owned(),
    };
    let target = key(element);
    let keys = observed_status::keys_in_window(pool, &key(""), &target, LIMIT).await?;
    if keys.len() as i64 >= LIMIT {
        return Err(format!("node {node_id} has {LIMIT} or more {facet} keys").into());
    }
    Ok(keys
        .iter()
        .filter(|candidate| **candidate == target)
        .count() as i64)
}

/// When `node_id`'s `facet` row for `element` was last written; a missing
/// row is a fixture error.
async fn facet_updated_at(
    pool: &PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> TestResult<time::OffsetDateTime> {
    Ok(facet_status(pool, node_id, facet, element)
        .await?
        .ok_or_else(|| format!("node {node_id} has no {facet} row for {element}"))?
        .updated_at)
}

/// The payload, `observed_at` and `updated_at` of `node_id`'s desired-state
/// row for `sandbox_id`; a missing row or a SQL NULL payload is a fixture
/// error.
async fn desired_state_row(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult<(
    serde_json::Value,
    time::OffsetDateTime,
    time::OffsetDateTime,
)> {
    let status = facet_status(
        pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        &sandbox_id.to_string(),
    )
    .await?
    .ok_or_else(|| format!("node {node_id} has no desired-state row for {sandbox_id}"))?;
    let payload = status
        .observed_payload
        .ok_or_else(|| format!("node {node_id}'s desired-state row for {sandbox_id} is NULL"))?;
    Ok((payload, status.observed_at, status.updated_at))
}

/// The payload of `node_id`'s desired-state row for `sandbox_id`, as
/// [`desired_state_row`] reads it.
async fn desired_state_payload(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult<serde_json::Value> {
    Ok(desired_state_row(pool, node_id, sandbox_id).await?.0)
}

/// Whether `node_id` has a desired-state row for `sandbox_id` whose payload
/// carries `key`.
async fn desired_state_has(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
    key: &str,
) -> TestResult<bool> {
    Ok(facet_status(
        pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        &sandbox_id.to_string(),
    )
    .await?
    .and_then(|status| status.observed_payload)
    .is_some_and(|payload| payload.get(key).is_some()))
}

/// Member `key` of the payload's failure episode, if both are present.
fn failure_episode_member<'a>(
    payload: &'a serde_json::Value,
    key: &str,
) -> Option<&'a serde_json::Value> {
    payload.get(SANDBOX_FAILURE_EPISODE_KEY)?.get(key)
}

/// Re-open the sandbox's quarantine episode under the same quarantine id with
/// `reason_code`, through the published-state writer's episode upsert, which
/// also re-stamps `entered_at` and resets its schedule, attempts and claim;
/// fail unless the episode now carries the reason.
async fn set_quarantine_reason(
    pool: &PgPool,
    sandbox_id: SandboxId,
    reason_code: &str,
) -> TestResult {
    let episode = active_quarantine(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no quarantine episode"))?;
    let node_id = episode
        .last_observed_node_id
        .ok_or_else(|| format!("sandbox {sandbox_id}'s episode names no node"))?;
    published_quarantine::upsert_states(
        pool,
        node_id,
        episode.next_action.parse::<SandboxQuarantineNextAction>()?,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "from_lifecycle": episode.entered_from_lifecycle,
            "failure_reason": episode.reason_message,
            "source": episode.source,
            "reason_code": reason_code,
            "quarantine_id": episode.quarantine_id,
        }]),
    )
    .await?;
    let stored = active_quarantine(pool, sandbox_id)
        .await?
        .map(|episode| episode.reason_code);
    if stored.as_deref() != Some(reason_code) {
        return Err(format!("sandbox {sandbox_id}'s episode reads {stored:?}").into());
    }
    Ok(())
}

/// Record, as `node_id`'s publication does, a command run on the sandbox a
/// second after `snapshot_id` was taken; fail unless the row now carries it.
async fn record_command_after_snapshot(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
) -> TestResult {
    let snapshot = pplx_space_snapshot_store::get(pool, snapshot_id)
        .await?
        .ok_or_else(|| format!("snapshot {snapshot_id} has no row"))?;
    let commanded_at = time::OffsetDateTime::from_unix_timestamp_nanos(
        i128::from(snapshot.timestamp().as_microsecond()) * 1_000,
    )? + time::Duration::seconds(1);
    pplx_space_sandbox_store::ingest::advance_published_activity(
        pool,
        node_id,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "last_command_at": commanded_at
                .format(&time::format_description::well_known::Rfc3339)?,
        }]),
    )
    .await?;
    let (_, _, last_command_at) = sandbox_activity_at(pool, sandbox_id).await?;
    if last_command_at != Some(commanded_at) {
        return Err(
            format!("sandbox {sandbox_id} records a command at {last_command_at:?}").into(),
        );
    }
    Ok(())
}

/// How many quarantine events a test reads back; more than any test writes.
const QUARANTINE_HISTORY_LIMIT: u32 = 100;

/// The lease an activation attempt claims in these tests: five minutes.
const ACTIVATION_ATTEMPT_LEASE_SECS: i64 = 300;

/// The sandbox's execution at `generation`; a missing one is a fixture error.
async fn execution_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<ExecutionRow> {
    Ok(debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == generation)
        .ok_or_else(|| format!("sandbox {sandbox_id} has no execution {generation}"))?)
}

/// The fence on the active execution at `generation`, read with the
/// activation path's locking read in a transaction rolled back at once.
/// `None` when that generation isn't the active execution, so only a
/// positive check may rely on it.
async fn attempt_owner(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<Option<AttemptOwner>> {
    let mut tx = Db::from(pool.clone()).begin().await?;
    let owner = lock_attempt_owner(&mut tx, sandbox_id, generation).await?;
    tx.rollback().await?;
    Ok(owner)
}

/// Claim the active execution at `generation`, a resident with a pod UID and
/// no route, for `attempt` toward `started`, as an activation adopting a
/// legacy resident does; fail unless the claim took.
async fn claim_legacy_resident_attempt(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    attempt: Uuid,
) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    let claimed = claim_attempt_adopting_legacy_route(
        &mut tx,
        sandbox_id,
        generation,
        SandboxActivationAttemptId::from_uuid(attempt),
        "started",
        ACTIVATION_ATTEMPT_LEASE_SECS,
    )
    .await?;
    tx.commit().await?;
    if claimed.map(|(id, _)| id) != Some(attempt) {
        return Err(format!("attempt {attempt} did not claim sandbox {sandbox_id}").into());
    }
    Ok(())
}

/// Claim the active execution at `generation`, which already carries a
/// published route, for `attempt` toward `started`, leased for `lease_secs`
/// from now (a negative lease has already run out), as a later activation
/// does; fail unless the claim took.
async fn claim_published_route_attempt(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    attempt: Uuid,
    lease_secs: i64,
) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    let claimed = claim_attempt_with_published_route(
        &mut tx,
        sandbox_id,
        generation,
        SandboxActivationAttemptId::from_uuid(attempt),
        "started",
        lease_secs,
    )
    .await?;
    tx.commit().await?;
    if claimed.map(|(id, _)| id) != Some(attempt) {
        return Err(format!("attempt {attempt} did not claim sandbox {sandbox_id}").into());
    }
    Ok(())
}

/// Publish `attempt` as the route of the legacy resident it claimed, as the
/// API does once the node acknowledged the Wake; fail unless it published.
/// The resident's pod is the one [`insert_k8s_execution`] records.
async fn publish_legacy_resident_route(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    attempt: Uuid,
) -> TestResult {
    let published = publish_acknowledged_legacy_route(
        pool,
        sandbox_id,
        generation,
        SandboxActivationAttemptId::from_uuid(attempt),
        &format!("pod-uid-{generation}"),
    )
    .await?;
    if published != Some(attempt) {
        return Err(format!("attempt {attempt} published no route for {sandbox_id}").into());
    }
    Ok(())
}

/// Store a Direct route for `sandbox_id` on `node_id`, at route generation 1
/// and `execution_generation`, as a Direct activation does; fail unless it
/// was stored.
async fn store_direct_route(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    execution_generation: i64,
    activation_attempt_id: SandboxActivationAttemptId,
) -> TestResult {
    let identity = SandboxRouteIdentity::try_new(
        sandbox_id,
        RouteGeneration::new(1)?,
        node_id,
        NodeManagedBy::Space,
        ExecutionGeneration::new(execution_generation)?,
        activation_attempt_id,
        None,
    )?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    let stored =
        pplx_space_direct_store::route_identities::store_unless_newer(&mut tx, &identity).await?;
    tx.commit().await?;
    if !stored {
        return Err(format!("sandbox {sandbox_id} kept a newer route").into());
    }
    Ok(())
}

/// Move a `started` sandbox on `node_id` to an evacuation's `restoring`,
/// marked to come back `started`, as a forced drain of the node does: the
/// drain claims and commits its suspend and claims the restore. The node is
/// undrained again afterwards, so only the marker remains.
async fn restore_as_evacuation(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    let drain = |phase, drain_mode| DrainColumnsUpdate {
        phase,
        set_started_at: phase.is_some(),
        clear_started_at: phase.is_none(),
        terminate_decrement_capacity: None,
        drain_mode,
    };
    if !update_drain_columns(
        pool,
        node_id,
        drain(
            Some("draining"),
            Some(pplx_space_node_model::NodeDrainMode::Forced),
        ),
    )
    .await?
    {
        return Err(format!("node {node_id} has no row to drain").into());
    }
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err(format!("the drain did not claim sandbox {sandbox_id}").into());
    }
    pplx_space_sandbox_store::drain::commit_evacuation_suspend(pool, sandbox_id).await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        pool,
        sandbox_id,
        ACTIVATION_ATTEMPT_LEASE_SECS,
        ACTIVATION_ATTEMPT_LEASE_SECS,
        Some(SandboxLifecycle::Started),
    )
    .await?
    .ok_or_else(|| format!("the drain did not claim sandbox {sandbox_id}'s restore"))?;
    if !update_drain_columns(pool, node_id, drain(None, None)).await? {
        return Err(format!("node {node_id} has no row to undrain").into());
    }
    Ok(())
}

/// Seed `sandbox_id` `started` on `handoff_node_id` with a running execution
/// at generation 7, record the local suspend handoff that node publishes for
/// it, and move it to `restoring` through a forced drain's evacuation, its
/// restore's pod placed on `restore_node_id`. Returns the handoff member the
/// node's desired-state row holds.
async fn restore_after_local_suspend_handoff(
    pool: &PgPool,
    sandbox_id: SandboxId,
    handoff_node_id: NodeId,
    restore_node_id: NodeId,
) -> TestResult<serde_json::Value> {
    insert_active_sandbox(pool, sandbox_id, handoff_node_id, "started").await?;
    insert_k8s_execution(pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
    let local_artifact_id = LocalArtifactId::new();
    observed_status::record_local_suspend_handoffs(
        pool,
        handoff_node_id,
        &serde_json::json!([{
            "sandbox_id": sandbox_id,
            "status": "suspended",
            "published_lifecycle": "suspended",
            "execution_generation": 7,
            "pod_uid": "pod-uid-7",
            "current_local_artifact_id": local_artifact_id,
            "current_local_artifact_kind": "full",
            "current_local_artifact_origin": "suspend",
        }]),
        FACET_SANDBOX_DESIRED_STATE,
        SANDBOX_LOCAL_SUSPEND_KEY,
    )
    .await?;
    restore_as_evacuation(pool, sandbox_id, handoff_node_id).await?;
    if restore_node_id != handoff_node_id {
        let mut tx = Db::from(pool.clone()).begin().await?;
        pplx_space_sandbox_store::wake::record_pod_node_placement(
            &mut tx,
            sandbox_id,
            restore_node_id,
        )
        .await?;
        tx.commit().await?;
    }
    if observed_status_rows(
        pool,
        handoff_node_id,
        FACET_SANDBOX_DESIRED_STATE,
        &sandbox_id.to_string(),
    )
    .await?
        != 1
    {
        return Err(format!("node {handoff_node_id} recorded no handoff for {sandbox_id}").into());
    }
    Ok(serde_json::json!({
        "execution_generation": 7,
        "pod_uid": "pod-uid-7",
        "local_artifact_id": local_artifact_id,
    }))
}

/// Move a `suspended` sandbox to `restoring` under a user restore's lease,
/// with no execution-ownership window, so an execution created just before
/// doesn't block the claim as it would a wake's; fail unless the claim took.
async fn claim_user_restore(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        pool,
        sandbox_id,
        ACTIVATION_ATTEMPT_LEASE_SECS,
        Uuid::now_v7(),
        0,
        None,
    )
    .await?
    .ok_or_else(|| format!("sandbox {sandbox_id}'s restore was not claimed"))?;
    Ok(())
}

/// Register a `ready` Kubernetes worker at `127.0.0.1`, the address the RPC
/// tests' requests come from, with its `node_k8s` row, as the Kubernetes node
/// sync registers one.
async fn register_ready_worker_node(pool: &PgPool, node_id: NodeId) -> TestResult {
    register_k8s_node(
        pool,
        node_id,
        &format!("node-{node_id}"),
        NodeRole::Worker,
        Some("127.0.0.1"),
    )
    .await
}

/// Register a `ready` Direct worker at `127.0.0.1` with its `node_direct`
/// row, as a Direct node's registration does.
async fn register_direct_worker_node(pool: &PgPool, node_id: NodeId) -> TestResult {
    pplx_space_direct_coordinator::create_node(
        &Db::from(pool.clone()),
        &pplx_space_direct_coordinator::DirectNodeRegistration {
            node_id,
            name: None,
            address: Some("127.0.0.1"),
            node_api_endpoint: "http://127.0.0.1:9",
            role: NodeRole::Worker,
            managed_by: pplx_space_node_model::SubstrateKind::Space,
            state: Some("ready"),
            metadata: &serde_json::json!({}),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

/// Register a Kubernetes node and its `node_k8s` row under `name`. A new
/// `nodes` row starts `ready`; an existing one takes `role` but keeps its
/// state, and keeps its address when `address` is `None`.
async fn register_k8s_node(
    pool: &PgPool,
    node_id: NodeId,
    name: &str,
    role: NodeRole,
    address: Option<&str>,
) -> TestResult {
    let mut tx = Db::from(pool.clone()).begin().await?;
    let uid = format!("uid-{node_id}");
    let changed = pplx_space_node_registration_store::register_k8s_node(
        &mut tx,
        K8sNodeRegistration {
            node_id,
            name,
            uid: &uid,
            role,
            address,
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    if !changed {
        return Err(format!("registering node {node_id} wrote nothing").into());
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_failure_episode_provenance_is_recorded_and_cleared() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "failed").await?;

    let k8s_attempt_id = SandboxActivationAttemptId::new();
    let mut failed = published_sandbox_state(sandbox_id, "failed");
    failed.execution_generation = Some(7);
    failed.pod_uid = Some("pod-attempt-a".to_string());
    failed.activation_attempt_id = Some(k8s_attempt_id.to_string());
    failed.failure_reason = Some("internal runtime diagnostics".to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[failed]).await?;
    tx.commit().await?;

    let payload = desired_state_payload(&db.pool, node_id, sandbox_id).await?;
    assert_eq!(
        payload,
        serde_json::json!({
            "failure_episode": {
                "execution_generation": 7,
                "pod_uid": "pod-attempt-a",
                "activation_attempt_id": k8s_attempt_id.to_string()
            }
        })
    );

    let mut degraded = published_sandbox_state(sandbox_id, "failed");
    degraded.state_degraded = true;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[degraded]).await?;
    tx.commit().await?;

    let payload = desired_state_payload(&db.pool, node_id, sandbox_id).await?;
    let preserved_generation =
        failure_episode_member(&payload, SANDBOX_FAILURE_EXECUTION_GENERATION_KEY)
            .and_then(serde_json::Value::as_i64);
    assert_eq!(preserved_generation, Some(7));

    let mut malformed = published_sandbox_state(sandbox_id, "failed");
    malformed.execution_generation = Some(8);
    malformed.pid = Some(u32::MAX);
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[malformed.clone()]).await?;
    tx.commit().await?;

    let payload = desired_state_payload(&db.pool, node_id, sandbox_id).await?;
    let preserved_generation =
        failure_episode_member(&payload, SANDBOX_FAILURE_EXECUTION_GENERATION_KEY)
            .and_then(serde_json::Value::as_i64);
    assert_eq!(preserved_generation, Some(7));

    malformed.status = Some("started".to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[malformed]).await?;
    tx.commit().await?;

    let has_episode = desired_state_payload(&db.pool, node_id, sandbox_id)
        .await?
        .get(SANDBOX_FAILURE_EPISODE_KEY)
        .is_some();
    assert!(!has_episode);

    // A Direct sandbox whose route names the publishing node while its row
    // still names the node it ran on before.
    let stale_sandbox_node_id = NodeId::new();
    register_direct_worker_node(&db.pool, stale_sandbox_node_id).await?;
    let direct_sandbox_id = SandboxId::new();
    insert_active_sandbox_with_managed_by(
        &db.pool,
        direct_sandbox_id,
        stale_sandbox_node_id,
        "failed",
        "space",
    )
    .await?;
    let direct_attempt_id = SandboxActivationAttemptId::new();
    store_direct_route(&db.pool, direct_sandbox_id, node_id, 9, direct_attempt_id).await?;

    let mut direct_failed = published_sandbox_state(direct_sandbox_id, "failed");
    direct_failed.execution_generation = Some(9);
    direct_failed.activation_attempt_id = Some(direct_attempt_id.to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[direct_failed.clone()]).await?;
    tx.commit().await?;
    // Recover and fail again, so the episode read below is recorded into the
    // desired-state row the first failure created and the recovery kept.
    let mut direct_recovered = direct_failed.clone();
    direct_recovered.status = Some("started".to_string());
    for state in [direct_recovered, direct_failed.clone()] {
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[state]).await?;
        tx.commit().await?;
    }

    let payload = desired_state_payload(&db.pool, node_id, direct_sandbox_id).await?;
    let direct_generation =
        failure_episode_member(&payload, SANDBOX_FAILURE_EXECUTION_GENERATION_KEY)
            .and_then(serde_json::Value::as_i64);
    let observed_attempt =
        failure_episode_member(&payload, SANDBOX_FAILURE_ACTIVATION_ATTEMPT_ID_KEY)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
    assert_eq!(direct_generation, Some(9));
    assert_eq!(observed_attempt, Some(direct_attempt_id.to_string()));
    let direct_status = observed_state(&db.pool, direct_sandbox_id).await?.status;
    assert_eq!(direct_status.as_deref(), Some("failed"));

    direct_failed.status = Some("started".to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[direct_failed]).await?;
    tx.commit().await?;

    let has_episode = desired_state_payload(&db.pool, node_id, direct_sandbox_id)
        .await?
        .get(SANDBOX_FAILURE_EPISODE_KEY)
        .is_some();
    assert!(!has_episode);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn quarantine_recovery_observation_is_validated_stored_and_cleared() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let local_quarantine_id = Uuid::now_v7();
    register_ready_worker_node(&db.pool, node_id).await?;
    // The node's desired-state row already holds a local suspend handoff
    // from before the restore.
    let handoff =
        restore_after_local_suspend_handoff(&db.pool, sandbox_id, node_id, node_id).await?;

    let mut state = published_sandbox_state(sandbox_id, "restoring");
    let local_artifact_id = LocalArtifactId::new();
    state.execution_generation = Some(7);
    state.current_local_artifact_id = Some(local_artifact_id.to_string());
    state.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    state.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
    state.quarantine_recovery = Some(
        pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservation {
            local_quarantine_id: local_quarantine_id.to_string(),
            observed_owner:
                pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservedOwner::LegacyRecovery
                    as i32,
            attempt_count: 3,
            next_attempt_at: Some(timestamp(1_786_800_000)),
            schema_version: 1,
            ..Default::default()
        },
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state.clone()]).await?;
    tx.commit().await?;

    let (payload, first_observed_at, first_updated_at) =
        desired_state_row(&db.pool, node_id, sandbox_id).await?;
    let observed = &payload["quarantine_recovery"];
    assert_eq!(observed["schema_version"], 1);
    assert_eq!(
        observed["local_quarantine_id"],
        local_quarantine_id.to_string()
    );
    assert_eq!(observed["observed_owner"], "legacy_recovery");
    assert_eq!(observed["attempt_count"], 3);
    assert_eq!(observed["next_attempt_at"], "2026-08-15T13:20:00Z");
    assert!(observed.get("observed_at").is_none());
    assert_eq!(payload[SANDBOX_LOCAL_SUSPEND_KEY], handoff);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state.clone()]).await?;
    tx.commit().await?;
    let (unchanged_payload, unchanged_observed_at, unchanged_updated_at) =
        desired_state_row(&db.pool, node_id, sandbox_id).await?;
    assert_eq!(unchanged_payload, payload);
    assert_eq!(unchanged_observed_at, first_observed_at);
    assert_eq!(unchanged_updated_at, first_updated_at);

    sqlx::query(
        "UPDATE node_facet_observed_status
            SET observed_at = NOW() - INTERVAL '2 hours',
                updated_at = NOW() - INTERVAL '2 hours'
          WHERE node_id = $1
            AND facet = $2
            AND element = $3",
    )
    .bind(node_id)
    .bind(FACET_SANDBOX_DESIRED_STATE)
    .bind(sandbox_id.to_string())
    .execute(&db.pool)
    .await?;
    let (_, stale_observed_at, _) = desired_state_row(&db.pool, node_id, sandbox_id).await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state.clone()]).await?;
    tx.commit().await?;
    let (refreshed_payload, refreshed_observed_at, _) =
        desired_state_row(&db.pool, node_id, sandbox_id).await?;
    assert_eq!(refreshed_payload, payload);
    assert!(refreshed_observed_at > stale_observed_at);

    state.quarantine_recovery = Some(
        pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservation {
            local_quarantine_id: "not-a-uuid".to_string(),
            schema_version: 1,
            ..Default::default()
        },
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state.clone()]).await?;
    tx.commit().await?;
    let preserved = desired_state_payload(&db.pool, node_id, sandbox_id).await?;
    assert_eq!(
        preserved["quarantine_recovery"],
        payload["quarantine_recovery"]
    );

    state.network_tx_bytes = Some(8_675_309);
    state.quarantine_recovery = Some(
        pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservation {
            degraded: true,
            ..Default::default()
        },
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state.clone()]).await?;
    tx.commit().await?;
    let preserved_after_degraded_worker_pass =
        desired_state_payload(&db.pool, node_id, sandbox_id).await?;
    let observed = observed_state(&db.pool, sandbox_id).await?;
    if observed.node_id != Some(node_id) {
        return Err(format!("sandbox {sandbox_id} is observed on {:?}", observed.node_id).into());
    }
    let updated_network_tx_bytes = observed.network_tx_bytes;
    assert_eq!(
        preserved_after_degraded_worker_pass["quarantine_recovery"],
        payload["quarantine_recovery"]
    );
    assert_eq!(updated_network_tx_bytes, Some(8_675_309));

    state.quarantine_recovery = None;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;
    let cleared = desired_state_payload(&db.pool, node_id, sandbox_id)
        .await?
        .get("quarantine_recovery")
        .is_some();
    assert!(!cleared);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn quarantine_recovery_observation_is_node_scoped_not_canonical_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let publishing_node_id = NodeId::new();
    let active_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let local_quarantine_id = Uuid::now_v7();
    register_ready_worker_node(&db.pool, publishing_node_id).await?;
    register_ready_worker_node(&db.pool, active_node_id).await?;
    // The publishing node recorded a local suspend handoff before the
    // sandbox was restored onto the active node.
    let handoff = restore_after_local_suspend_handoff(
        &db.pool,
        sandbox_id,
        publishing_node_id,
        active_node_id,
    )
    .await?;

    let mut state = published_sandbox_state(sandbox_id, "restoring");
    state.quarantine_recovery = Some(
        pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservation {
            local_quarantine_id: local_quarantine_id.to_string(),
            observed_owner:
                pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservedOwner::LegacyRecovery
                    as i32,
            schema_version: 1,
            ..Default::default()
        },
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, publishing_node_id, &[state]).await?;
    tx.commit().await?;

    let observed = desired_state_payload(&db.pool, publishing_node_id, sandbox_id).await?;
    assert_eq!(
        observed["quarantine_recovery"],
        serde_json::json!({
            "schema_version": 1,
            "local_quarantine_id": local_quarantine_id,
            "observed_owner": "legacy_recovery",
            "attempt_count": 0,
            "next_attempt_at": null,
        })
    );

    let canonical_node_id = observed_states::get_with_node(&db.pool, sandbox_id)
        .await?
        .and_then(|observed| observed.node_id);
    assert_ne!(canonical_node_id, Some(publishing_node_id));

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        publishing_node_id,
        &[absent_sandbox_state(sandbox_id)],
    )
    .await?;
    tx.commit().await?;

    let payload = desired_state_payload(&db.pool, publishing_node_id, sandbox_id).await?;
    assert!(
        !payload
            .as_object()
            .unwrap()
            .contains_key("quarantine_recovery")
    );
    assert_eq!(payload[SANDBOX_LOCAL_SUSPEND_KEY], handoff);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn quarantine_recovery_observation_persists_and_clears_without_central_sandbox() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let local_quarantine_id = Uuid::now_v7();
    register_ready_worker_node(&db.pool, node_id).await?;

    let mut state = published_sandbox_state(sandbox_id, "restoring");
    state.quarantine_recovery = Some(
        pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservation {
            local_quarantine_id: local_quarantine_id.to_string(),
            observed_owner:
                pplx_space_sbx_mgr_client::proto::QuarantineRecoveryObservedOwner::LegacyRecovery
                    as i32,
            schema_version: 1,
            ..Default::default()
        },
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state.clone()]).await?;
    tx.commit().await?;

    let observed = desired_state_payload(&db.pool, node_id, sandbox_id).await?;
    assert_eq!(
        observed["quarantine_recovery"],
        serde_json::json!({
            "schema_version": 1,
            "local_quarantine_id": local_quarantine_id,
            "observed_owner": "legacy_recovery",
            "attempt_count": 0,
            "next_attempt_at": null,
        })
    );

    state.quarantine_recovery = None;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;

    let recovery_key_present = facet_status(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        &sandbox_id.to_string(),
    )
    .await?
    .map(|status| {
        status
            .observed_payload
            .map(|payload| payload.get("quarantine_recovery").is_some())
    });
    assert_eq!(recovery_key_present, Some(Some(false)));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publish_updates_observed_state_with_its_execution() -> TestResult {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::{ArtifactComponentKind, ArtifactComponentMetadata};
    use pplx_space_execution_spec::{ArtifactComponentRole, ArtifactFormat, ArtifactVersion};

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut initial = published_sandbox_state(sandbox_id, "started");
    initial.execution = Some((&test_execution()).into());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(&mut tx, node_id, &[initial]).await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let mut suspended = published_sandbox_state(sandbox_id, "suspended");
    suspended.execution = Some(
        (&ExecutionMetadata::initial_firecracker(
            Arch::Aarch64,
            vec![ArtifactComponentMetadata {
                kind: ArtifactComponentKind::Rootfs,
                role: Some(ArtifactComponentRole::parse("system").unwrap()),
                version: Some(ArtifactVersion::parse("v2").unwrap()),
                digest: Some(Digest::sha256([0x24; 32])),
                format: Some(ArtifactFormat::parse("ext4").unwrap()),
            }],
        ))
            .into(),
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(&mut tx, node_id, &[suspended]).await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let status = observed_state(&db.pool, sandbox_id).await?.status;
    let guest_arch: String =
        sqlx::query_scalar("SELECT guest_arch FROM sandbox_observed_states WHERE sandbox_id = $1")
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    let execution_metadata = observed_states::last_published_execution(&db.pool, sandbox_id)
        .await?
        .and_then(|execution| execution.execution_metadata);
    assert_eq!(status.as_deref(), Some("suspended"));
    assert_eq!(guest_arch, "aarch64");
    assert!(execution_metadata.is_some_and(|metadata| !metadata.is_null()));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unknown_sandbox_publish_does_not_enqueue_desired_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let observed_node_id = observed_state(&db.pool, sandbox_id).await?.node_id;
    assert_eq!(observed_node_id, Some(node_id));

    let queued = node_refs(&db.pool, node_id).await?.len();
    assert_eq!(queued, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_spaced_version_does_not_fail_sandbox_publish_batch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let invalid_version_sandbox_id = SandboxId::new();
    let valid_version_sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, invalid_version_sandbox_id, node_id, "started").await?;
    insert_active_sandbox(&db.pool, valid_version_sandbox_id, node_id, "started").await?;

    let mut invalid_version_state = published_sandbox_state(invalid_version_sandbox_id, "started");
    invalid_version_state.spaced_version = Some("not-semver".to_string());
    let mut valid_version_state = published_sandbox_state(valid_version_sandbox_id, "started");
    valid_version_state.spaced_version = Some("0.1.2".to_string());

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[invalid_version_state, valid_version_state],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 2);

    let invalid_stored_version =
        observed_spaced_version(&db.pool, invalid_version_sandbox_id).await?;
    assert_eq!(invalid_stored_version, None);

    let valid_stored_version = observed_spaced_version(&db.pool, valid_version_sandbox_id).await?;
    assert_eq!(valid_stored_version.as_deref(), Some("0.1.2"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn assigned_sandbox_publish_enqueues_desired_state_once() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let element = sandbox_id.to_string();
    let desired_state_queued = node_refs(&db.pool, node_id)
        .await?
        .iter()
        .filter(|queued| {
            queued.facet == FACET_SANDBOX_DESIRED_STATE
                && queued.element.as_deref() == Some(element.as_str())
        })
        .count();
    assert_eq!(desired_state_queued, 1);

    let element = NetworkPolicyTarget::sandbox(sandbox_id).as_element_string();
    let network_policy_queued = node_refs(&db.pool, node_id)
        .await?
        .iter()
        .filter(|queued| {
            queued.facet == FACET_NETWORK_POLICY
                && queued.element.as_deref() == Some(element.as_str())
        })
        .count();
    assert_eq!(network_policy_queued, 1);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let queue_rows = node_refs(&db.pool, node_id).await?.len();
    assert_eq!(queue_rows, 2);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_sandbox_publish_does_not_rewrite_observed_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut state = published_sandbox_state(sandbox_id, "started");
    state.execution = Some((&test_execution()).into());
    state.state_changed_at = Some(timestamp(1_234_567));
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(&mut tx, node_id, &[state.clone()]).await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);
    assert_eq!(accepted.post_commit_state_convergence.len(), 1);

    let published_at = observed_state(&db.pool, sandbox_id).await?.updated_at;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);
    assert!(accepted.post_commit_state_convergence.is_empty());

    let updated_at = observed_state(&db.pool, sandbox_id).await?.updated_at;
    assert_eq!(
        updated_at, published_at,
        "unchanged publish should not touch updated_at, got {updated_at}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_publish_without_disk_usage_preserves_last_measurement() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut measured = published_sandbox_state(sandbox_id, "started");
    measured.disk_usage_bytes = Some(42);
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[measured]).await?;
    tx.commit().await?;

    let published_at = observed_state(&db.pool, sandbox_id).await?.updated_at;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;

    let unchanged = observed_state(&db.pool, sandbox_id).await?;
    assert_eq!(unchanged.disk_usage_bytes, Some(42));
    assert_eq!(unchanged.updated_at, published_at);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;

    let observed = observed_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        (observed.disk_usage_bytes, observed.status),
        (Some(42), Some("suspended".to_string()))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn inventory_publish_without_policy_does_not_write_network_policy_facet() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    assert_eq!(
        network_policy_facet_count(&db.pool, node_id, sandbox_id).await?,
        0
    );
    let observed_authority = observed_state(&db.pool, sandbox_id)
        .await?
        .network_policy_authority;
    assert_eq!(observed_authority, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn inventory_publish_preserves_existing_network_policy_projection() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    let element = NetworkPolicyTarget::sandbox(sandbox_id).as_element_string();

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state_with_network_policy(sandbox_id, 7)],
    )
    .await?;
    tx.commit().await?;

    let published_at = facet_updated_at(&db.pool, node_id, FACET_NETWORK_POLICY, &element).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;

    let [observed] = observed_reads::observed_states(&db.pool, &[sandbox_id], FACET_NETWORK_POLICY)
        .await?
        .try_into()
        .map_err(|rows: Vec<_>| format!("expected one observed state: {rows:?}"))?;
    if observed.node_id != Some(node_id) {
        return Err(format!("sandbox {sandbox_id} is observed on {:?}", observed.node_id).into());
    }
    let updated_at = facet_updated_at(&db.pool, node_id, FACET_NETWORK_POLICY, &element).await?;
    let observed_authority = observed_state(&db.pool, sandbox_id)
        .await?
        .network_policy_authority;
    assert_eq!(observed.observed_network_policy_generation, Some(7));
    assert_eq!(
        updated_at, published_at,
        "inventory publish should not rewrite policy facet updated_at, got {updated_at}"
    );
    assert_eq!(observed_authority.as_deref(), Some("cluster"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn absent_sandbox_publish_removes_network_policy_facet() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state_with_network_policy(sandbox_id, 7)],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(
        network_policy_facet_count(&db.pool, node_id, sandbox_id).await?,
        1
    );

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[absent_sandbox_state(sandbox_id)]).await?;
    tx.commit().await?;

    assert_eq!(
        network_policy_facet_count(&db.pool, node_id, sandbox_id).await?,
        0
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn changed_sandbox_publish_updates_observed_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let state = published_sandbox_state(sandbox_id, "started");
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let published_at = observed_state(&db.pool, sandbox_id).await?.updated_at;

    let mut changed = published_sandbox_state(sandbox_id, "started");
    changed.content_hash = Some("sha256:changed".to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(&mut tx, node_id, &[changed]).await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let observed = observed_state(&db.pool, sandbox_id).await?;
    assert_eq!(observed.image_hash.as_deref(), Some("sha256:changed"));
    assert!(
        observed.updated_at > published_at,
        "changed publish should touch updated_at"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_publish_claims_observed_row_from_previous_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let previous_node_id = NodeId::new();
    let active_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, previous_node_id).await?;
    register_ready_worker_node(&db.pool, active_node_id).await?;
    // The previous node published the sandbox before the control plane wrote
    // its row on the active node; the writer accepts a sandbox it has no row
    // for.
    let accepted = write_published_observed_states(
        &db.pool,
        previous_node_id,
        &[PublishedObservedState {
            sandbox_id,
            status: Some("started"),
            state_changed_at: None,
            template: None,
            runtime: None,
            spaced_version: None,
            runtime_version: None,
            guest_os: None,
            guest_arch: None,
            state_format_name: None,
            state_format_version: None,
            execution_metadata: None,
            pid: None,
            namespace: None,
            uptime: None,
            sandbox_owner: None,
            sandbox_user: None,
            image_hash: Some("sha256:old"),
            snapshots_enabled: false,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            network_tx_bytes: None,
            network_rx_bytes: None,
            disk_usage_bytes: None,
            auto_lifecycle_authority: None,
        }],
    )
    .await?;
    if accepted.len() != 1 {
        return Err(
            format!("the previous node's observation was not written: {accepted:?}").into(),
        );
    }
    insert_active_sandbox(&db.pool, sandbox_id, active_node_id, "started").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        active_node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 1);

    let observed_node_id = observed_state(&db.pool, sandbox_id).await?.node_id;
    assert_eq!(observed_node_id, Some(active_node_id));

    let queued_refs = node_refs(&db.pool, active_node_id).await?.len();
    assert_eq!(queued_refs, 2);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_unknown_sandbox_publish_applies_losing_insert_as_update() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let fast_node_id = NodeId::new();
    let slow_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, fast_node_id).await?;
    register_ready_worker_node(&db.pool, slow_node_id).await?;

    sqlx::query(
        "CREATE OR REPLACE FUNCTION block_observed_insert_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             PERFORM pg_advisory_lock(4242, 2414);
             PERFORM pg_advisory_unlock(4242, 2414);
             IF NEW.image_hash = 'sha256:slow' THEN
                 PERFORM pg_sleep(0.2);
             END IF;
             RETURN NEW;
         END;
         $$",
    )
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "CREATE TRIGGER block_observed_insert_for_test
         BEFORE INSERT ON sandbox_observed_states
         FOR EACH ROW
         EXECUTE FUNCTION block_observed_insert_for_test()",
    )
    .execute(&db.pool)
    .await?;

    let mut lock_conn = db.pool.acquire().await?;
    sqlx::query("SELECT pg_advisory_lock(4242, 2414)")
        .execute(&mut *lock_conn)
        .await?;

    let fast_pool = db.pool.clone();
    let fast_publish = tokio::spawn(async move {
        let mut state = published_sandbox_state(sandbox_id, "started");
        state.content_hash = Some("sha256:fast".to_string());
        let mut tx = Db::from(fast_pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, fast_node_id, &[state]).await?;
        tx.commit().await?;
        TestResult::Ok(())
    });
    let slow_pool = db.pool.clone();
    let slow_publish = tokio::spawn(async move {
        let mut state = published_sandbox_state(sandbox_id, "started");
        state.content_hash = Some("sha256:slow".to_string());
        let mut tx = Db::from(slow_pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, slow_node_id, &[state]).await?;
        tx.commit().await?;
        TestResult::Ok(())
    });

    let mut waiters_blocked = false;
    for _ in 0..100 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
             FROM pg_locks
             WHERE locktype = 'advisory'
               AND classid = 4242
               AND objid = 2414
               AND NOT granted",
        )
        .fetch_one(&db.pool)
        .await?;
        if waiting >= 2 {
            waiters_blocked = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        waiters_blocked,
        "concurrent publishes did not both reach the insert trigger"
    );

    sqlx::query("SELECT pg_advisory_unlock(4242, 2414)")
        .execute(&mut *lock_conn)
        .await?;
    fast_publish.await??;
    slow_publish.await??;

    let observed = observed_state(&db.pool, sandbox_id).await?;
    assert_eq!(observed.node_id, Some(slow_node_id));
    assert_eq!(observed.image_hash.as_deref(), Some("sha256:slow"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_suspended_sandbox_without_durable_snapshot_preserves_central_lifecycle()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.1")).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let record = sandbox_row(&db.pool, sandbox_id).await?;
    let observed_status = observed_state(&db.pool, sandbox_id).await?.status;

    assert_eq!(observed_status.as_deref(), Some("suspended"));
    assert_eq!(record.lifecycle, "started");
    assert_eq!(record.placement, "on_node");
    assert_eq!(record.active_node_id, Some(node_id));
    let active_execution_exists = debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .iter()
        .any(|execution| {
            execution.active && execution.state == "running" && execution.pod_ip.is_some()
        });
    assert!(active_execution_exists);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_suspended_sandbox_with_current_durable_snapshot_projects_suspended()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.2")).await?;
    // An open exposure the node applied and then reported failing, so it
    // carries both an applied node and an error.
    pplx_space_sandbox_store::port_exposures::upsert_open(
        &db.pool, sandbox_id, "tcp", 9014, "private", "api",
    )
    .await?;
    for (apply_state, error, bridge_status, service_generation) in [
        (
            "applied",
            None,
            Some("loopback_forwarded"),
            Some("bridge-generation-1"),
        ),
        ("failed", Some("stale error"), None, None),
    ] {
        let missed = pplx_space_sandbox_store::port_exposures::record_apply_states(
            &db.pool,
            node_id,
            &[ApplyStateReport {
                sandbox_id,
                protocol: "tcp",
                guest_port: 9014,
                apply_state,
                error,
                bridge_status,
                service_generation,
            }],
        )
        .await?;
        if !missed.is_empty() {
            return Err(format!("the {apply_state} report matched no exposure").into());
        }
    }
    insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let record = sandbox_row(&db.pool, sandbox_id).await?;
    let observed_status = observed_state(&db.pool, sandbox_id).await?.status;

    assert_eq!(observed_status.as_deref(), Some("suspended"));
    assert_eq!(record.lifecycle, "suspended");
    assert_eq!(record.placement, "unplaced");
    assert_eq!(record.active_node_id, None);
    assert_eq!(record.target_node_id, Some(node_id));
    let newest_execution = debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .into_iter()
        .max_by_key(|execution| execution.generation)
        .ok_or("sandbox has no execution")?;
    assert!(!newest_execution.active);
    assert_eq!(newest_execution.state, "suspended");
    assert_eq!(newest_execution.pod_ip, None);
    let [exposure] = pplx_space_sandbox_store::port_exposures::list(&db.pool, sandbox_id)
        .await?
        .try_into()
        .map_err(|exposures: Vec<_>| format!("expected one port exposure: {exposures:?}"))?;
    assert_eq!(exposure.apply_state, "pending");
    assert_eq!(exposure.last_applied_node_id, None);
    assert_eq!(exposure.last_error, None);
    assert_eq!(exposure.last_bridge_status, None);
    assert_eq!(exposure.last_applied_bridge_generation, None);
    assert!(exposure.last_observed_at.is_none());
    Ok(())
}

/// The node-published suspend finalization retires the warm-pool slot
/// receipt in the same transaction: once `suspended` commits the claimed pod
/// is gone and the receipt is dead weight that would otherwise wait for the
/// warm-pool reconciler's fossil drain. A `cleanup_pending` slot still owes
/// a pod kill, so the same publish must leave it untouched.
#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_suspended_sandbox_retires_warm_pool_receipt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    let retired_sandbox_id = SandboxId::new();
    let cleanup_pending_sandbox_id = SandboxId::new();
    for (sandbox_id, pod_ip) in [
        (retired_sandbox_id, "100.64.0.2"),
        (cleanup_pending_sandbox_id, "100.64.0.3"),
    ] {
        insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
        insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some(pod_ip)).await?;
        insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    }

    insert_pool_slot_receipt(&db.pool, retired_sandbox_id, "bound").await?;
    insert_pool_slot_receipt(&db.pool, cleanup_pending_sandbox_id, "cleanup_pending").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[
            published_sandbox_state(retired_sandbox_id, "suspended"),
            published_sandbox_state(cleanup_pending_sandbox_id, "suspended"),
        ],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(accepted.accepted, 2);

    let mut lifecycles = Vec::new();
    let mut receipts = Vec::new();
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    for sandbox_id in [retired_sandbox_id, cleanup_pending_sandbox_id] {
        lifecycles.push(sandbox_lifecycle(&db.pool, sandbox_id).await?);
        if let Some(slot) = WarmPoolStore::lock_reserved_slot(&mut tx, sandbox_id).await? {
            receipts.push((sandbox_id, slot.state.as_str().to_string()));
        }
    }
    tx.rollback().await?;
    assert_eq!(lifecycles, vec!["suspended".to_string(); 2]);
    assert_eq!(
        receipts,
        vec![(cleanup_pending_sandbox_id, "cleanup_pending".to_string())]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_does_not_finalize_api_owned_suspend() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.3")).await?;
    insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;

    // A crash-suspend publish without an accompanying durable snapshot must
    // not finalize: lifecycle stays `suspending` and the execution stays
    // `active`/`running`.
    insta::assert_yaml_snapshot!(sandbox_execution_row(&db.pool, sandbox_id).await?);
    Ok(())
}

/// A restore keeps the previous full marker. The API has claimed another
/// suspend but hasn't committed the new marker or retired generation two.
async fn seed_suspending_restore(pool: &PgPool, node_id: NodeId) -> TestResult<SandboxId> {
    use std::time::Duration;

    use pplx_space_sandbox_test_fixtures::{
        DbTime, ExecutionSeed, Placement, SandboxSeed, seed_execution, seed_sandbox,
    };
    use pplx_space_snapshot_test_fixtures::{DbTime as SnapshotTime, aged};

    let ago = |minutes: u64| DbTime::Ago(Duration::from_secs(60 * minutes));
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: pplx_space_node_model::SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Suspending.into(),
            placement: Placement::OnNode,
            active_node_id: Some(node_id),
            target_node_id: Some(node_id),
            created_at: ago(90),
            placement_changed_at: Some(ago(75)),
            lifecycle_changed_at: ago(66),
            ..Default::default()
        },
    )
    .await?;
    seed_execution(
        pool,
        sandbox_id,
        ExecutionSeed {
            state: "suspended".into(),
            active: false,
            created_at: ago(90),
            updated_at: ago(79),
            terminated_at: Some(ago(79)),
            ..Default::default()
        },
    )
    .await?;
    seed_execution(
        pool,
        sandbox_id,
        ExecutionSeed {
            generation: 2,
            state: "running".into(),
            pod_uid: Some("pod-uid-2".into()),
            pod_ip: Some("100.64.0.30".parse()?),
            created_at: ago(75),
            ..Default::default()
        },
    )
    .await?;
    let prior = insert_ready_suspend_snapshot(pool, sandbox_id, node_id).await?;
    assert_eq!(
        aged::date_snapshot(pool, prior, SnapshotTime::seconds_ago(80 * 60)).await?,
        1
    );
    pin_suspend_snapshot_artifact(pool, sandbox_id, prior).await?;
    Ok(sandbox_id)
}

/// Retention counts newer ready attempts, but publication orders unstamped
/// captures by first registration. Age the catalog clocks to put the suspend
/// outside the grace period, keeping the named captures older than it.
async fn register_prunable_suspend(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    current: LocalArtifactId,
) -> TestResult<SnapshotId> {
    use pplx_space_snapshot_model::SnapshotName;
    use pplx_space_snapshot_test_fixtures::{DbTime, aged};

    let attempt = async |artifact, state, minutes: i64| -> TestResult<SnapshotId> {
        let id = SnapshotId::new();
        register_snapshot(
            pool,
            NewSnapshot::new(
                id,
                sandbox_id,
                SnapshotKind::Full,
                SnapshotState::Creating,
                OrgId::from_uuid(TEST_ORG_ID),
                ExactStorageUri::parse(&format!("s3://space-test/{id}?region=us-east-1"))?,
            )
            .with_source_node_id(Some(node_id))
            .with_artifact(artifact),
        )
        .await?;
        assert_eq!(
            aged::date_snapshot(pool, id, DbTime::seconds_ago(60 * minutes)).await?,
            1
        );
        pplx_space_snapshot_store::upload::finalize_attempt(pool, id, state, None, None)
            .await?
            .ok_or("missing upload attempt")?;
        Ok(id)
    };
    let mut retries = Vec::new();
    for name in ["one", "two", "three"] {
        let capture = SnapshotArtifact::new(
            Some(LocalArtifactId::new()),
            ArtifactKind::Full,
            ArtifactOrigin::Snapshot,
            Some(SnapshotName::parse(name)?),
        )?;
        attempt(capture.clone(), SnapshotState::Failed, 70).await?;
        retries.push(capture);
    }
    let suspend = SnapshotArtifact::new(
        Some(current),
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
    )?;
    let snapshot_id = attempt(suspend, SnapshotState::Ready, 65).await?;
    for capture in retries {
        attempt(capture, SnapshotState::Ready, 64).await?;
    }
    Ok(snapshot_id)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SuspendPublicationOrder {
    BeforeClaim,
    AfterCommit,
    WaitingOnClaim,
}

#[rstest::rstest]
#[case::publication_first(SuspendPublicationOrder::BeforeClaim)]
#[case::committed_claim(SuspendPublicationOrder::AfterCommit)]
#[case::claim_first(SuspendPublicationOrder::WaitingOnClaim)]
#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_cannot_pin_a_deleting_snapshot(
    #[case] order: SuspendPublicationOrder,
) -> TestResult {
    use std::time::Duration;

    use pplx_space_sandbox_store::{fork_source_lifecycle, snapshot_retention_claim};
    use pplx_space_snapshot_store::retention;

    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    register_ready_worker_node(pool, node_id).await?;
    let sandbox_id = seed_suspending_restore(pool, node_id).await?;
    let before = sandbox_row(pool, sandbox_id).await?;
    let previous = before
        .current_local_artifact_id
        .ok_or("missing previous marker")?;
    let current = LocalArtifactId::new();
    let mut published = published_sandbox_state(sandbox_id, "suspended");
    published.execution_generation = Some(2);
    published.pod_uid = Some("pod-uid-2".to_string());
    published.current_local_artifact_id = Some(current.to_string());
    published.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    published.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
    let suspend_claimed_at = before.lifecycle_changed_at.unix_timestamp();
    published.last_used_at = Some(timestamp(suspend_claimed_at - 60));
    published.last_access_at = published.last_used_at;
    published.last_command_at = published.last_used_at;
    published.next_auto_event_at = Some(timestamp(suspend_claimed_at + 7200));
    let service = ClusterApiService::new(pool.clone());
    let publish = async || -> TestResult {
        let mut request = Request::new(PublishNodeStateRequest {
            node_id: node_id.to_string(),
            role: Some(ProtoNodeRole::Worker as i32),
            sandboxes: vec![published.clone()],
            ..Default::default()
        });
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some(([127, 0, 0, 1], 49000).into()),
            });
        let response = service.publish_node_state(request).await?.into_inner();
        assert_eq!(response.sandboxes_accepted, 1);
        Ok(())
    };
    // Publish before upload so the repeated report changes neither activity
    // nor the idle deadline and carries no activation receipt.
    publish().await?;
    let snapshot_id = register_prunable_suspend(pool, sandbox_id, node_id, current).await?;
    let min_age = Some(Duration::from_secs(3600));
    let candidates = retention::candidates(pool, &[snapshot_id], 3, 1, min_age).await?;
    assert_eq!(candidates.len(), 1);
    let publication_first = order == SuspendPublicationOrder::BeforeClaim;
    if publication_first {
        publish().await?;
    }

    // Use retention's store verbs so we can hold its transaction open
    // between the conditional claim and commit.
    let mut claim = pool.begin().await?;
    fork_source_lifecycle::lock_fork_source_lifecycle(&mut *claim, sandbox_id).await?;
    snapshot_retention_claim::lock_snapshot_owner(&mut *claim, snapshot_id, sandbox_id)
        .await?
        .ok_or("missing snapshot owner")?;
    assert_eq!(
        retention::lock_sandbox_snapshot_state(&mut *claim, snapshot_id, sandbox_id)
            .await?
            .as_deref(),
        Some("ready")
    );
    retention::lock_usable_storage_location(&mut *claim, snapshot_id)
        .await?
        .ok_or("missing location")?;
    let safety = retention::claim_safety(&mut *claim, snapshot_id, 3, min_age)
        .await?
        .ok_or("missing candidate")?;
    assert!(safety.floor_ok && safety.age_ok);
    assert_eq!(safety.restore_source_ok, !publication_first);
    if !publication_first {
        assert!(retention::claim(&mut *claim, snapshot_id).await?);
    }
    match order {
        SuspendPublicationOrder::BeforeClaim => claim.rollback().await?,
        SuspendPublicationOrder::AfterCommit => {
            claim.commit().await?;
            publish().await?;
        }
        SuspendPublicationOrder::WaitingOnClaim => {
            // Only the RPC and the claim run in this database. Release the
            // claim once PostgreSQL confirms the RPC is waiting on it.
            let commit_when_blocked = async {
                while !sqlx::query_scalar::<_, bool>(sql!(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted
                      AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
                ))
                .fetch_one(&mut *claim)
                .await?
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                claim.commit().await?;
                TestResult::Ok(())
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::try_join!(publish(), commit_when_blocked)
            })
            .await??;
        }
    }
    let row = sandbox_row(pool, sandbox_id).await?;
    let execution = execution_at(pool, sandbox_id, 2).await?;
    let expected = if publication_first {
        ("suspended", Some(current), false, "suspended")
    } else {
        ("suspending", Some(previous), true, "running")
    };
    assert_eq!(
        (
            row.lifecycle.as_str(),
            row.current_local_artifact_id,
            execution.active,
            execution.state.as_str()
        ),
        expected,
        "prior: {previous}, published: {current}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_accepts_a_ready_copy_of_a_deleting_artifact() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.30")).await?;
    let ready_snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, ready_snapshot_id).await?;
    // A second snapshot of the same artifact, claimed for deletion.
    let deleting_snapshot_id = SnapshotId::new();
    register_snapshot(
        &db.pool,
        NewSnapshot::new(
            deleting_snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            SnapshotState::Ready,
            OrgId::from_uuid(TEST_ORG_ID),
            ExactStorageUri::parse("s3://space-test/deleting-copy?region=us-east-1")?,
        )
        .with_source_node_id(Some(node_id))
        .with_artifact(SnapshotArtifact::new(
            Some(LocalArtifactId::from_uuid(local_artifact_id)),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?),
    )
    .await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let claimed =
        pplx_space_snapshot_store::retention::claim(&mut tx, deleting_snapshot_id).await?;
    tx.commit().await?;
    if !claimed {
        return Err(format!("snapshot {deleting_snapshot_id} was not claimed for deletion").into());
    }
    let mut published = published_sandbox_state(sandbox_id, "suspended");
    published.execution_generation = Some(1);
    published.pod_uid = Some("pod-uid-1".to_string());
    published.current_local_artifact_id = Some(local_artifact_id.to_string());
    published.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    published.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[published]).await?;
    tx.commit().await?;

    let row = sandbox_execution_artifact_row(&db.pool, sandbox_id).await?;
    assert_eq!(row.lifecycle, "suspended");
    assert!(!row.active);
    assert_eq!(row.state, "suspended");
    assert_eq!(
        row.current_local_artifact_id,
        Some(LocalArtifactId::from_uuid(local_artifact_id))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_with_mismatched_execution_identity_preserves_suspend()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.31")).await?;
    let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
    let mut published = published_sandbox_state(sandbox_id, "suspended");
    published.current_local_artifact_id = Some(local_artifact_id.to_string());
    published.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    published.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);

    for (generation, uid) in [(1, "pod-uid-2"), (2, "pod-uid-1")] {
        published.execution_generation = Some(generation);
        published.pod_uid = Some(uid.to_string());
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, std::slice::from_ref(&published)).await?;
        tx.commit().await?;
    }

    // A mismatched execution identity must not finalize: lifecycle stays
    // `suspending` and the execution stays owned (`active`).
    insta::assert_yaml_snapshot!(sandbox_execution_row(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_local_suspend_handoff_records_only_kubernetes_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    let mut published = Vec::new();
    let mut sandboxes = Vec::new();
    for (managed_by, pod_ip) in [("k8s", "100.64.0.32"), ("space", "100.64.0.35")] {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox_with_managed_by(&db.pool, sandbox_id, node_id, "started", managed_by)
            .await?;
        // No writer gives a Direct (`'space'`) row a Kubernetes execution,
        // but without one the execution join already refuses the row, so
        // only this shape tests the `s.managed_by` filter in
        // `pplx_space_sandbox_teardown::observed_status::record_local_suspend_handoffs`.
        insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some(pod_ip)).await?;
        let mut state = published_sandbox_state(sandbox_id, "suspended");
        state.execution_generation = Some(1);
        state.pod_uid = Some("pod-uid-1".to_string());
        state.current_local_artifact_id = Some(Uuid::now_v7().to_string());
        state.current_local_artifact_kind =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
        state.current_local_artifact_origin =
            Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
        published.push(state);
        sandboxes.push((sandbox_id, managed_by == "k8s"));
    }

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &published).await?;
    tx.commit().await?;

    for (sandbox_id, recorded) in sandboxes {
        let handoff =
            desired_state_has(&db.pool, node_id, sandbox_id, SANDBOX_LOCAL_SUSPEND_KEY).await?;
        assert_eq!(handoff, recorded, "sandbox {sandbox_id}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_local_suspend_handoff_clears_once_node_reports_running() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.34")).await?;
    let mut suspended = published_sandbox_state(sandbox_id, "suspended");
    suspended.execution_generation = Some(1);
    suspended.pod_uid = Some("pod-uid-1".to_string());
    suspended.current_local_artifact_id = Some(Uuid::now_v7().to_string());
    suspended.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    suspended.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);
    let mut running = published_sandbox_state(sandbox_id, "running");
    running.execution_generation = Some(1);
    running.pod_uid = Some("pod-uid-1".to_string());

    let mut handoffs = Vec::new();
    for published in [suspended, running] {
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[published]).await?;
        tx.commit().await?;
        let handoff =
            desired_state_has(&db.pool, node_id, sandbox_id, SANDBOX_LOCAL_SUSPEND_KEY).await?;
        handoffs.push(handoff);
    }
    assert_eq!(handoffs, [true, false]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_exact_suspend_recovers_execution_with_cleared_pod_uid() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.33")).await?;
    // The pod watch reports the running pod without its UID.
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        &db.pool,
        sandbox_id,
        1,
        None,
        Some("100.64.0.33"),
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id} kept its pod UID").into());
    }
    let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
    let mut published = published_sandbox_state(sandbox_id, "suspended");
    published.execution_generation = Some(1);
    published.pod_uid = Some("pod-uid-1".to_string());
    published.current_local_artifact_id = Some(local_artifact_id.to_string());
    published.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    published.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[published]).await?;
    tx.commit().await?;

    // The exact-generation match recovers and finalizes the execution:
    // `suspended`/inactive/`suspended` state, with the (now cleared) pod uid
    // no longer blocking convergence.
    insta::assert_yaml_snapshot!(sandbox_execution_row(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_finalizes_committed_suspend() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "suspended", Some("100.64.0.4")).await?;
    let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    pin_suspend_snapshot_artifact(&db.pool, sandbox_id, snapshot_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
    let mut published = published_sandbox_state(sandbox_id, "suspended");
    published.current_local_artifact_id = Some(local_artifact_id.to_string());
    published.current_local_artifact_kind =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32);
    published.current_local_artifact_origin =
        Some(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[published]).await?;
    tx.commit().await?;

    // A committed suspend must finalize AND release placement: `suspended`,
    // `unplaced`, no `active_node_id`, execution inactive/`suspended`. None
    // of these columns are run-varying (the finalization clears the node),
    // so a plain snapshot pins every value.
    insta::assert_yaml_snapshot!(sandbox_execution_placement_row(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_with_mismatched_artifact_preserves_suspend() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    for (kind, origin) in [
        (
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Full,
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Stop,
        ),
        (
            pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk,
            pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend,
        ),
    ] {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
        insert_k8s_execution(&db.pool, sandbox_id, 1, "suspended", Some("100.64.0.5")).await?;
        let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
        pin_suspend_snapshot_artifact(&db.pool, sandbox_id, snapshot_id).await?;
        let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
        let mut published = published_sandbox_state(sandbox_id, "suspended");
        published.current_local_artifact_id = Some(local_artifact_id.to_string());
        published.current_local_artifact_kind = Some(kind as i32);
        published.current_local_artifact_origin = Some(origin as i32);

        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[published]).await?;
        tx.commit().await?;

        // A mismatched artifact (wrong kind or origin) must preserve the
        // in-flight suspend: `suspending`/still-`active` execution, for
        // both mismatch shapes the loop drives.
        insta::assert_yaml_snapshot!(sandbox_execution_row(&db.pool, sandbox_id).await?);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_suspended_node_state_without_committed_artifact_preserves_suspend() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "suspended", Some("100.64.0.5")).await?;
    insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;

    // Without a committed artifact, the suspend cannot finalize: lifecycle
    // stays `suspending` with the execution still `active`.
    insta::assert_yaml_snapshot!(sandbox_execution_row(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_stopped_node_state_does_not_override_api_owned_suspend() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "suspending").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.6")).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let outcome = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "stopped")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(outcome.accepted, 1);
    // A `stopped` node publish must not override an API-owned suspend:
    // lifecycle stays `suspending` and the execution stays `active`/`running`.
    insta::assert_yaml_snapshot!(sandbox_execution_row(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_stopped_sandbox_promotes_central_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_direct_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox_with_managed_by(&db.pool, sandbox_id, node_id, "suspended", "space")
        .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "stopped")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "stopped");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_absent_stopped_space_sandbox_deletes_central_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    // Otherwise identical, but Kubernetes-managed: absence does not delete it.
    let k8s_sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox_with_managed_by(&db.pool, sandbox_id, node_id, "stopped", "space")
        .await?;
    insert_active_sandbox_with_managed_by(&db.pool, k8s_sandbox_id, node_id, "stopped", "k8s")
        .await?;

    insert_pool_slot_receipt(&db.pool, sandbox_id, "bound").await?;
    insert_pool_slot_receipt(&db.pool, k8s_sandbox_id, "bound").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[
            published_sandbox_state(sandbox_id, "stopped"),
            published_sandbox_state(k8s_sandbox_id, "stopped"),
        ],
    )
    .await?;
    tx.commit().await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[
            absent_sandbox_state(sandbox_id),
            absent_sandbox_state(k8s_sandbox_id),
        ],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 2);
    assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
    assert_eq!(pool_slot_receipt_state(&db.pool, sandbox_id).await?, None);
    assert_eq!(
        sandbox_lifecycle(&db.pool, k8s_sandbox_id).await?,
        "stopped"
    );
    assert_eq!(
        pool_slot_receipt_state(&db.pool, k8s_sandbox_id).await?,
        Some("bound".to_owned())
    );
    Ok(())
}

/// A stopped sandbox released from its node once its disk was durable must
/// survive that node reporting it absent, and keep the storage location that
/// makes it restorable. A stopped sandbox with no durable copy is still
/// deleted, so the exemption can't be mistaken for the delete not running.
#[tokio::test(flavor = "current_thread")]
async fn publishing_absent_released_stopped_sandbox_keeps_it_and_its_artifact() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let released_id = SandboxId::new();
    let lost_id = SandboxId::new();
    register_direct_worker_node(&db.pool, node_id).await?;
    for sandbox_id in [released_id, lost_id] {
        insert_active_sandbox_with_managed_by(&db.pool, sandbox_id, node_id, "stopped", "space")
            .await?;
    }
    publish_ready_disk_artifact(
        &db.pool,
        released_id,
        LocalArtifactId::new(),
        &format!("s3://space-test/{released_id}/disk"),
    )
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[
            absent_sandbox_state(released_id),
            absent_sandbox_state(lost_id),
        ],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, released_id).await?, "stopped");
    let mut live_locations = 0;
    for stored in
        pplx_space_snapshot_store::listing::stored_for_sandbox(&db.pool, released_id).await?
    {
        let snapshot = pplx_space_snapshot_store::get(&db.pool, stored.id)
            .await?
            .ok_or_else(|| format!("snapshot {} has no row", stored.id))?;
        if snapshot
            .storage_location()
            .is_some_and(|location| location.orphaned_at().is_none())
        {
            live_locations += 1;
        }
    }
    assert_eq!(live_locations, 1);
    assert!(!sandbox_exists(&db.pool, lost_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publish_sandbox_state_updates_central_last_used_at() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    let original_updated_at = sandbox_updated_at(&db.pool, sandbox_id).await?;

    let mut state = published_sandbox_state(sandbox_id, "started");
    state.last_used_at = Some(timestamp(1_800_000_000));

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;

    let last_used_at = sandbox_last_used_at(&db.pool, sandbox_id)
        .await?
        .expect("last_used_at should be populated");
    assert_eq!(last_used_at.unix_timestamp(), 1_800_000_000);
    let updated_at = sandbox_updated_at(&db.pool, sandbox_id).await?;
    assert_eq!(
        updated_at, original_updated_at,
        "publishing access-only last_used_at must not make the sandbox look structurally updated"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publish_sandbox_state_updates_activity_clocks_without_touching_updated_at() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    let original_updated_at = sandbox_updated_at(&db.pool, sandbox_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(
        sandbox_activity_at(&db.pool, sandbox_id).await?,
        (None, None, None),
        "a report with no activity must leave all three clocks unset"
    );

    let mut state = published_sandbox_state(sandbox_id, "started");
    state.last_access_at = Some(timestamp(1_800_000_000));
    state.last_command_at = Some(timestamp(1_800_000_120));

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;

    let (last_used_at, last_access_at, last_command_at) =
        sandbox_activity_at(&db.pool, sandbox_id).await?;
    assert_eq!(
        last_used_at
            .expect("last_used_at should be populated")
            .unix_timestamp(),
        1_800_000_120
    );
    assert_eq!(
        last_access_at
            .expect("last_access_at should be populated")
            .unix_timestamp(),
        1_800_000_000
    );
    assert_eq!(
        last_command_at
            .expect("last_command_at should be populated")
            .unix_timestamp(),
        1_800_000_120
    );
    let foreign_node = NodeId::new();
    register_ready_worker_node(&db.pool, foreign_node).await?;
    let mut foreign_state = published_sandbox_state(sandbox_id, "started");
    foreign_state.last_used_at = Some(timestamp(1_900_000_000));
    foreign_state.last_access_at = Some(timestamp(1_900_000_000));
    foreign_state.last_command_at = Some(timestamp(1_900_000_000));
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, foreign_node, &[foreign_state]).await?;
    tx.commit().await?;
    assert_eq!(
        sandbox_activity_at(&db.pool, sandbox_id).await?,
        (last_used_at, last_access_at, last_command_at),
        "a foreign publisher cannot advance any of the sandbox's activity clocks"
    );

    let updated_at = sandbox_updated_at(&db.pool, sandbox_id).await?;
    assert_eq!(
        updated_at, original_updated_at,
        "publishing activity clocks must not make the sandbox look structurally updated"
    );
    Ok(())
}

async fn sandbox_idle_deadline(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Option<i64>> {
    Ok(sandbox_record(pool, sandbox_id).await?.next_auto_event_at)
}

/// The publisher's idle deadline is recorded for `getSandbox`'s `expires_at`.
/// A later deadline is recorded only once it has moved a minute, an earlier
/// one at once, a cleared one is cleared, and none of it reads as a change to
/// the sandbox or is taken from another node.
#[tokio::test(flavor = "current_thread")]
async fn publish_sandbox_state_records_the_idle_deadline_without_touching_updated_at() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    let original_updated_at = sandbox_updated_at(&db.pool, sandbox_id).await?;

    for (published, recorded, reason) in [
        (
            Some(1_800_000_000),
            Some(1_800_000_000),
            "a first deadline is recorded",
        ),
        (
            Some(1_800_000_059),
            Some(1_800_000_000),
            "use within the minute is not rewritten",
        ),
        (
            Some(1_800_000_060),
            Some(1_800_000_060),
            "a deadline a minute later is recorded",
        ),
        (
            Some(1_800_000_010),
            Some(1_800_000_010),
            "an earlier deadline is recorded at once",
        ),
        (None, None, "a cleared deadline is cleared"),
    ] {
        let mut state = published_sandbox_state(sandbox_id, "started");
        state.next_auto_event_at = published.map(timestamp);
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[state]).await?;
        tx.commit().await?;
        assert_eq!(
            sandbox_idle_deadline(&db.pool, sandbox_id).await?,
            recorded,
            "{reason}"
        );
    }

    let foreign_node = NodeId::new();
    register_ready_worker_node(&db.pool, foreign_node).await?;
    let mut foreign_state = published_sandbox_state(sandbox_id, "started");
    foreign_state.next_auto_event_at = Some(timestamp(1_900_000_000));
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, foreign_node, &[foreign_state]).await?;
    tx.commit().await?;
    assert_eq!(
        sandbox_idle_deadline(&db.pool, sandbox_id).await?,
        None,
        "a foreign publisher cannot set the sandbox's idle deadline"
    );

    assert_eq!(
        sandbox_updated_at(&db.pool, sandbox_id).await?,
        original_updated_at,
        "publishing an idle deadline must not make the sandbox look updated"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publish_sandbox_state_throttles_central_last_used_at() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut initial = published_sandbox_state(sandbox_id, "started");
    initial.last_used_at = Some(timestamp(1_800_000_000));
    let mut fresh = published_sandbox_state(sandbox_id, "started");
    fresh.last_used_at = Some(timestamp(1_800_000_060));
    let mut newer = published_sandbox_state(sandbox_id, "started");
    newer.last_used_at = Some(timestamp(1_800_000_061));
    let mut older = published_sandbox_state(sandbox_id, "started");
    older.last_used_at = Some(timestamp(1_799_999_000));

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[initial]).await?;
    tx.commit().await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[fresh]).await?;
    tx.commit().await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[newer]).await?;
    tx.commit().await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[older]).await?;
    tx.commit().await?;

    let last_used_at = sandbox_last_used_at(&db.pool, sandbox_id)
        .await?
        .expect("last_used_at should be populated");
    assert_eq!(last_used_at.unix_timestamp(), 1_800_000_061);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_failed_sandbox_marks_central_lifecycle_failed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted =
        publish_sandbox_states(&mut tx, node_id, &[failed_sandbox_state(sandbox_id)]).await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let sandbox_lifecycle = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    let observed = observed_state(&db.pool, sandbox_id).await?;

    assert_eq!(observed.status.as_deref(), Some("failed"));
    assert_eq!(
        observed.failure_reason.as_deref(),
        Some("guest bridge health probe timed out")
    );
    assert_eq!(sandbox_lifecycle, "failed");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_quarantined_sandbox_marks_central_lifecycle_and_records_reason()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted =
        publish_sandbox_states(&mut tx, node_id, &[quarantined_sandbox_state(sandbox_id)]).await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let sandbox_lifecycle = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    let observed_status = observed_state(&db.pool, sandbox_id).await?.status;
    let current = active_quarantine(&db.pool, sandbox_id)
        .await?
        .ok_or("sandbox has no quarantine episode")?;
    let history = quarantine_history(&db.pool, sandbox_id, QUARANTINE_HISTORY_LIMIT).await?;
    let entered = history.first().ok_or("sandbox has no quarantine history")?;

    assert_eq!(observed_status.as_deref(), Some("quarantined"));
    assert_eq!(sandbox_lifecycle, "quarantined");
    assert_eq!(
        current.reason_message.as_deref(),
        Some("sync path found conflicting local artifacts")
    );
    assert_eq!(
        current.reason_code,
        SandboxQuarantineReasonCode::SuspendSnapshotPublicationFailed.as_str()
    );
    assert_eq!(current.source, SandboxQuarantineSource::SbxManager.as_str());
    assert_eq!(
        current.next_action,
        SandboxQuarantineNextAction::RequiresOperatorAttention.as_str()
    );
    assert_eq!(
        entered.action,
        SandboxQuarantineHistoryAction::EnteredQuarantine.as_str()
    );
    assert_eq!(
        entered.message.as_deref(),
        Some("sync path found conflicting local artifacts")
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_unknown_quarantine_reason_downgrades_without_rejecting_batch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let mut state = quarantined_sandbox_state(sandbox_id);
    state.quarantine_reason_code = Some("reason_added_by_newer_node".to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(&mut tx, node_id, &[state]).await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let lifecycle = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    let quarantine = active_quarantine(&db.pool, sandbox_id)
        .await?
        .ok_or("sandbox has no quarantine episode")?;
    assert_eq!(lifecycle, "quarantined");
    assert_eq!(
        quarantine.source,
        SandboxQuarantineSource::NodeStatePublish.as_str()
    );
    assert_eq!(
        quarantine.reason_code,
        SandboxQuarantineReasonCode::NodePublishedQuarantined.as_str()
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_inventory_recovers_pause_failed_quarantine_to_reported_lifecycle() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;

    for target_state in ["started", "paused"] {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
        let mut quarantined = quarantined_sandbox_state(sandbox_id);
        quarantined.quarantine_reason_code =
            Some(SandboxQuarantineReasonCode::PauseFailed.to_string());
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
        tx.commit().await?;

        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let outcome = publish_sandbox_states(
            &mut tx,
            node_id,
            &[published_sandbox_state(sandbox_id, target_state)],
        )
        .await?;
        tx.commit().await?;
        assert_eq!(outcome.post_commit_events.len(), 1);

        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let replay = publish_sandbox_states(
            &mut tx,
            node_id,
            &[published_sandbox_state(sandbox_id, target_state)],
        )
        .await?;
        tx.commit().await?;
        assert!(replay.post_commit_events.is_empty());

        let recovery = quarantine_history(&db.pool, sandbox_id, QUARANTINE_HISTORY_LIMIT)
            .await?
            .into_iter()
            .find(|entry| {
                [
                    SandboxQuarantineHistoryAction::RecoveredToStarted.as_str(),
                    SandboxQuarantineHistoryAction::RecoveredToPaused.as_str(),
                ]
                .contains(&entry.action.as_str())
            });
        let recovered = (
            sandbox_lifecycle(&db.pool, sandbox_id).await?,
            observed_state(&db.pool, sandbox_id).await?.failure_reason,
            recovery.as_ref().map(|entry| entry.action.clone()),
            recovery.as_ref().map(|entry| entry.source.clone()),
            recovery
                .as_ref()
                .and_then(|entry| entry.reason_code.clone()),
            recovery
                .as_ref()
                .and_then(|entry| entry.next_action.clone()),
            active_quarantine(&db.pool, sandbox_id).await?.is_none(),
        );
        let expected_action = match target_state {
            "started" => SandboxQuarantineHistoryAction::RecoveredToStarted.as_str(),
            "paused" => SandboxQuarantineHistoryAction::RecoveredToPaused.as_str(),
            _ => unreachable!(),
        };
        assert_eq!(
            recovered,
            (
                target_state.to_string(),
                None,
                Some(expected_action.to_string()),
                Some(SandboxQuarantineSource::NodeStatePublish.to_string()),
                Some(SandboxQuarantineReasonCode::PauseFailed.to_string()),
                None,
                true,
            )
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_inventory_only_recovers_sbx_manager_pause_failed_quarantines() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let other_node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    register_ready_worker_node(&db.pool, other_node_id).await?;

    for (source, reason_code, owner_node_id, reported_status) in [
        (
            SandboxQuarantineSource::SbxManager,
            SandboxQuarantineReasonCode::SuspendSnapshotPublicationFailed,
            node_id,
            "started",
        ),
        (
            SandboxQuarantineSource::NodeStatePublish,
            SandboxQuarantineReasonCode::PauseFailed,
            node_id,
            "started",
        ),
        (
            SandboxQuarantineSource::SbxManager,
            SandboxQuarantineReasonCode::PauseFailed,
            other_node_id,
            "started",
        ),
    ] {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox(&db.pool, sandbox_id, owner_node_id, "started").await?;
        let mut quarantined = quarantined_sandbox_state(sandbox_id);
        quarantined.quarantine_reason_code = Some(reason_code.to_string());
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, owner_node_id, &[quarantined]).await?;
        tx.commit().await?;
        // The `node_state_publish` case is the only test of the `qs.source`
        // filter in `lock_pause_failed_recovery_candidates`
        // (crates/l30_storage/sandbox/store/src/quarantine_publication.rs:71).
        // No writer is known to store a `pause_failed` episode with that
        // source, so it stays a raw UPDATE; for the other cases it rewrites
        // the source the publication already wrote.
        sqlx::query(sql!(
            "UPDATE sandbox_quarantine_state
                SET source = $2
              WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .bind(source.as_str())
        .execute(&db.pool)
        .await?;
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let outcome = publish_sandbox_states(
            &mut tx,
            node_id,
            &[published_sandbox_state(sandbox_id, reported_status)],
        )
        .await?;
        tx.commit().await?;
        assert!(outcome.post_commit_events.is_empty());

        assert_eq!(
            sandbox_lifecycle(&db.pool, sandbox_id).await?,
            "quarantined"
        );
    }
    Ok(())
}

/// A pause-failed row whose stored lifecycle is a padded `Quarantined` is
/// skipped, not fatal: `PublishNodeState` succeeds, the canonical row in the
/// same publication recovers, and the padded row keeps its lifecycle text and
/// quarantine while its observation still records the published state.
#[tokio::test(flavor = "current_thread")]
async fn node_publish_recovers_pause_failed_rows_past_a_non_canonical_one() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;

    let canonical = SandboxId::new();
    let padded = SandboxId::new();
    for sandbox_id in [canonical, padded] {
        insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
        let mut quarantined = quarantined_sandbox_state(sandbox_id);
        quarantined.quarantine_reason_code =
            Some(SandboxQuarantineReasonCode::PauseFailed.to_string());
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
        tx.commit().await?;
    }
    pplx_space_sandbox_test_fixtures::other_release::unrecognized_lifecycle(
        &db.pool,
        padded,
        " Quarantined",
    )
    .await?;

    let mut request = Request::new(PublishNodeStateRequest {
        node_id: node_id.to_string(),
        role: Some(ProtoNodeRole::Worker as i32),
        sandboxes: vec![
            published_sandbox_state(padded, "started"),
            published_sandbox_state(canonical, "started"),
        ],
        ..PublishNodeStateRequest::default()
    });
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
        });
    let service = ClusterApiService::new(db.pool.clone());
    Box::pin(service.publish_node_state(request)).await?;

    let state = async |sandbox_id: SandboxId| -> TestResult<(String, String, bool, Vec<String>)> {
        let mut history =
            quarantine_history(&db.pool, sandbox_id, QUARANTINE_HISTORY_LIMIT).await?;
        history.sort_by(|a, b| (a.occurred_at, &a.action).cmp(&(b.occurred_at, &b.action)));
        Ok((
            sandbox_lifecycle(&db.pool, sandbox_id).await?,
            observed_state(&db.pool, sandbox_id)
                .await?
                .status
                .ok_or("observed state has no status")?,
            active_quarantine(&db.pool, sandbox_id).await?.is_some(),
            history.into_iter().map(|entry| entry.action).collect(),
        ))
    };
    let entered = SandboxQuarantineHistoryAction::EnteredQuarantine
        .as_str()
        .to_owned();
    assert_eq!(
        state(canonical).await?,
        (
            "started".to_owned(),
            "started".to_owned(),
            false,
            vec![
                entered.clone(),
                SandboxQuarantineHistoryAction::RecoveredToStarted
                    .as_str()
                    .to_owned(),
            ],
        )
    );
    assert_eq!(
        state(padded).await?,
        (
            " Quarantined".to_owned(),
            "started".to_owned(),
            true,
            vec![entered],
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn recovery_receipt_converges_each_safe_pre_resume_failure_to_suspended() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    for reason_code in [
        SandboxQuarantineReasonCode::RestoreFirecrackerLaunchFailed,
        SandboxQuarantineReasonCode::RestorePrepareFailed,
        SandboxQuarantineReasonCode::RestoreSpacedHostLaunchFailed,
        SandboxQuarantineReasonCode::OrphanedSandboxRowMissing,
    ] {
        let sandbox_id = SandboxId::new();
        insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
        insert_k8s_execution(&db.pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
        let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
        let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
        if reason_code != SandboxQuarantineReasonCode::OrphanedSandboxRowMissing {
            pin_suspend_snapshot_artifact(&db.pool, sandbox_id, snapshot_id).await?;
        }

        let mut quarantined = quarantined_sandbox_state(sandbox_id);
        quarantined.quarantine_reason_code = Some(reason_code.to_string());
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
        tx.commit().await?;
        let receipt_id = active_quarantine(&db.pool, sandbox_id)
            .await?
            .ok_or("sandbox has no quarantine episode")?
            .quarantine_id;
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(
            &mut tx,
            node_id,
            &[recovered_suspended_state(
                sandbox_id,
                receipt_id,
                7,
                None,
                reason_code,
                LocalArtifactId::from_uuid(local_artifact_id),
            )],
        )
        .await?;
        tx.commit().await?;

        assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "suspended");
        let quarantine_exists = active_quarantine(&db.pool, sandbox_id).await?.is_some();
        assert!(!quarantine_exists);
        let history_action = quarantine_history(&db.pool, sandbox_id, QUARANTINE_HISTORY_LIMIT)
            .await?
            .into_iter()
            .find(|entry| entry.id == receipt_id)
            .ok_or("the receipt left no history entry")?
            .action;
        assert_eq!(
            history_action,
            SandboxQuarantineHistoryAction::RecoveredToSuspended.as_str()
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn recovery_plan_binds_node_episode_generation_and_exact_artifact() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 11, "running", Some("100.64.0.11")).await?;
    let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
    pin_suspend_snapshot_artifact(&db.pool, sandbox_id, snapshot_id).await?;

    let reason_code = SandboxQuarantineReasonCode::RestorePrepareFailed;
    let mut quarantined = quarantined_sandbox_state(sandbox_id);
    quarantined.quarantine_reason_code = Some(reason_code.to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
    tx.commit().await?;
    let quarantine_id = active_quarantine(&db.pool, sandbox_id)
        .await?
        .ok_or("sandbox has no quarantine episode")?
        .quarantine_id;

    let service = ClusterApiService::new(db.pool.clone());
    let plan = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await?
        .into_inner();
    let source = plan.suspend_snapshot.expect("suspend snapshot plan");

    assert_eq!(plan.recovery_id, quarantine_id.to_string());
    assert_eq!(plan.execution_generation, 11);
    assert_eq!(plan.reason_code, reason_code.as_str());
    assert_eq!(source.snapshot_id, snapshot_id.to_string());
    assert_eq!(source.local_artifact_id, local_artifact_id.to_string());

    // Without the marker the orphan reason falls back to the snapshot taken
    // before the quarantine, while no activity is newer than it.
    set_local_artifact(&db.pool, sandbox_id, None, ArtifactOrigin::Suspend).await?;
    let orphan_reason = SandboxQuarantineReasonCode::OrphanedSandboxRowMissing;
    set_quarantine_reason(&db.pool, sandbox_id, orphan_reason.as_str()).await?;
    let fallback = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await?
        .into_inner();
    let fallback_source = fallback.suspend_snapshot.expect("fallback snapshot plan");
    assert_eq!(fallback.recovery_id, quarantine_id.to_string());
    assert_eq!(fallback.reason_code, orphan_reason.as_str());
    assert_eq!(fallback_source.snapshot_id, snapshot_id.to_string());
    assert_eq!(
        fallback_source.local_artifact_id,
        local_artifact_id.to_string()
    );

    record_command_after_snapshot(&db.pool, node_id, sandbox_id, snapshot_id).await?;
    let stale = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("fallback must not rewind activity newer than the snapshot");
    assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn recovery_plan_preserves_known_rejection_distinctions() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let other_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    register_ready_worker_node(&db.pool, other_node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 11, "running", Some("100.64.0.11")).await?;
    let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    pin_suspend_snapshot_artifact(&db.pool, sandbox_id, snapshot_id).await?;
    let service = ClusterApiService::new(db.pool.clone());

    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let no_quarantine = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("recovery requires an active central quarantine");
    assert_eq!(no_quarantine.code(), tonic::Code::FailedPrecondition);
    assert!(
        no_quarantine
            .message()
            .contains("has no active quarantine on this node")
    );
    assert_quarantine_recovery_rejection_cause(counters.finish(), "no_active_quarantine");

    let mut quarantined = quarantined_sandbox_state(sandbox_id);
    quarantined.quarantine_reason_code =
        Some(SandboxQuarantineReasonCode::RestorePrepareFailed.to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
    tx.commit().await?;

    // Each call below fails the first plan check its state breaks. The
    // reason and artifact cases run in the plan's order, each removing the
    // previous case's defect and adding its own. The no-execution and
    // unplaced cases come last and add their defect to the artifact one,
    // because the plan checks them before all of those.
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let wrong_node = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(other_node_id, sandbox_id))
        .await
        .expect_err("a different node must not receive recovery authority");
    assert_eq!(wrong_node.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        wrong_node.message(),
        no_quarantine.message(),
        "the lookup is not scoped to the requesting node, so a node probing sandbox \
         ids must not be able to tell a real quarantine on another node from a \
         sandbox with no quarantine; only the cause counter may"
    );
    assert_quarantine_recovery_rejection_cause(counters.finish(), "wrong_node");

    // A reason a newer release wrote, left by a rollback.
    set_quarantine_reason(&db.pool, sandbox_id, "future_reason").await?;
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let unsupported_reason = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("unknown quarantine reasons must not receive recovery authority");
    assert_eq!(unsupported_reason.code(), tonic::Code::FailedPrecondition);
    assert_quarantine_recovery_rejection_cause(counters.finish(), "unsupported_reason");

    set_quarantine_reason(
        &db.pool,
        sandbox_id,
        SandboxQuarantineReasonCode::PauseFailed.as_str(),
    )
    .await?;
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let not_recoverable = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("non-recoverable reasons must not receive recovery authority");
    assert_eq!(not_recoverable.code(), tonic::Code::FailedPrecondition);
    assert_quarantine_recovery_rejection_cause(counters.finish(), "not_automatically_recoverable");

    set_quarantine_reason(
        &db.pool,
        sandbox_id,
        SandboxQuarantineReasonCode::RestorePrepareFailed.as_str(),
    )
    .await?;
    set_local_artifact(&db.pool, sandbox_id, None, ArtifactOrigin::Suspend).await?;
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let no_exact_artifact = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("exact-artifact policy requires an exact local identity");
    assert_eq!(no_exact_artifact.code(), tonic::Code::FailedPrecondition);
    assert!(
        no_exact_artifact
            .message()
            .contains("has no exact suspend artifact identity")
    );
    assert_quarantine_recovery_rejection_cause(counters.finish(), "no_exact_suspend_artifact");

    // The marker names an artifact the control plane registered no snapshot
    // of, so nothing locates its bytes.
    set_local_artifact(
        &db.pool,
        sandbox_id,
        Some((LocalArtifactId::new(), ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let no_snapshot = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("an exact artifact no snapshot was registered for is not recoverable");
    assert_eq!(no_snapshot.code(), tonic::Code::FailedPrecondition);
    assert_quarantine_recovery_rejection_cause(counters.finish(), "no_compatible_snapshot");

    if !pplx_space_sandbox_store::k8s_executions::retire::finish_active(
        &db.pool, sandbox_id, "failed",
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id} had no active execution to retire").into());
    }
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let no_execution = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("recovery requires a current execution generation fence");
    assert_eq!(no_execution.code(), tonic::Code::FailedPrecondition);
    assert!(no_execution.message().contains("has no active execution"));
    assert_quarantine_recovery_rejection_cause(counters.finish(), "no_active_execution");

    // Composed: no active execution *and* a foreign caller. Every rejection after
    // the ownership check may carry its own message, and that is only safe because
    // ownership is checked first — so a foreign node must still see the uniform
    // message here, not learn that this sandbox exists and lost its execution.
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let wrong_node_without_execution = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(other_node_id, sandbox_id))
        .await
        .expect_err("a different node must not receive recovery authority");
    assert_eq!(
        wrong_node_without_execution.message(),
        no_quarantine.message(),
        "the ownership check has to run before every rejection that carries its own \
         message, or those messages become the oracle the uniform one closes"
    );
    assert_quarantine_recovery_rejection_cause(counters.finish(), "wrong_node");

    // The pod teardown that retired the execution unplaces the row.
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let unplaced =
        pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown(&mut tx, sandbox_id)
            .await?;
    tx.commit().await?;
    if !unplaced {
        return Err(format!("sandbox {sandbox_id} was not unplaced").into());
    }
    let counters = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let no_active_node = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("an unplaced sandbox must not receive recovery authority");
    assert_eq!(no_active_node.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        no_active_node.message(),
        no_quarantine.message(),
        "an unplaced sandbox must be indistinguishable on the wire from one with no \
         quarantine at all; only the rejection-cause counter may tell them apart"
    );
    assert_quarantine_recovery_rejection_cause(counters.finish(), "no_active_node");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn pre_quarantine_recovery_ignores_only_failed_retry_of_same_artifact() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 12, "running", Some("100.64.0.12")).await?;
    let ready_snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, ready_snapshot_id).await?;
    // A failed retry of the same artifact, after the ready snapshot.
    insert_failed_suspend_snapshot(
        &db.pool,
        sandbox_id,
        node_id,
        LocalArtifactId::from_uuid(local_artifact_id),
    )
    .await?;

    let reason_code = SandboxQuarantineReasonCode::OrphanedSandboxRowMissing;
    let mut quarantined = quarantined_sandbox_state(sandbox_id);
    quarantined.quarantine_reason_code = Some(reason_code.to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
    tx.commit().await?;
    let service = ClusterApiService::new(db.pool.clone());

    let plan = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await?
        .into_inner();
    assert_eq!(
        plan.suspend_snapshot
            .expect("recovery snapshot")
            .snapshot_id,
        ready_snapshot_id.to_string()
    );

    // A newer failed snapshot of different bytes.
    insert_failed_suspend_snapshot(&db.pool, sandbox_id, node_id, LocalArtifactId::new()).await?;

    let error = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("a newer failed snapshot for different bytes must remain ambiguous");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn recovery_plan_supports_current_legacy_snapshot_without_artifact_identity() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 12, "running", Some("100.64.0.12")).await?;
    let snapshot_id = insert_ready_legacy_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;

    let reason_code = SandboxQuarantineReasonCode::OrphanedSandboxRowMissing;
    let mut quarantined = quarantined_sandbox_state(sandbox_id);
    quarantined.quarantine_reason_code = Some(reason_code.to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
    tx.commit().await?;

    let service = ClusterApiService::new(db.pool.clone());
    let plan = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await?
        .into_inner();
    let source = plan.suspend_snapshot.expect("legacy suspend snapshot plan");

    assert_eq!(plan.execution_generation, 12);
    assert_eq!(plan.reason_code, reason_code.as_str());
    assert_eq!(source.snapshot_id, snapshot_id.to_string());
    assert_eq!(source.local_artifact_id, "");
    assert_eq!(source.storage_uri, LEGACY_SUSPEND_SNAPSHOT_URI);

    record_command_after_snapshot(&db.pool, node_id, sandbox_id, snapshot_id).await?;
    let stale = service
        .get_quarantine_recovery_plan(quarantine_recovery_plan_request(node_id, sandbox_id))
        .await
        .expect_err("legacy recovery must not rewind activity newer than the snapshot");
    assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn legacy_recovery_receipt_converges_orphan_quarantine_to_suspended() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 13, "running", Some("100.64.0.13")).await?;
    insert_ready_legacy_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;

    let mut quarantined = quarantined_sandbox_state(sandbox_id);
    quarantined.quarantine_reason_code =
        Some(SandboxQuarantineReasonCode::OrphanedSandboxRowMissing.to_string());
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[quarantined]).await?;
    tx.commit().await?;
    let receipt_id = active_quarantine(&db.pool, sandbox_id)
        .await?
        .ok_or("sandbox has no quarantine episode")?
        .quarantine_id;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        node_id,
        &[recovered_legacy_suspended_state(sandbox_id, receipt_id, 13)],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let record = sandbox_row(&db.pool, sandbox_id).await?;
    assert_eq!(record.lifecycle, SandboxLifecycle::Suspended.as_str());
    assert_eq!(record.current_local_artifact_id, None);
    assert!(active_quarantine(&db.pool, sandbox_id).await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unfenced_recovery_receipt_preserves_new_restore_without_blocking_ordinary_suspend()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 7, "creating", None).await?;
    claim_legacy_resident_attempt(&db.pool, sandbox_id, 7, Uuid::now_v7()).await?;
    let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
    let local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
    pin_suspend_snapshot_artifact(&db.pool, sandbox_id, snapshot_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[recovered_suspended_state(
            sandbox_id,
            Uuid::now_v7(),
            7,
            None,
            SandboxQuarantineReasonCode::RestorePrepareFailed,
            LocalArtifactId::from_uuid(local_artifact_id),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "restoring");
    let active_generation = debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.active)
        .ok_or("sandbox has no active execution")?
        .generation;
    assert_eq!(active_generation, 7);

    let missed_quarantine_id = SandboxId::new();
    let missed_receipt_id = Uuid::now_v7();
    insert_active_sandbox(&db.pool, missed_quarantine_id, node_id, "restoring").await?;
    insert_k8s_execution(
        &db.pool,
        missed_quarantine_id,
        9,
        "running",
        Some("100.64.0.9"),
    )
    .await?;
    let snapshot_id =
        insert_ready_suspend_snapshot(&db.pool, missed_quarantine_id, node_id).await?;
    let missed_local_artifact_id = snapshot_local_artifact_id(&db.pool, snapshot_id).await?;
    pin_suspend_snapshot_artifact(&db.pool, missed_quarantine_id, snapshot_id).await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[recovered_suspended_state(
            missed_quarantine_id,
            missed_receipt_id,
            9,
            None,
            SandboxQuarantineReasonCode::RestorePrepareFailed,
            LocalArtifactId::from_uuid(missed_local_artifact_id),
        )],
    )
    .await?;
    tx.commit().await?;
    assert_eq!(
        sandbox_lifecycle(&db.pool, missed_quarantine_id).await?,
        "restoring",
        "a recovery receipt without an exact central quarantine authority must be ignored"
    );

    let ordinary_id = SandboxId::new();
    insert_active_sandbox(&db.pool, ordinary_id, node_id, "started").await?;
    insert_k8s_execution(&db.pool, ordinary_id, 3, "running", Some("100.64.0.8")).await?;
    let ordinary_snapshot_id =
        insert_ready_suspend_snapshot(&db.pool, ordinary_id, node_id).await?;
    let ordinary_local_artifact_id =
        snapshot_local_artifact_id(&db.pool, ordinary_snapshot_id).await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[recovered_suspended_state(
            ordinary_id,
            Uuid::now_v7(),
            3,
            None,
            SandboxQuarantineReasonCode::RestorePrepareFailed,
            LocalArtifactId::from_uuid(ordinary_local_artifact_id),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, ordinary_id).await?, "suspended");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn forward_compatible_transition_reason_does_not_wedge_rollback_or_healthy_sibling()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let malformed_id = SandboxId::new();
    let healthy_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, malformed_id, node_id, "stopped").await?;
    insert_active_sandbox(&db.pool, healthy_id, node_id, "started").await?;
    insert_k8s_execution(&db.pool, malformed_id, 7, "creating", None).await?;

    let activation_attempt_id = Uuid::now_v7();
    claim_legacy_resident_attempt(&db.pool, malformed_id, 7, activation_attempt_id).await?;
    let mut malformed = activation_rollback_state(
        malformed_id,
        Uuid::now_v7(),
        "stopped",
        7,
        activation_attempt_id,
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
    );
    malformed.transition_receipt.as_mut().unwrap().reason_code =
        "reason_added_by_newer_worker".to_string();
    let mut malformed_core = published_sandbox_state(SandboxId::new(), "started");
    malformed_core.pid = Some(u32::MAX);
    let healthy = published_sandbox_state(healthy_id, "started");
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let outcome =
        publish_sandbox_states(&mut tx, node_id, &[malformed, malformed_core, healthy]).await?;
    tx.commit().await?;

    assert_eq!(outcome.accepted, 3);
    let still_active = execution_at(&db.pool, malformed_id, 7).await?.active;
    assert!(
        !still_active,
        "an unknown diagnostic reason must not make an otherwise fenced rollback unconsumable"
    );
    assert_eq!(sandbox_lifecycle(&db.pool, healthy_id).await?, "started");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn degraded_publication_updates_presence_and_state_without_erasing_richer_observation()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;

    let initial = published_sandbox_state(sandbox_id, "started");
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[initial]).await?;
    tx.commit().await?;

    let degraded = PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some("suspended".to_string()),
        state_degraded: true,
        ..PublishedSandboxState::default()
    };
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let outcome = publish_sandbox_states(&mut tx, node_id, &[degraded]).await?;
    tx.commit().await?;
    assert_eq!(outcome.accepted, 1);

    let observed = observed_state(&db.pool, sandbox_id).await?;
    assert_eq!(
        (
            observed.status,
            observed.template,
            observed.image_hash,
            observed.snapshots_enabled,
            observed.missing_publish_count,
        ),
        (
            Some("suspended".to_string()),
            Some("app-runtime".to_string()),
            Some("sha256:test".to_string()),
            true,
            0,
        )
    );
    Ok(())
}

#[rstest::rstest]
#[case::retirement_disabled(AbandonedRestoreRetirement::Disabled)]
#[case::retirement_enabled(AbandonedRestoreRetirement::Enabled)]
#[tokio::test(flavor = "current_thread")]
async fn activation_rollback_receipts_converge_stable_targets_with_attempt_fence(
    #[case] retirement: AbandonedRestoreRetirement,
) -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;

    // A rollback to `suspended` retires its execution as `replaced`, which the
    // backup fence refuses a capture of, only with abandoned-restore
    // retirement enabled, for a row still `restoring` that isn't an evacuation
    // restore, whose execution the restore created, and whose restore
    // selection is proven to choose a durable pre-restore snapshot; otherwise
    // a capture may be the sandbox's only copy, so the execution reads
    // `suspended`. A row another writer already moved off `restoring` no
    // longer dates the restore, so its snapshot proves nothing.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Source {
        /// No snapshot: nothing proves a pre-restore source.
        Missing,
        /// A durable pre-restore snapshot, and an execution and pod placement
        /// the restore made after entering `restoring`.
        Durable,
        /// As `Durable`, but the execution predates the restore, which
        /// reused it.
        DurableReusedExecution,
        /// As `Durable`, on an evacuation restore.
        DurableEvacuation,
        /// As `Durable`, with the row's artifact marker naming the snapshot's
        /// artifact, so the exact-artifact branch of the proof decides.
        DurableMarked,
        /// As `Durable`, but the marker names a newer artifact the control
        /// plane holds no durable snapshot of. The older durable snapshot
        /// isn't that artifact, so it proves nothing.
        MarkedWithoutBackup,
    }
    const REPLACED_IF_ENABLED: &str = "replaced if retirement is enabled";
    for (target, central_lifecycle, reason_code, source, execution_state_after) in [
        (
            "created",
            "created",
            SandboxQuarantineReasonCode::CreateInterrupted,
            Source::Missing,
            "replaced",
        ),
        (
            "stopped",
            "stopped",
            SandboxQuarantineReasonCode::ColdActivationInterrupted,
            Source::Missing,
            "replaced",
        ),
        (
            "suspended",
            "restoring",
            SandboxQuarantineReasonCode::RestoreActivationInterrupted,
            Source::Durable,
            REPLACED_IF_ENABLED,
        ),
        (
            "suspended",
            "restoring",
            SandboxQuarantineReasonCode::RestorePrepareFailed,
            Source::Missing,
            "suspended",
        ),
        (
            "suspended",
            "suspended",
            SandboxQuarantineReasonCode::RestoreActivationInterrupted,
            Source::Durable,
            "suspended",
        ),
        (
            "suspended",
            "restoring",
            SandboxQuarantineReasonCode::RestoreActivationInterrupted,
            Source::DurableReusedExecution,
            "suspended",
        ),
        (
            "suspended",
            "restoring",
            SandboxQuarantineReasonCode::RestoreActivationInterrupted,
            Source::DurableEvacuation,
            "suspended",
        ),
        (
            "suspended",
            "restoring",
            SandboxQuarantineReasonCode::RestoreActivationInterrupted,
            Source::DurableMarked,
            REPLACED_IF_ENABLED,
        ),
        (
            "suspended",
            "restoring",
            SandboxQuarantineReasonCode::RestoreActivationInterrupted,
            Source::MarkedWithoutBackup,
            "suspended",
        ),
    ] {
        let sandbox_id = SandboxId::new();
        if source == Source::Missing {
            insert_active_sandbox(&db.pool, sandbox_id, node_id, central_lifecycle).await?;
            insert_k8s_execution(&db.pool, sandbox_id, 7, "creating", Some("100.64.0.7")).await?;
        } else {
            // In this order: the durable snapshot, the restore's transition, a
            // stamp of the placement clock, then the execution the restore
            // creates (a reused one is created before the claim).
            let pre_restore = if source == Source::DurableEvacuation {
                "started"
            } else {
                "suspended"
            };
            insert_active_sandbox(&db.pool, sandbox_id, node_id, pre_restore).await?;
            let snapshot_id = insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;
            match source {
                Source::DurableEvacuation => {
                    restore_as_evacuation(&db.pool, sandbox_id, node_id).await?;
                }
                Source::DurableReusedExecution => {
                    insert_k8s_execution(&db.pool, sandbox_id, 7, "creating", Some("100.64.0.7"))
                        .await?;
                    claim_user_restore(&db.pool, sandbox_id).await?;
                }
                _ => {
                    claim_user_restore(&db.pool, sandbox_id).await?;
                    if central_lifecycle == "suspended" {
                        // Another writer took the row back off `restoring`.
                        let mut tx = Db::from(db.pool.clone()).begin().await?;
                        pplx_space_sandbox_store::restore_lease::revert_restore_claim_lifecycle(
                            &mut tx, sandbox_id,
                        )
                        .await?;
                        tx.commit().await?;
                    }
                }
            }
            let seeded = sandbox_lifecycle(&db.pool, sandbox_id).await?;
            if seeded != central_lifecycle {
                return Err(format!("sandbox {sandbox_id} was seeded {seeded}").into());
            }
            // Stands in for the placement of the restore's pod, which stamps
            // the placement clock on the node the row already names.
            pplx_space_sandbox_store::create::record_created_placement(
                &db.pool, sandbox_id, node_id,
            )
            .await?;
            let marker = match source {
                Source::DurableMarked => {
                    Some(snapshot_local_artifact_id(&db.pool, snapshot_id).await?)
                }
                Source::MarkedWithoutBackup => Some(Uuid::now_v7()),
                _ => None,
            };
            if let Some(marker) = marker {
                set_local_artifact(
                    &db.pool,
                    sandbox_id,
                    Some((LocalArtifactId::from_uuid(marker), ArtifactKind::Full)),
                    ArtifactOrigin::Suspend,
                )
                .await?;
            }
            if source != Source::DurableReusedExecution {
                insert_k8s_execution(&db.pool, sandbox_id, 7, "creating", Some("100.64.0.7"))
                    .await?;
            }
        }

        let activation_attempt_id = Uuid::now_v7();
        claim_legacy_resident_attempt(&db.pool, sandbox_id, 7, activation_attempt_id).await?;
        let receipt = activation_rollback_state(
            sandbox_id,
            Uuid::now_v7(),
            target,
            7,
            activation_attempt_id,
            reason_code,
        );
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let outcome = publish_sandbox_states_with_retirement(
            &mut tx,
            node_id,
            std::slice::from_ref(&receipt),
            retirement,
        )
        .await?;
        tx.commit().await?;
        assert_eq!(outcome.post_commit_events.len(), 1);
        assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, target);
        let record = sandbox_record(&db.pool, sandbox_id).await?;
        assert_eq!(record.placement, "unplaced");
        assert!(record.active_node_id.is_none());
        assert_eq!(record.target_node_id, Some(node_id));
        let execution = execution_at(&db.pool, sandbox_id, 7).await?;
        let (active, execution_state, pod_ip) =
            (execution.active, execution.state, execution.pod_ip);
        assert!(!active);
        let expected_state = match execution_state_after {
            REPLACED_IF_ENABLED if retirement.is_enabled() => "replaced",
            REPLACED_IF_ENABLED => "suspended",
            state => state,
        };
        assert_eq!(
            execution_state, expected_state,
            "{reason_code} {source:?} {retirement:?}"
        );
        // A retirement clears the placement clock the restore's pod set,
        // so the suspended selector still takes the pre-restore snapshot.
        if source != Source::Missing {
            let placement_cleared = record.placement_changed_at.is_none();
            assert_eq!(
                placement_cleared,
                expected_state == "replaced",
                "{reason_code} {source:?} {retirement:?}"
            );
        }
        assert!(pod_ip.is_none());

        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let replay =
            publish_sandbox_states_with_retirement(&mut tx, node_id, &[receipt], retirement)
                .await?;
        tx.commit().await?;
        assert!(replay.post_commit_events.is_empty());
    }

    let stale_id = SandboxId::new();
    insert_active_sandbox(&db.pool, stale_id, node_id, "stopped").await?;
    insert_k8s_execution(&db.pool, stale_id, 7, "creating", None).await?;
    let current_attempt_id = Uuid::now_v7();
    claim_legacy_resident_attempt(&db.pool, stale_id, 7, current_attempt_id).await?;
    let stale_receipt = activation_rollback_state(
        stale_id,
        Uuid::now_v7(),
        "stopped",
        7,
        Uuid::now_v7(),
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let outcome = publish_sandbox_states(&mut tx, node_id, &[stale_receipt]).await?;
    tx.commit().await?;
    assert!(outcome.post_commit_events.is_empty());
    assert_eq!(sandbox_lifecycle(&db.pool, stale_id).await?, "stopped");
    let newer_execution_active = execution_at(&db.pool, stale_id, 7).await?.active;
    assert!(newer_execution_active);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_publish_applies_completion_after_same_transaction_lifecycle_projection() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let activation_attempt_id = Uuid::now_v7();
    let route_activation_id = Uuid::now_v7();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let policy = AutoLifecyclePolicy {
        condition_sets: [(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]
        .into(),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: 900,
            action: AutoLifecycleIdleAction::Delete,
        }],
        ..Default::default()
    };
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    if !pplx_space_sandbox_store::set_auto_lifecycle_policy(&db.pool, sandbox_id, &policy).await? {
        return Err(format!("sandbox {sandbox_id} took no auto-lifecycle policy").into());
    }
    insert_k8s_execution(&db.pool, sandbox_id, 7, "creating", Some("100.64.0.7")).await?;
    // The route a legacy Wake published, then a later attempt holding the
    // fence, on the pod's Kubernetes node.
    claim_legacy_resident_attempt(&db.pool, sandbox_id, 7, route_activation_id).await?;
    publish_legacy_resident_route(&db.pool, sandbox_id, 7, route_activation_id).await?;
    claim_published_route_attempt(
        &db.pool,
        sandbox_id,
        7,
        activation_attempt_id,
        ACTIVATION_ATTEMPT_LEASE_SECS,
    )
    .await?;
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_node_name(
        &db.pool,
        sandbox_id,
        &format!("node-{node_id}"),
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id} has no active execution").into());
    }
    insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;

    let projected_state = activation_rollback_state(
        sandbox_id,
        Uuid::now_v7(),
        "suspended",
        7,
        activation_attempt_id,
        SandboxQuarantineReasonCode::RestoreActivationInterrupted,
    );
    let completion = pplx_space_internal_api_server::proto::AutoLifecycleDeleteCompletion {
        receipt_id: receipt_id.to_string(),
        sandbox_id: sandbox_id.to_string(),
        execution_generation: 7,
        route_activation_id: route_activation_id.to_string(),
        auto_lifecycle_policy_fingerprint: AutoLifecyclePolicyFingerprint::for_policy(&policy)
            .to_string(),
    };
    let mut request = Request::new(PublishNodeStateRequest {
        node_id: node_id.to_string(),
        sandboxes: vec![projected_state],
        role: Some(ProtoNodeRole::Worker as i32),
        auto_lifecycle_delete_completions: vec![completion],
        ..PublishNodeStateRequest::default()
    });
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
        });

    let response = ClusterApiService::new(db.pool.clone())
        .publish_node_state(request)
        .await?
        .into_inner();

    assert_eq!(
        response.acknowledged_auto_lifecycle_delete_receipt_ids,
        vec![receipt_id.to_string()]
    );
    assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_publish_rejects_delete_completions_from_a_builder_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    register_k8s_node(
        &db.pool,
        node_id,
        &format!("node-{node_id}"),
        NodeRole::Builder,
        Some("127.0.0.1"),
    )
    .await?;

    // Builders publish sandbox inventory for their build sandboxes, so the
    // inventory role check admits them, but only workers run the cluster-owned
    // auto-lifecycle deletes a receipt proves. A builder that omits the role
    // field never authenticates against the worker role hint; one that declares
    // it has to be turned away by the receipt gate.
    let mut request = Request::new(PublishNodeStateRequest {
        node_id: node_id.to_string(),
        role: Some(ProtoNodeRole::Builder as i32),
        auto_lifecycle_delete_completions: vec![
            pplx_space_internal_api_server::proto::AutoLifecycleDeleteCompletion {
                receipt_id: AutoLifecycleDeleteReceiptId::generate().to_string(),
                sandbox_id: Uuid::now_v7().to_string(),
                execution_generation: 7,
                route_activation_id: Uuid::now_v7().to_string(),
                auto_lifecycle_policy_fingerprint: AutoLifecyclePolicyFingerprint::for_policy(
                    &AutoLifecyclePolicy::disabled(),
                )
                .to_string(),
            },
        ],
        ..PublishNodeStateRequest::default()
    });
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
        });

    let status = ClusterApiService::new(db.pool.clone())
        .publish_node_state(request)
        .await
        .expect_err("builder receipts must be rejected");

    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
        status.message().contains("worker nodes"),
        "unexpected message: {}",
        status.message()
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_publish_refuses_a_name_registered_under_another_role() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // A Kubernetes node name resolves against (k8s_node_name, role). Declaring
    // a role the name is not registered under is a miss: registration belongs
    // to the controller's node sync, so the publication is NotFound and leaves
    // no second row carrying the asserted role and the caller's address.
    let builder_node_id = NodeId::new();
    let k8s_node_name = format!("node-{builder_node_id}");
    register_k8s_node(
        &db.pool,
        builder_node_id,
        &k8s_node_name,
        NodeRole::Builder,
        Some("127.0.0.1"),
    )
    .await?;

    let mut request = Request::new(PublishNodeStateRequest {
        node_id: k8s_node_name.clone(),
        role: Some(ProtoNodeRole::Worker as i32),
        auto_lifecycle_delete_completions: vec![
            pplx_space_internal_api_server::proto::AutoLifecycleDeleteCompletion {
                receipt_id: AutoLifecycleDeleteReceiptId::generate().to_string(),
                sandbox_id: Uuid::now_v7().to_string(),
                execution_generation: 7,
                route_activation_id: Uuid::now_v7().to_string(),
                auto_lifecycle_policy_fingerprint: AutoLifecyclePolicyFingerprint::for_policy(
                    &AutoLifecyclePolicy::disabled(),
                )
                .to_string(),
            },
        ],
        ..PublishNodeStateRequest::default()
    });
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
        });

    let status = ClusterApiService::new(db.pool.clone())
        .publish_node_state(request)
        .await
        .expect_err("a name registered under another role must not resolve");

    assert_eq!(status.code(), tonic::Code::NotFound);
    // Every registered Kubernetes node, deleted and tombstoned ones included.
    let rows_for_name = pplx_space_node_registration_store::inventory::list_kubernetes_nodes(
        &db.pool, None, true, "0", "",
    )
    .await?
    .into_iter()
    .filter(|node| node.name.as_deref() == Some(k8s_node_name.as_str()))
    .count();
    assert_eq!(
        rows_for_name, 1,
        "the publication must not register a second row for the name"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn split_operation_receipt_expiry_does_not_converge_proof() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    for rollback in [false, true] {
        let sandbox_id = SandboxId::new();
        let route_a = Uuid::now_v7();
        let operation_b = Uuid::now_v7();
        insert_active_sandbox(&db.pool, sandbox_id, node_id, "stopped").await?;
        insert_k8s_execution(&db.pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
        // Route A published, then attempt B's claim, whose lease ran out an
        // hour ago.
        claim_legacy_resident_attempt(&db.pool, sandbox_id, 7, route_a).await?;
        publish_legacy_resident_route(&db.pool, sandbox_id, 7, route_a).await?;
        claim_published_route_attempt(&db.pool, sandbox_id, 7, operation_b, -3_600).await?;
        let receipt = |attempt| {
            if rollback {
                activation_rollback_state(
                    sandbox_id,
                    Uuid::now_v7(),
                    "stopped",
                    7,
                    attempt,
                    SandboxQuarantineReasonCode::ColdActivationInterrupted,
                )
            } else {
                activation_completed_state(sandbox_id, Uuid::now_v7(), "started", 7, attempt)
            }
        };
        // Repeated inventory and expired ownership do not turn route A into evidence for B.
        for _ in 0..3 {
            let mut tx = Db::from(db.pool.clone()).begin().await?;
            publish_sandbox_states(&mut tx, node_id, &[receipt(route_a)]).await?;
            tx.commit().await?;
        }
        let read = async || -> TestResult<(bool, Option<Uuid>, Option<Uuid>)> {
            let execution = execution_at(&db.pool, sandbox_id, 7).await?;
            Ok((
                execution.active,
                execution
                    .route_activation_id
                    .map(SandboxActivationAttemptId::as_uuid),
                execution
                    .activation_attempt_id
                    .map(SandboxActivationAttemptId::as_uuid),
            ))
        };
        assert_eq!(read().await?, (true, Some(route_a), Some(operation_b)));
        assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "stopped");
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[receipt(operation_b)]).await?;
        tx.commit().await?;
        let (active, route, operation) = read().await?;
        assert_eq!(route, Some(route_a));
        if rollback {
            assert!(
                !active,
                "exact rollback retires the execution expiry left active"
            );
            let placement = sandbox_row(&db.pool, sandbox_id).await?.placement;
            assert_eq!(placement, "unplaced");
        } else {
            assert!(active);
            assert_eq!(operation, None);
            assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "started");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn activation_completion_receipt_converges_and_releases_only_its_attempt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let attempt_a = Uuid::now_v7();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "stopped").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 7, "creating", None).await?;
    claim_legacy_resident_attempt(&db.pool, sandbox_id, 7, attempt_a).await?;

    let mut receipt =
        activation_completed_state(sandbox_id, Uuid::now_v7(), "started", 7, attempt_a);
    receipt.transition_receipt.as_mut().unwrap().reason_code =
        "diagnostic_added_by_newer_worker".to_string();
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[receipt.clone()]).await?;
    tx.commit().await?;
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "stopped");
    let still_owned = attempt_owner(&db.pool, sandbox_id, 7)
        .await?
        .and_then(|owner| owner.activation_attempt_id);
    assert_eq!(still_owned, Some(attempt_a));

    // The pod watch reports the attempt's pod running.
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        &db.pool,
        sandbox_id,
        7,
        Some("pod-uid-7"),
        Some("100.64.0.7"),
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id}'s execution did not start running").into());
    }
    let execution = execution_at(&db.pool, sandbox_id, 7).await?;
    let owner = attempt_owner(&db.pool, sandbox_id, 7).await?;
    let fenced_ready = (
        execution.state,
        execution.pod_ip,
        owner.as_ref().and_then(|owner| owner.activation_attempt_id),
        owner.and_then(|owner| owner.activation_attempt_target_state),
    );
    assert_eq!(
        fenced_ready,
        (
            "running".to_string(),
            Some("100.64.0.7".to_string()),
            Some(attempt_a),
            Some("started".to_string()),
        )
    );
    // A legacy route-less resident must retain its operation until the API's
    // post-ack route publication CAS can still match that operation owner.
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[receipt.clone()]).await?;
    tx.commit().await?;
    let unpublished_owner = attempt_owner(&db.pool, sandbox_id, 7)
        .await?
        .and_then(|owner| owner.activation_attempt_id);
    assert_eq!(unpublished_owner, Some(attempt_a));
    publish_legacy_resident_route(&db.pool, sandbox_id, 7, attempt_a).await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[receipt.clone()]).await?;
    tx.commit().await?;
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "started");
    let released = execution_at(&db.pool, sandbox_id, 7)
        .await?
        .activation_attempt_id;
    assert!(released.is_none());

    let attempt_b = Uuid::now_v7();
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let claimed = claim_attempt_with_published_route(
        &mut tx,
        sandbox_id,
        7,
        SandboxActivationAttemptId::from_uuid(attempt_b),
        "started",
        ACTIVATION_ATTEMPT_LEASE_SECS,
    )
    .await?;
    tx.commit().await?;
    if claimed.map(|(id, _)| id) != Some(attempt_b) {
        return Err(format!("attempt {attempt_b} did not claim sandbox {sandbox_id}").into());
    }
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[receipt]).await?;
    tx.commit().await?;
    let current = attempt_owner(&db.pool, sandbox_id, 7)
        .await?
        .and_then(|owner| owner.activation_attempt_id);
    assert_eq!(current, Some(attempt_b));
    Ok(())
}

/// A stopped sandbox's runtime upgrade boots its disk under an activation
/// attempt that targets `stopped`, while the row stays `stopped`. No
/// activation-completion receipt the boot can publish, for the started boot
/// or the stopped end, moves the row or releases the attempt; the upgrade
/// retires the execution itself.
#[tokio::test(flavor = "current_thread")]
async fn activation_completion_receipt_never_moves_a_stopped_runtime_upgrade() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let attempt = Uuid::now_v7();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "stopped").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
    sqlx::query(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                route_activation_id = $2,
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes',
                activation_attempt_target_state = 'stopped'
          WHERE sandbox_id = $1 AND generation = 7",
    )
    .bind(sandbox_id)
    .bind(attempt)
    .execute(&db.pool)
    .await?;

    for target in ["started", "stopped"] {
        let receipt = activation_completed_state(sandbox_id, Uuid::now_v7(), target, 7, attempt);
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[receipt]).await?;
        tx.commit().await?;

        assert_eq!(
            sandbox_lifecycle(&db.pool, sandbox_id).await?,
            "stopped",
            "{target}"
        );
        let owner = sqlx::query_as::<_, (Option<Uuid>, Option<String>)>(
            "SELECT activation_attempt_id, activation_attempt_target_state
               FROM sandbox_k8s_executions
              WHERE sandbox_id = $1 AND generation = 7",
        )
        .bind(sandbox_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            owner,
            (Some(attempt), Some("stopped".to_string())),
            "{target}"
        );
    }
    Ok(())
}

/// A stopped sandbox's runtime upgrade whose boot fails publishes an
/// activation-rollback receipt for its attempt, targeting `stopped`. The
/// receipt retires the upgrade's execution, but the sandbox stays placed on
/// the node holding its disk: a `stopped` row no node is recorded as holding
/// is one node drain neither evacuates nor waits for.
#[tokio::test(flavor = "current_thread")]
async fn activation_rollback_of_a_stopped_runtime_upgrade_keeps_its_placement() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let attempt = Uuid::now_v7();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "stopped").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 7, "running", Some("100.64.0.7")).await?;
    sqlx::query(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                route_activation_id = $2,
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes',
                activation_attempt_target_state = 'stopped',
                runtime_upgrade_operation_id = $3,
                runtime_upgrade_target_environment_ref = $4,
                runtime_upgrade_authorization_id = 'runtime-environment-test:e1'
          WHERE sandbox_id = $1 AND generation = 7",
    )
    .bind(sandbox_id)
    .bind(attempt)
    .bind(Uuid::now_v7())
    .bind(format!("sha256:{}", "e1".repeat(32)))
    .execute(&db.pool)
    .await?;

    let receipt = activation_rollback_state(
        sandbox_id,
        Uuid::now_v7(),
        "stopped",
        7,
        attempt,
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
    );
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(&mut tx, node_id, &[receipt]).await?;
    tx.commit().await?;

    let active: bool = sqlx::query_scalar(
        "SELECT active FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 7",
    )
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert!(
        !active,
        "the rollback receipt retires the upgrade's execution"
    );
    let (lifecycle, active_node_id, placement) =
        sqlx::query_as::<_, (String, Option<NodeId>, String)>(
            "SELECT lifecycle, active_node_id, placement FROM sandboxes WHERE id = $1",
        )
        .bind(sandbox_id)
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(lifecycle, "stopped");
    assert_eq!(
        active_node_id,
        Some(node_id),
        "the rollback unplaced the sandbox"
    );
    assert_eq!(placement, "on_node");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn activation_completion_receipt_cannot_overwrite_a_newer_suspend_claim() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    for suspend_lifecycle in ["suspending", "suspended"] {
        let sandbox_id = SandboxId::new();
        let activation_attempt_id = Uuid::now_v7();
        insert_active_sandbox(&db.pool, sandbox_id, node_id, suspend_lifecycle).await?;
        insert_k8s_execution(&db.pool, sandbox_id, 7, "running", Some("100.64.0.8")).await?;
        claim_legacy_resident_attempt(&db.pool, sandbox_id, 7, activation_attempt_id).await?;
        publish_legacy_resident_route(&db.pool, sandbox_id, 7, activation_attempt_id).await?;

        let receipt = activation_completed_state(
            sandbox_id,
            Uuid::now_v7(),
            "started",
            7,
            activation_attempt_id,
        );
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        publish_sandbox_states(&mut tx, node_id, &[receipt]).await?;
        tx.commit().await?;

        assert_eq!(
            sandbox_lifecycle(&db.pool, sandbox_id).await?,
            suspend_lifecycle,
            "the node's stale activation completion must defer to suspend ownership"
        );
        let remaining_attempt = execution_at(&db.pool, sandbox_id, 7)
            .await?
            .activation_attempt_id;
        assert_eq!(
            remaining_attempt, None,
            "the exact completed attempt should still be released instead of being republished forever"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_failed_sandbox_from_non_active_node_does_not_mark_central_lifecycle_failed()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let active_node_id = NodeId::new();
    let publishing_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, active_node_id).await?;
    register_ready_worker_node(&db.pool, publishing_node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, active_node_id, "started").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted = publish_sandbox_states(
        &mut tx,
        publishing_node_id,
        &[failed_sandbox_state(sandbox_id)],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 0);
    let sandbox_lifecycle = sandbox_lifecycle(&db.pool, sandbox_id).await?;

    assert_eq!(sandbox_lifecycle, "started");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_direct_failed_sandbox_does_not_mark_central_lifecycle_failed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_direct_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox_with_managed_by(&db.pool, sandbox_id, node_id, "started", "space")
        .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted =
        publish_sandbox_states(&mut tx, node_id, &[failed_sandbox_state(sandbox_id)]).await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let sandbox_lifecycle = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    let observed_status = observed_state(&db.pool, sandbox_id).await?.status;

    assert_eq!(observed_status.as_deref(), Some("failed"));
    assert_eq!(sandbox_lifecycle, "started");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_failed_sandbox_does_not_override_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "deleting").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let accepted =
        publish_sandbox_states(&mut tx, node_id, &[failed_sandbox_state(sandbox_id)]).await?;
    tx.commit().await?;

    assert_eq!(accepted.accepted, 1);
    let sandbox_lifecycle = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    let observed_status = observed_state(&db.pool, sandbox_id).await?.status;

    assert_eq!(observed_status.as_deref(), Some("failed"));
    assert_eq!(sandbox_lifecycle, "deleting");
    Ok(())
}

/// A node-local restore can finish after the API caller timed out, but a
/// published `started` status cannot safely complete the control-plane row
/// until the active Kubernetes execution is routable. A Direct (`'space'`)
/// row, which has no Kubernetes execution at all, has no such contract and
/// converges.
#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_started_sandbox_leaves_unroutable_restoring_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let direct_sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 7, "creating", None).await?;
    insert_active_sandbox_with_managed_by(
        &db.pool,
        direct_sandbox_id,
        node_id,
        "restoring",
        "space",
    )
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[
            published_sandbox_state(sandbox_id, "started"),
            published_sandbox_state(direct_sandbox_id, "started"),
        ],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "restoring");
    assert_eq!(
        sandbox_lifecycle(&db.pool, direct_sandbox_id).await?,
        "started"
    );
    Ok(())
}

/// Once the blocking path has already hydrated the active Kubernetes
/// execution, node-published `started` may converge a stale `restoring`
/// lifecycle.
#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_started_sandbox_converges_restoring_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 7, "running", Some("100.64.10.7")).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "started");
    Ok(())
}

/// A sandbox that restored and then idle-auto-suspended while the
/// control plane still read `restoring` publishes `suspended`. The
/// suspended promotion must accept `restoring` as a prior state or the
/// row stays wedged with a ready artifact it will never acknowledge.
#[tokio::test(flavor = "current_thread")]
async fn publishing_owned_suspended_sandbox_promotes_restoring_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "restoring").await?;
    insert_ready_suspend_snapshot(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "suspended")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "suspended");
    Ok(())
}

/// Only the node the control plane placed the sandbox on may converge
/// it — a stale report from a previous node must not race a cross-node
/// restore.
#[tokio::test(flavor = "current_thread")]
async fn publishing_started_sandbox_from_non_active_node_does_not_converge() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let active_node_id = NodeId::new();
    let publishing_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, active_node_id).await?;
    register_ready_worker_node(&db.pool, publishing_node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, active_node_id, "restoring").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        publishing_node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "restoring");
    Ok(())
}

/// An evacuation-marked `restoring` row is owned by the node-drain
/// redrive (mirrors the transient-lifecycle sweeper's exemption); the
/// publish-side convergence must leave it alone.
#[tokio::test(flavor = "current_thread")]
async fn publishing_started_sandbox_spares_evacuation_marked_restoring_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;
    restore_as_evacuation(&db.pool, sandbox_id, node_id).await?;
    // The restore's pod runs, so only the evacuation marker keeps the
    // publish-side convergence off the row.
    insert_k8s_execution(&db.pool, sandbox_id, 1, "running", Some("100.64.0.40")).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    publish_sandbox_states(
        &mut tx,
        node_id,
        &[published_sandbox_state(sandbox_id, "started")],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "restoring");
    Ok(())
}

/// `sandbox_inventory_pruned_at` is the census-freshness signal the drain gates
/// read, and it has to record the server's prune verdict rather than the node's
/// `sandbox_inventory_complete` claim. Walk one node through the four
/// publication shapes in sequence, because the sequence is the behavior: the
/// status upsert runs on *every* publication, so a stamp that came from the wire
/// flag — or a preserve half written as `= EXCLUDED.x` — would certify a census
/// the server rejected, or blank a good one on the next facet's tick.
#[tokio::test(flavor = "current_thread")]
async fn only_a_pruned_inventory_stamps_the_census_timestamp() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    register_k8s_node(
        &db.pool,
        node_id,
        &format!("node-{node_id}"),
        NodeRole::Worker,
        Some("127.0.0.1"),
    )
    .await?;
    let sandbox_id = SandboxId::new();
    insert_active_sandbox(&db.pool, sandbox_id, node_id, "started").await?;

    let service = ClusterApiService::new(db.pool.clone());
    let present = |id: String| PublishedSandboxState {
        sandbox_id: id,
        present: true,
        status: Some("started".to_string()),
        ..PublishedSandboxState::default()
    };
    let publish = async |complete: bool, sandboxes: Vec<PublishedSandboxState>| {
        let mut request = Request::new(PublishNodeStateRequest {
            node_id: node_id.to_string(),
            role: Some(ProtoNodeRole::Worker as i32),
            sandbox_inventory_complete: complete,
            sandboxes,
            ..PublishNodeStateRequest::default()
        });
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
            });
        service.publish_node_state(request).await
    };
    let pruned_at = async || -> TestResult<Option<time::OffsetDateTime>> {
        Ok(snapshot_stamps(&db.pool, node_id)
            .await?
            .ok_or("the node must have a snapshot")?
            .sandbox_inventory_pruned_at)
    };

    // A complete inventory the server can parse prunes, so it stamps. Each
    // later transaction's clock is past this one, so "preserved" and
    // "re-stamped" read apart.
    publish(true, vec![present(sandbox_id.to_string())]).await?;
    let stamped = pruned_at().await?;
    assert!(
        stamped.is_some(),
        "an accepted complete inventory must record when the census was pruned"
    );
    let first_stamp = stamped.expect("the first stamp must still be set");

    // The status, network-policy, and template facets all publish with the flag
    // false, on the same cadence as the census. They must leave it alone.
    publish(false, Vec::new()).await?;
    assert_eq!(
        pruned_at().await?,
        Some(first_stamp),
        "a facet publishing no complete inventory must neither stamp nor blank \
         the census timestamp"
    );

    // Flagged complete, but one sandbox id the server cannot parse: the prune is
    // skipped to preserve existing associations, so the census is not current
    // and must not be certified as such.
    publish(
        true,
        vec![
            present(sandbox_id.to_string()),
            present("not-a-sandbox-uuid".to_string()),
        ],
    )
    .await?;
    assert_eq!(
        pruned_at().await?,
        Some(first_stamp),
        "an inventory the server refused to prune against must not stamp the \
         timestamp its own completeness flag claims"
    );

    // And the good shape still advances it, so the preserve half above is not
    // simply a column that never moves.
    publish(true, vec![present(sandbox_id.to_string())]).await?;
    let advanced = pruned_at().await?.expect("a pruned census must stamp");
    assert!(
        advanced > first_stamp,
        "a later accepted inventory must advance the timestamp: \
         {advanced} is not after {first_stamp}"
    );
    Ok(())
}

/// A complete template inventory that lists a template under a new build
/// drops the old build, and keeps the template's network-policy row when it
/// lists the template with a network-policy generation; the row goes when
/// it lists the template with none, and once the template leaves the node.
#[tokio::test(flavor = "current_thread")]
async fn complete_template_inventory_keeps_network_policy_row_across_a_rebuild() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    register_ready_worker_node(&db.pool, node_id).await?;
    // Registered as release registration inserts a template, at network
    // policy generation 1, then its policy replaced until the generation is 7,
    // so the reported generation reads apart from the registration default.
    templates::insert_if_absent(
        &db.pool,
        NewTemplate {
            id: TemplateId::new(),
            name: "rebuilt",
            description: None,
            org_id: None,
            visibility: TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("a rebuilt template row already exists")?;
    let template_name = TemplateName::parse("rebuilt")?;
    let mut template_generation = 1;
    for policy in [
        pplx_space_net_common::NetworkPolicyV1::allow_all(),
        pplx_space_net_common::NetworkPolicyV1::deny_all(),
    ]
    .iter()
    .cycle()
    .take(6)
    {
        template_generation =
            templates::replace_network_policy_if_present(&db.pool, &template_name, policy, None)
                .await?
                .ok_or("the rebuilt template is not present")?;
    }
    if template_generation != 7 {
        return Err(format!("the rebuilt template is at generation {template_generation}").into());
    }
    let generation = u64::try_from(template_generation)?;

    let service = ClusterApiService::new(db.pool.clone());
    let build = |content_hash: &str, network_policy_generation: u64| PublishedTemplateState {
        template: "rebuilt".to_string(),
        present: true,
        content_hash: Some(content_hash.to_string()),
        network_policy_generation,
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        ..PublishedTemplateState::default()
    };
    let publish = async |templates: Vec<PublishedTemplateState>| {
        let mut request = Request::new(PublishNodeStateRequest {
            node_id: node_id.to_string(),
            role: Some(ProtoNodeRole::Worker as i32),
            template_inventory_complete: true,
            templates,
            ..PublishNodeStateRequest::default()
        });
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 49000))),
            });
        service.publish_node_state(request).await
    };
    let builds = async || -> TestResult<Vec<String>> {
        node_template_builds::<serde_json::Value>(&db.pool, node_id)
            .await?
            .into_iter()
            .filter(|build| build.name == "rebuilt")
            .map(|build| {
                build
                    .content_hash
                    .ok_or_else(|| "a cached build has no content hash".into())
            })
            .collect()
    };
    // The node's row for the template, through the observed-status key scan,
    // and its generation as the admin template listing reads it; the node is
    // the only one that publishes.
    let policy_generation = async || -> TestResult<Option<Option<i64>>> {
        if observed_status_rows(&db.pool, node_id, FACET_NETWORK_POLICY, "template:rebuilt").await?
            == 0
        {
            return Ok(None);
        }
        let [template] = templates::list_admin::<serde_json::Value>(&db.pool, Some(&template_name))
            .await?
            .try_into()
            .map_err(|rows: Vec<_>| format!("expected one rebuilt template: {}", rows.len()))?;
        Ok(Some(template.observed_network_policy_generation))
    };

    publish(vec![build("sha256:h1", generation)]).await?;
    assert_eq!(builds().await?, ["sha256:h1"]);
    assert_eq!(policy_generation().await?, Some(Some(template_generation)));

    publish(vec![build("sha256:h2", generation)]).await?;
    assert_eq!(builds().await?, ["sha256:h2"]);
    assert_eq!(
        policy_generation().await?,
        Some(Some(template_generation)),
        "a rebuild must not drop the template's network-policy row"
    );

    publish(vec![build("sha256:h3", 0)]).await?;
    assert_eq!(builds().await?, ["sha256:h3"]);
    assert_eq!(
        policy_generation().await?,
        None,
        "a rebuild reported with no generation must not keep the old one"
    );

    publish(vec![build("sha256:h3", generation)]).await?;
    assert_eq!(policy_generation().await?, Some(Some(template_generation)));

    // A rebuild whose policy carries a forward rule records no observation,
    // so it must not keep the old one either.
    let forwarding: pplx_space_net_common::NetworkPolicyV1 =
        serde_json::from_value(serde_json::json!({
            "version": "v1",
            "tls_interception": "on",
            "egress": {
                "default_action": "deny",
                "allow": [{"domain": "api.example.test"}],
                "forward_rules": [{
                    "rule_id": "r1",
                    "destination": {"exact_host": "api.example.test"},
                    "target": {"host": "proxy.example.net"}
                }]
            }
        }))?;
    publish(vec![PublishedTemplateState {
        network_policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::from(
            &forwarding,
        )),
        ..build("sha256:h4", generation)
    }])
    .await?;
    assert_eq!(builds().await?, ["sha256:h4"]);
    assert_eq!(
        policy_generation().await?,
        None,
        "a rebuild whose policy carries a forward rule must not keep the old one"
    );

    publish(Vec::new()).await?;
    assert!(builds().await?.is_empty());
    assert_eq!(policy_generation().await?, None);
    Ok(())
}
