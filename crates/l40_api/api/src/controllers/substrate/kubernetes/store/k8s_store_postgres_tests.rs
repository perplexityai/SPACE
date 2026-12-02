use pplx_space_accounts::NodeId;
use pplx_space_node_model::{NODE_DRAIN_MODE_GENTLE, NodeDrainPhase};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use std::time::Duration;

use pplx_space_db_test_fixtures::{TestDb, pg_test_db_with_max_connections};
use pplx_space_k8s_node_id::space_k8s_node_id;
use pplx_space_node_registration_store::direct::{self, AdminNodeRow};
use pplx_space_node_registration_store::{
    K8sNodeRegistration, drain_write, inventory, lookup, register_k8s_node, tombstone,
};
use pplx_space_sandbox_portability::fresh_ready_snapshot_exists;
use pplx_space_sandbox_store::action_stamp::{self, ActionStamp};
use pplx_space_sandbox_store::debug_reads::{self, ExecutionRow, SandboxDebugRecord};
use pplx_space_sandbox_store::{k8s_executions, row_locks};
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use serde_json::Value as JsonValue;
use time::OffsetDateTime;

use super::*;
use sqlx::PgPool;

use pplx_space_test_env::TestResult;

mod cleanup_recovery_lifecycle_matrix_tests;
mod delete_publication_lock_order_tests;
mod drain_recovery_gate_tests;
mod lifecycle_writer_tests;
mod materialization_record_tests;
mod node_registration_tests;
mod owned_restore_completion_tests;
mod restore_dispatch_fence_tests;
mod restore_revert_tests;
mod runtime_attribution_tests;
mod runtime_upgrade_evidence_tests;
mod started_recovery_observation_tests;
mod stopped_evacuation_claim_tests;
mod stopped_restore_selector_tests;
mod substrate_scope_tests;
mod suspend_lifecycle_matrix_tests;
mod unplace_lifecycle_matrix_tests;
use node_registration_tests::{
    RegistrationCaller, RegistrationFootprint, insert_placeable_sandbox, registration_footprint,
};
use owned_restore_completion_tests::owned_restore_completion_requires_its_lease_and_a_routable_execution;
use restore_dispatch_fence_tests::{
    a_confirmed_dispatch_leaves_nothing_to_take_over,
    a_dead_owners_unsent_restore_is_taken_over_once_its_fence_expires,
    a_dispatched_restore_keeps_its_ownership_window,
    a_re_drive_refused_after_its_takeover_leaves_the_row_to_the_next,
    a_re_drive_with_the_switch_off_takes_no_fence_over,
    a_renewed_fence_keeps_a_live_owners_restore,
    a_restore_without_its_owners_fence_keeps_its_ownership_window,
    a_rolled_back_restore_keeps_its_window_unless_its_fence_is_the_latest_word,
    an_owners_rollback_before_its_wake_lets_the_next_claim_take_over,
    the_markerless_lease_claim_takes_over_an_expired_fence,
};
use restore_revert_tests::{
    failed_restore_revert_retires_only_its_own_proven_execution,
    without_retirement_a_failed_restore_revert_moves_only_the_lifecycle,
};
use started_recovery_observation_tests::started_recovery_followers_succeed_only_on_a_started_sandbox;
use stopped_evacuation_claim_tests::{
    a_fresh_stopped_claim_is_not_rolled_back_on_a_clean_failure,
    evacuation_claim_takes_only_a_released_stopped_evacuation,
};
use stopped_restore_selector_tests::{
    stopped_disk_selector_agrees_with_the_retention_never_prune_guard,
    stopped_disk_selector_ignores_a_full_artifact_and_a_foreign_disk_artifact,
    stopped_disk_selector_requires_the_pinned_ready_disk_artifact,
};
type ForgottenRestoreRow = (
    String,
    String,
    Option<Uuid>,
    Option<Uuid>,
    Option<OffsetDateTime>,
    Option<OffsetDateTime>,
    Option<Uuid>,
);
type ForgottenSuspendedRow = (
    String,
    String,
    Option<NodeId>,
    Option<NodeId>,
    Option<OffsetDateTime>,
    bool,
    Option<LocalArtifactId>,
);

/// Typed reader for a `sandboxes` row and one of its `sandbox_k8s_executions` rows, keyed by
/// `(sandbox_id, generation)`. Selecting every column the pod-absence
/// convergence behaviors touch, rather than the 2-3 columns any one test
/// asserts on, means one `insta` snapshot pins the full row shape instead of
/// a hand-picked subset. `pod_uid` is the stored text, not the read verbs'
/// trimmed value, so a blank UID left by a cleanup reads as `""`, not as NULL.
#[derive(Debug, sqlx::FromRow, serde::Serialize)]
struct ExecutionByGenerationRow {
    lifecycle: String,
    state: String,
    active: bool,
    pod_uid: Option<String>,
}

async fn execution_by_generation_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<ExecutionByGenerationRow> {
    Ok(sqlx::query_as(sql!(
        "SELECT s.lifecycle, e.state, e.active, e.pod_uid
           FROM sandboxes s
           JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id
          WHERE s.id = $1 AND e.generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(pool)
    .await?)
}

/// Typed reader for a `sandboxes` row's restore-lifecycle columns, keyed by
/// `id`. Covers the `begin_restore_lifecycle` / `prepare_wake_sandbox`
/// behavior chain, where individual tests each asserted 1-3 of these columns
/// by hand.
#[derive(Debug, sqlx::FromRow, serde::Serialize)]
struct SandboxLeaseRow {
    lifecycle: String,
    evacuation_restore_target: Option<String>,
    restore_lease_token: Option<Uuid>,
}

async fn sandbox_lease_row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<SandboxLeaseRow> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, evacuation_restore_target, restore_lease_token
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// Typed reader for a `sandboxes` row's placement columns, keyed by `id`.
#[derive(Debug, serde::Serialize)]
struct SandboxPlacementRow {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
}

async fn sandbox_placement_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<SandboxPlacementRow> {
    let sandbox = stored_sandbox_record(pool, sandbox_id).await?;
    Ok(SandboxPlacementRow {
        lifecycle: sandbox.lifecycle,
        placement: sandbox.placement,
        active_node_id: sandbox.active_node_id,
    })
}

/// The sandbox's row as the admin debug view reads it; use it only for `placement_changed_at`, which `get` does not return.
async fn stored_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<SandboxDebugRecord> {
    Ok(debug_reads::record(pool, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?)
}

async fn stored_lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(stored_sandbox_record(pool, sandbox_id).await?.lifecycle)
}

/// Every execution of the sandbox, oldest generation first.
async fn stored_executions(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Vec<ExecutionRow>> {
    let mut executions = debug_reads::executions(pool, sandbox_id).await?;
    executions.sort_by_key(|execution| execution.generation);
    Ok(executions)
}

/// The sandbox's active execution, of which its unique index allows one.
async fn stored_active_execution(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<ExecutionRow> {
    Ok(stored_executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.active)
        .ok_or("the sandbox has no active execution")?)
}

async fn stored_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<ExecutionRow> {
    Ok(stored_executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == generation)
        .ok_or("the sandbox has no execution at that generation")?)
}

async fn stored_active_execution_count(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<i64> {
    let executions = stored_executions(pool, sandbox_id).await?;
    Ok(i64::try_from(
        executions
            .iter()
            .filter(|execution| execution.active)
            .count(),
    )?)
}

/// The sandbox's `sandboxes` row as the store's by-id `get` reads it.
async fn stored_sandbox_record(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::SandboxRecord> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?)
}

/// The sandbox's first port exposure, by guest port then protocol.
async fn first_port_exposure(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::port_exposures::PortExposureRecord> {
    Ok(
        pplx_space_sandbox_store::port_exposures::list(pool, sandbox_id)
            .await?
            .into_iter()
            .next()
            .ok_or("the sandbox has no port exposure")?,
    )
}

/// The sandbox's port exposure on `guest_port`.
async fn port_exposure_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
    guest_port: i32,
) -> TestResult<pplx_space_sandbox_store::port_exposures::PortExposureRecord> {
    Ok(
        pplx_space_sandbox_store::port_exposures::list(pool, sandbox_id)
            .await?
            .into_iter()
            .find(|exposure| exposure.guest_port == guest_port)
            .ok_or("the sandbox has no port exposure on that port")?,
    )
}

/// Set the sandbox's current local artifact marker to `artifact_id` with
/// origin `suspend`, through the marker's unguarded write (no row lock,
/// lifecycle or deleting-artifact check), then read the id back.
async fn mark_current_local_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    kind: ArtifactKind,
) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *tx,
        sandbox_id,
        Some((artifact_id, kind)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    tx.commit().await?;
    if stored_sandbox_record(pool, sandbox_id)
        .await?
        .current_local_artifact_id
        != Some(artifact_id)
    {
        return Err("the current local artifact marker was not written".into());
    }
    Ok(())
}

/// Register a `ready` Kubernetes worker node named `name` at `address`, as
/// the node inventory sync does.
async fn seed_ready_k8s_node(
    pool: &PgPool,
    node_id: NodeId,
    name: &str,
    address: &str,
) -> TestResult {
    let uid = format!("uid-{name}");
    let mut tx = pool.begin().await?;
    let changed = register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name,
            uid: &uid,
            role: NodeRole::Worker,
            address: Some(address),
            state: NodeLifecycleState::Ready.as_str(),
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    if !changed {
        return Err("the node registration wrote nothing".into());
    }
    Ok(())
}

/// Put the node in drain phase `draining`, started now.
async fn start_draining(pool: &PgPool, node_id: NodeId) -> TestResult {
    let update = drain_write::DrainColumnsUpdate {
        phase: Some(NodeDrainPhase::Draining.as_str()),
        set_started_at: true,
        clear_started_at: false,
        terminate_decrement_capacity: None,
        drain_mode: None,
    };
    if !drain_write::update_drain_columns(pool, node_id, update).await? {
        return Err("the nodes row is missing".into());
    }
    Ok(())
}

/// Put `node_id` in a forced drain, the mode whose evacuation claims take
/// its residents.
async fn force_drain(pool: &PgPool, node_id: NodeId) -> TestResult {
    let update = drain_write::DrainColumnsUpdate {
        phase: Some(NodeDrainPhase::Draining.as_str()),
        set_started_at: true,
        clear_started_at: false,
        terminate_decrement_capacity: None,
        drain_mode: Some(pplx_space_node_model::NodeDrainMode::Forced),
    };
    if !drain_write::update_drain_columns(pool, node_id, update).await? {
        return Err("the nodes row is missing".into());
    }
    Ok(())
}

/// The node's admin row, read by id.
async fn stored_node(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<AdminNodeRow<JsonValue, JsonValue>> {
    Ok(direct::admin_node(pool, node_id)
        .await?
        .ok_or("the nodes row is missing")?)
}

struct PostgresStore {
    store: K8sStore,
    pool: PgPool,
    _db: TestDb,
}

async fn postgres_store() -> TestResult<PostgresStore> {
    postgres_store_with_max_connections(2).await
}

async fn postgres_store_with_max_connections(max_connections: u32) -> TestResult<PostgresStore> {
    let db = pg_test_db_with_max_connections(max_connections).await?;
    let pool = db.pool.clone();
    Ok(PostgresStore {
        store: K8sStore::new(
            pool.clone(),
            "space".to_string(),
            crate::controllers::substrate::ActivationClientAttribution::Enabled,
        ),
        pool,
        _db: db,
    })
}

async fn insert_sandbox(pool: &PgPool, sandbox_id: SandboxId, lifecycle: &str) -> TestResult {
    sqlx::query(
        sql!("INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by, network_policy_override_json, network_policy_generation)
         VALUES (
            $1,
            '00000000-0000-0000-0000-000000000010',
            '00000000-0000-0000-0000-000000000001',
            $2,
            'unplaced',
            'k8s',
            $3,
            1
         )"),
    )
    .bind(sandbox_id)
    .bind(lifecycle)
    .bind(sqlx::types::Json(
        &pplx_space_net_common::NetworkPolicyV1::default(),
    ))
    .execute(pool)
    .await?;
    Ok(())
}

const SEED_USER_ID: Uuid = Uuid::from_u128(0x10);
const SEED_ORG_ID: Uuid = Uuid::from_u128(0x1);

/// Create `sandbox_id` unplaced as the create path does (`creating`), then
/// move it to `lifecycle` with a post-action stamp that admits `creating`
/// (`Resume` for `started`, `Pause`, `Stop`, and `Suspend` for `suspended`
/// and `restoring`), which writes only the lifecycle. On Kubernetes a
/// `started` row comes from the create's finalize and a `suspended` one
/// from the suspend's finalize instead; production writes the `Suspend`
/// stamp only for a Direct suspend. For `restoring`, a user restore is then
/// claimed from `suspended` and its lease released, as a clean failure
/// leaves it. Other lifecycles need an execution or a node, so their tests
/// reach them on their own.
async fn seed_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
) -> TestResult {
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    pplx_space_sandbox_store::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    let stamp = match lifecycle {
        SandboxLifecycle::Creating => None,
        SandboxLifecycle::Started => Some(ActionStamp::Resume),
        SandboxLifecycle::Paused => Some(ActionStamp::Pause),
        SandboxLifecycle::Stopped => Some(ActionStamp::Stop),
        SandboxLifecycle::Suspended | SandboxLifecycle::Restoring => Some(ActionStamp::Suspend),
        other => return Err(format!("seed_sandbox does not reach {other}").into()),
    };
    if let Some(stamp) = stamp
        && !action_stamp::stamp_action_lifecycle(pool, sandbox_id, stamp).await?
    {
        return Err(format!("sandbox {sandbox_id}: the {stamp:?} stamp was refused").into());
    }
    if lifecycle == SandboxLifecycle::Restoring {
        let token = Uuid::now_v7();
        pplx_space_sandbox_store::restore_lease::claim_user_restore(
            pool, sandbox_id, 60, token, 60, None,
        )
        .await?
        .ok_or("the user restore claim matched nothing")?;
        pplx_space_sandbox_store::restore_lease::release_user_restore_lease(
            pool, sandbox_id, token,
        )
        .await?;
    }
    Ok(())
}

/// Register a `kind` snapshot of `sandbox_id` in `state` at `uri`, with its
/// storage location, through the snapshot store's insert as a new
/// registration: uploaded from `source_node_id` and backed by `artifact`
/// (local artifact, kind, origin) when given. Its timestamp is the insert's
/// database clock. Returns its id.
async fn register_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    kind: pplx_space_snapshot_model::SnapshotKind,
    state: SnapshotState,
    uri: &str,
    source_node_id: Option<NodeId>,
    artifact: Option<(LocalArtifactId, ArtifactKind, ArtifactOrigin)>,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let mut snapshot = pplx_space_snapshot_store::NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        kind,
        state,
        pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse(uri)?,
    )
    .with_source_node_id(source_node_id);
    if let Some((local_artifact_id, artifact_kind, origin)) = artifact {
        snapshot = snapshot.with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(local_artifact_id),
            artifact_kind,
            origin,
            None,
        )?);
    }
    let mut tx = pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the snapshot was already registered".into());
    }
    Ok(snapshot_id)
}

/// **A stopped evacuation counts as unplaced only once its local copy is gone.**
///
/// The flag exists because `restore_source_node_name` does not fail closed
/// here. After a drain's teardown clears both placement columns, the executions
/// fallback still answers with the drained node's `k8s_node_name` — retiring an
/// execution marks the row inactive without deleting it — so the plan builder
/// needs to be told to refuse rather than trust that name.
///
/// The other direction is the one that made an earlier revision wrong: scoping
/// it to the marker alone would also catch a claimed-but-not-torn-down row,
/// which still has its copy and whose marker nothing in the fleet ever clears.
/// Both are asserted on one fixture, differing only in placement.
#[tokio::test]
async fn a_stopped_evacuation_counts_as_unplaced_only_once_its_local_copy_is_gone() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let node_name = "ip-10-0-0-51.ec2.internal";
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
    seed_ready_k8s_node(&fixture.pool, node_id, node_name, "10.0.0.51").await?;

    // The sandbox's pod runs on the node and the sandbox is stopped there.
    // Its execution is the row the fallback answers from, naming the drained
    // node — this is the value that would become `spec.nodeName`. The pooled
    // wake's stamp places the row with an active node and no target.
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    if !k8s_executions::materialize::record_node_name(&fixture.pool, sandbox_id, node_name).await? {
        return Err("the sandbox has no active execution to record its node on".into());
    }
    if !action_stamp::stamp_pooled_post_wake(&fixture.pool, sandbox_id, Some(node_id)).await?
        || !action_stamp::stamp_action_lifecycle(&fixture.pool, sandbox_id, ActionStamp::Stop)
            .await?
    {
        return Err("the sandbox was not started and stopped on its node".into());
    }

    // A forced drain claims the stopped resident, publishes its disk and
    // retires the execution: claimed but not torn down, still on its node,
    // so a `start` is fine.
    force_drain(&fixture.pool, node_id).await?;
    let claim = pplx_space_sandbox_store::drain::claim_stopped_evacuation(
        &fixture.pool,
        sandbox_id,
        node_id,
        true,
        None,
    )
    .await?;
    if !claim.holds() {
        return Err(format!("the stopped evacuation claim was refused: {claim:?}").into());
    }
    let artifact_id = LocalArtifactId::new();
    if !pplx_space_sandbox_store::drain::record_stopped_evacuation_artifact(
        &fixture.pool,
        sandbox_id,
        node_id,
        artifact_id,
    )
    .await?
    {
        return Err("the stopped evacuation artifact was not recorded".into());
    }
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Disk,
        SnapshotState::Ready,
        "s3://space-test/stopped-evacuation?region=us-east-1",
        Some(node_id),
        Some((artifact_id, ArtifactKind::Disk, ArtifactOrigin::Stop)),
    )
    .await?;
    if !fixture
        .store
        .retire_executions_predating_current_stop(sandbox_id)
        .await?
    {
        return Err("the stopped execution was not retired".into());
    }
    let placed = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    assert_eq!(
        (placed.active_node_id, placed.target_node_id),
        (Some(node_id), None),
        "the claimed row has an active node and no target"
    );
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(
        !plan.stopped_evacuation_unplaced,
        "a claimed-but-placed sandbox still has its rootfs on its node, and nothing clears \
         the marker, so it must not read as evacuated"
    );
    assert_eq!(
        plan.node_name.as_deref(),
        Some(node_name),
        "a sandbox still on its active node is planned against that node"
    );

    // Mid-re-placement: `target_node_id` set, `active_node_id` NULL, as an
    // activation rollback to `stopped` leaves the row. This is the phase that
    // distinguishes `active_node_id IS NULL` from
    // `COALESCE(target_node_id, active_node_id) IS NULL`, and without it nothing
    // in the suite does — the other phases set an active node, or clear both, so
    // "harmonising" the refusal onto the same `COALESCE` the WARN's
    // `placement_node_id` uses would look like tidying an oversight and would
    // leave this test green. It would also stop the refusal firing exactly here,
    // handing the caller a pod bound to the drained node instead of a 503.
    let mut tx = fixture.pool.begin().await?;
    let converged = pplx_space_sandbox_store::quarantine::converge_activation_rollback(
        &mut *tx,
        node_id,
        sandbox_id,
        SandboxTransitionTargetState::Stopped,
        false,
    )
    .await?;
    tx.commit().await?;
    if !converged {
        return Err("the activation rollback matched nothing".into());
    }
    let rolled_back = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    assert!(
        rolled_back.target_node_id.is_some(),
        "the activation rollback must keep the node as the sandbox's target"
    );
    assert!(
        rolled_back.active_node_id.is_none(),
        "the activation rollback must leave nothing active on the node"
    );
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(
        plan.stopped_evacuation_unplaced,
        "a row with a target but nothing active, as an activation rollback to `stopped` \
         leaves it, must read as unplaced: the refusal keys on `active_node_id` alone, not \
         the placement `COALESCE`"
    );
    assert_eq!(
        plan.node_name.as_deref(),
        Some(node_name),
        "and the plan must still name the drained node"
    );

    // The drain then terminates the node: its row and, with it, its
    // `node_k8s` mapping are deleted while the row still targets it. Only
    // the execution's recorded node name can answer now.
    let terminating = drain_write::DrainColumnsUpdate {
        phase: Some(NodeDrainPhase::Terminating.as_str()),
        set_started_at: false,
        clear_started_at: false,
        terminate_decrement_capacity: None,
        drain_mode: None,
    };
    if !drain_write::update_drain_columns(&fixture.pool, node_id, terminating).await? {
        return Err("the nodes row is missing".into());
    }
    let mut tx = fixture.pool.begin().await?;
    let deleted = tombstone::delete_terminating_k8s_node(&mut *tx, node_id).await?;
    tx.commit().await?;
    if !deleted {
        return Err("the terminating node was not deleted".into());
    }
    assert!(
        lookup::k8s_node_identity(&fixture.pool, node_id)
            .await?
            .is_none(),
        "the terminated node's mapping is gone"
    );
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(
        plan.stopped_evacuation_unplaced,
        "the target-only row still reads as unplaced once its node is gone"
    );
    assert_eq!(
        plan.node_name.as_deref(),
        Some(node_name),
        "a placement node with no mapping must fall back to the execution's recorded node name"
    );

    // Torn down: the drain's release clears both placement columns, marker
    // still set. Now the refusal is right.
    if !fixture
        .store
        .release_stopped_evacuation_placement(sandbox_id, node_id)
        .await?
    {
        return Err("the stopped evacuation release matched nothing".into());
    }
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(
        plan.stopped_evacuation_unplaced,
        "an evacuation that has destroyed the local copy must read as unplaced — otherwise \
         the start is planned against a node that is about to disappear"
    );
    assert_eq!(
        plan.node_name.as_deref(),
        Some(node_name),
        "and the fallback still answers with the drained node, which is exactly why the \
         flag cannot be left to a missing node name"
    );

    // Unmarked and unplaced: not this feature's business. A start's stamp
    // drops the marker with the lifecycle change; a stop's puts the row back.
    for stamp in [
        ActionStamp::Start(action_stamp::StartSubstrate::ClaimsRestoring),
        ActionStamp::Stop,
    ] {
        if !action_stamp::stamp_action_lifecycle(&fixture.pool, sandbox_id, stamp).await? {
            return Err(format!("the {stamp:?} stamp was refused").into());
        }
    }
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(
        !plan.stopped_evacuation_unplaced,
        "an unplaced sandbox with no marker is some other path's problem, and flagging it \
         here would refuse starts this feature never touched"
    );

    // Unmarked with a target and nothing active: an ordinary start onto
    // another node that the node then rolls back to `stopped`. The target
    // without a marker must not stand in for one, or the restart after the
    // rollback would be refused.
    let other_node_id = NodeId::new();
    let other_node_name = "ip-10-0-0-52.ec2.internal";
    if !action_stamp::stamp_action_lifecycle(
        &fixture.pool,
        sandbox_id,
        ActionStamp::Start(action_stamp::StartSubstrate::ClaimsRestoring),
    )
    .await?
    {
        return Err("the start stamp was refused".into());
    }
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    place_on_node(
        &fixture,
        sandbox_id,
        other_node_id,
        other_node_name,
        "10.0.0.52",
    )
    .await?;
    let mut tx = fixture.pool.begin().await?;
    let converged = pplx_space_sandbox_store::quarantine::converge_activation_rollback(
        &mut *tx,
        other_node_id,
        sandbox_id,
        SandboxTransitionTargetState::Stopped,
        false,
    )
    .await?;
    tx.commit().await?;
    if !converged {
        return Err("the activation rollback on the other node matched nothing".into());
    }
    let rolled_back = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    assert_eq!(
        (
            rolled_back.active_node_id,
            rolled_back.target_node_id,
            rolled_back.evacuation_restore_target.as_deref(),
        ),
        (None, Some(other_node_id), None),
        "the rollback keeps the other node as the target, with nothing active and no marker"
    );
    let plan = fixture.store.restore_source_plan(sandbox_id).await?;
    assert!(
        !plan.stopped_evacuation_unplaced,
        "an unmarked row with a target and nothing active, as an ordinary activation \
         rollback leaves it, must not read as an unplaced stopped evacuation"
    );
    assert_eq!(
        plan.node_name.as_deref(),
        Some(other_node_name),
        "the plan names the rolled-back target through its mapping"
    );
    Ok(())
}

#[tokio::test]
async fn started_recovery_handoff_keeps_generation_when_local_source_is_not_allowed() -> TestResult
{
    // Arrange.
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let artifact_id = LocalArtifactId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    seed_ready_k8s_node(&fixture.pool, source_node_id, "source-node", "10.0.0.10").await?;
    mark_current_local_artifact(&fixture.pool, sandbox_id, artifact_id, ArtifactKind::Full).await?;
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Creating,
        "s3://space-test/creating-suspend?region=us-east-1",
        Some(source_node_id),
        Some((artifact_id, ArtifactKind::Full, ArtifactOrigin::Suspend)),
    )
    .await?;
    let generation = started_recovery_generation(&fixture.store, sandbox_id).await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation.get(),
            Some("stale-pod-uid"),
            Some("127.0.0.1"),
            None,
        )
        .await?;
    let activation_attempt_id = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            generation.get(),
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Started,
        )
        .await?;

    // Act.
    let outcome = fixture
        .store
        .replace_started_recovery_execution(sandbox_id, generation, None)
        .await?;

    // Assert.
    assert!(matches!(outcome, StartedRecoveryReplacement::Pending));
    let executions: Vec<(i64, String, bool, Option<Uuid>)> = sqlx::query_as(sql!(
        "SELECT generation, state, active, activation_attempt_id
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1
          ORDER BY generation"
    ))
    .bind(sandbox_id)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        executions,
        vec![(
            generation.get(),
            ActiveExecutionState::Recovering.as_str().to_string(),
            true,
            Some(activation_attempt_id.as_uuid()),
        )]
    );
    Ok(())
}

/// The `recovering` execution a started recovery claims for the sandbox.
async fn started_recovery_generation(
    store: &K8sStore,
    sandbox_id: SandboxId,
) -> TestResult<ExecutionGeneration> {
    match store.claim_started_recovery(sandbox_id).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => {
            Ok(ExecutionGeneration::new(generation)?)
        }
        other => Err(format!("expected a new started recovery execution, got {other:?}").into()),
    }
}

#[tokio::test]
async fn started_recovery_rejects_suspend_snapshot_older_than_recorded_activity() -> TestResult {
    // Arrange: the sandbox's node reports activity a minute after its suspend
    // snapshot was taken.
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let artifact_id = LocalArtifactId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    seed_ready_k8s_node(&fixture.pool, source_node_id, "source-node", "10.0.0.10").await?;
    let generation = started_recovery_generation(&fixture.store, sandbox_id).await?;
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: "source-node",
            node_uid: "uid-source-node",
            node_id: source_node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.10"),
            instance_id: None,
        })
        .await?;
    mark_current_local_artifact(&fixture.pool, sandbox_id, artifact_id, ArtifactKind::Full).await?;
    let snapshot = register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/stale-suspend?region=us-east-1",
        Some(source_node_id),
        Some((artifact_id, ArtifactKind::Full, ArtifactOrigin::Suspend)),
    )
    .await?;
    let snapshot_timestamp = pplx_space_snapshot_store::get(&fixture.pool, snapshot)
        .await?
        .ok_or("the snapshot is missing")?
        .timestamp();
    let activity = OffsetDateTime::from_unix_timestamp_nanos(snapshot_timestamp.as_nanosecond())?
        + Duration::from_secs(60);
    pplx_space_sandbox_store::ingest::advance_published_activity(
        &fixture.pool,
        source_node_id,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "last_used_at": activity,
            "last_access_at": activity,
            "last_command_at": activity,
        }]),
    )
    .await?;

    // Act.
    let context = fixture
        .store
        .started_recovery_restore_context(sandbox_id, generation)
        .await?;

    // Assert.
    assert!(matches!(
        context,
        StartedRecoveryRestoreContext::Unavailable
    ));
    Ok(())
}

/// Create `sandbox_id` and start it on a ready node `active_node_id`, as a
/// pooled wake's stamp places it (active node only, no target), then age its
/// last command an hour into the past.
async fn seed_started_on_active_node_idle_an_hour(
    pool: &PgPool,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
) -> TestResult {
    seed_ready_k8s_node(pool, active_node_id, "active-node", "10.0.0.14").await?;
    seed_sandbox(pool, sandbox_id, SandboxLifecycle::Creating).await?;
    if !action_stamp::stamp_pooled_post_wake(pool, sandbox_id, Some(active_node_id)).await? {
        return Err("the sandbox was not started on its node".into());
    }
    let aged = sqlx::query(sql!(
        "UPDATE sandboxes SET last_command_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the sandboxes row is missing".into());
    }
    Ok(())
}

#[tokio::test]
async fn started_recovery_source_publishing_counts_only_uploads_that_can_become_the_source()
-> TestResult {
    // Arrange: a started sandbox on `active` with no restore source, as in
    // the auto-suspend race before the node's upload lands. Its last command
    // was an hour ago.
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let active = NodeId::new();
    let other = NodeId::new();
    seed_ready_k8s_node(&fixture.pool, other, "other-node", "10.0.0.15").await?;
    seed_started_on_active_node_idle_an_hour(&fixture.pool, sandbox_id, active).await?;
    let publishing = || fixture.store.started_recovery_source_publishing(sandbox_id);
    assert!(!publishing().await?, "nothing uploading");

    // (origin, source node, snapshot age, latest attempt age, counts)
    let cases = [
        ("suspend", active, "0", "0", true),
        ("suspend", active, "0", "11 minutes", false),
        ("snapshot", active, "0", "0", false),
        ("suspend", other, "0", "0", false),
        ("suspend", active, "2 hours", "0", false),
    ];
    for (origin, source_node_id, age, attempt_age, expected) in cases {
        // Act: one `creating` full upload of this shape.
        let upload_id = SnapshotId::new();
        sqlx::query(sql!(
            "INSERT INTO snapshots
                 (id, sandbox_id, type, state, timestamp, last_attempt_at, source_node_id,
                  org_id, local_artifact_id, artifact_kind, artifact_origin,
                  artifact_snapshot_name)
             VALUES ($1, $2, 'full', 'creating', NOW() - $5::INTERVAL,
                     NOW() - $6::INTERVAL, $3,
                     '00000000-0000-0000-0000-000000000001',
                     $4, 'full', $7,
                     CASE WHEN $7 = 'snapshot' THEN 'checkpoint' END)"
        ))
        .bind(upload_id)
        .bind(sandbox_id)
        .bind(source_node_id)
        .bind(Uuid::now_v7())
        .bind(age)
        .bind(attempt_age)
        .bind(origin)
        .execute(&fixture.pool)
        .await?;

        // Assert.
        assert_eq!(
            publishing().await?,
            expected,
            "origin {origin}, from active node {}, age {age}, attempt age {attempt_age}",
            source_node_id == active,
        );
        let mut tx = fixture.pool.begin().await?;
        let deleted =
            pplx_space_snapshot_store::delete_snapshot_catalog(&mut *tx, upload_id).await?;
        tx.commit().await?;
        if !deleted {
            return Err("the upload's snapshot row was not deleted".into());
        }
    }
    Ok(())
}

#[tokio::test]
async fn started_recovery_source_publishing_ignores_upload_superseded_by_newer_full_snapshot()
-> TestResult {
    // Arrange: a started sandbox on `active` with an otherwise qualifying
    // `creating` suspend upload whose attempt just started.
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let active = NodeId::new();
    seed_started_on_active_node_idle_an_hour(&fixture.pool, sandbox_id, active).await?;
    let upload = register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Creating,
        "s3://space-test/settling-suspend?region=us-east-1",
        Some(active),
        Some((
            LocalArtifactId::new(),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
        )),
    )
    .await?;
    if !pplx_space_snapshot_store::upload::touch_attempt(&fixture.pool, upload).await? {
        return Err("the upload attempt was not stamped".into());
    }
    let publishing = || fixture.store.started_recovery_source_publishing(sandbox_id);
    assert!(publishing().await?, "a qualifying upload is settling");

    // Act: a newer full snapshot lands, so `no_newer_full_snapshot` would
    // reject the upload even once it is ready.
    let checkpoint = pplx_space_snapshot_store::NewSnapshot::new(
        SnapshotId::new(),
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse("s3://space-test/checkpoint?region=us-east-1")?,
    )
    .with_source_node_id(Some(active))
    .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
        Some(LocalArtifactId::new()),
        ArtifactKind::Full,
        ArtifactOrigin::Snapshot,
        Some(pplx_space_snapshot_model::SnapshotName::parse(
            "checkpoint",
        )?),
    )?);
    let mut tx = fixture.pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(&mut *tx, &checkpoint).await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the checkpoint was already registered".into());
    }

    // Assert: the superseded upload no longer holds the wake at 503.
    assert!(
        !publishing().await?,
        "an upload a newer full snapshot supersedes can never become the source"
    );
    Ok(())
}

#[tokio::test]
async fn started_recovery_treats_deleting_snapshot_as_unavailable() -> TestResult {
    // Arrange: a started sandbox whose marker-matched suspend snapshot is a
    // valid remote restore source.
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let artifact_id = LocalArtifactId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    seed_ready_k8s_node(
        &fixture.pool,
        source_node_id,
        "deleting-source-node",
        "10.0.0.11",
    )
    .await?;
    mark_current_local_artifact(&fixture.pool, sandbox_id, artifact_id, ArtifactKind::Full).await?;
    let snapshot = register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/deleting-suspend?region=us-east-1",
        Some(source_node_id),
        Some((artifact_id, ArtifactKind::Full, ArtifactOrigin::Suspend)),
    )
    .await?;
    let generation = started_recovery_generation(&fixture.store, sandbox_id).await?;

    // Sanity: while the snapshot is `ready`, recovery has a remote source.
    let context = fixture
        .store
        .started_recovery_restore_context(sandbox_id, generation)
        .await?;
    assert!(matches!(
        context,
        StartedRecoveryRestoreContext::Ready(StartedRecoveryRestoreSource::Remote { .. })
    ));

    // Act: a prune claim de-advertises the row; nothing else changes.
    let mut tx = fixture.pool.begin().await?;
    let claimed = pplx_space_snapshot_store::retention::claim(&mut *tx, snapshot).await?;
    tx.commit().await?;
    if !claimed {
        return Err("the prune claim matched nothing".into());
    }
    let context = fixture
        .store
        .started_recovery_restore_context(sandbox_id, generation)
        .await?;

    // Assert: the claimed row must read as gone, not as a restore source.
    assert!(matches!(
        context,
        StartedRecoveryRestoreContext::Unavailable
    ));
    Ok(())
}

#[tokio::test]
async fn started_recovery_handoff_reports_lost_ownership() -> TestResult {
    // Arrange.
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    // Act.
    let outcome = fixture
        .store
        .replace_started_recovery_execution(sandbox_id, ExecutionGeneration::new(1)?, None)
        .await?;

    // Assert.
    assert!(matches!(outcome, StartedRecoveryReplacement::OwnershipLost));
    Ok(())
}

async fn finish_suspended_execution_for_test(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
) -> TestResult<super::super::super::PublishedLocalArtifact> {
    finish_suspended_execution_with_artifact(fixture, sandbox_id, LocalArtifactId::new()).await
}

/// [`finish_suspended_execution_for_test`], committing the full artifact
/// `artifact_id`, for a test that registers that artifact's backup before
/// the suspend finalizes.
async fn finish_suspended_execution_with_artifact(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
) -> TestResult<super::super::super::PublishedLocalArtifact> {
    let claim = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    // The pod comes up (keeping a UID the execution already tracks) and the
    // suspend claims it, from `started` or `paused`, or finds its claim held.
    let pod_uid = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .and_then(|execution| execution.pod_uid)
        .map_or_else(
            || Uuid::now_v7().to_string(),
            |uid| uid.as_str().to_string(),
        );
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            claim.generation,
            Some(&pod_uid),
            Some("10.90.0.40"),
            None,
        )
        .await?;
    let suspend_claim = fixture
        .store
        .claim_suspend_execution(
            sandbox_id,
            ExecutionGeneration::new(claim.generation)?,
            &PodUid::parse(&pod_uid)?,
        )
        .await?;
    if !matches!(
        suspend_claim,
        SuspendExecutionClaim::Claimed | SuspendExecutionClaim::Existing
    ) {
        return Err(format!("the suspend claim was not taken: {suspend_claim:?}").into());
    }
    let execution = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("test execution must remain active");
    let generation = ExecutionGeneration::new(execution.generation)?;
    let pod_uid = execution
        .pod_uid
        .expect("test execution must have a pod UID");
    let published_artifact = super::super::super::PublishedLocalArtifact {
        id: artifact_id,
        kind: ArtifactKind::Full,
    };
    fixture
        .store
        .persist_or_accept_suspend_commit(sandbox_id, generation, &pod_uid, published_artifact)
        .await?;
    fixture
        .store
        .finish_suspended_execution(sandbox_id, generation, &pod_uid, published_artifact)
        .await?;
    Ok(published_artifact)
}

async fn insert_ready_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    uri: &str,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, timestamp, org_id)
         VALUES ($1, $2, 'full', 'ready', NOW() - INTERVAL '1 minute',
                 '00000000-0000-0000-0000-000000000001')"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
             (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, '00000000-0000-0000-0000-000000000001')"
    ))
    .bind(snapshot_id)
    .bind(uri)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

/// Write an already-expired restore lease onto the row, as a memory drop's
/// seal on a `suspended` row looks once it has outlived its TTL. No writer in
/// this build seals a `suspended` row, but the lease-clearing trigger keeps
/// such a seal (`20261124184807_sandboxes_keep_suspended_restore_lease`) for
/// the memory drop that writes it.
async fn set_expired_restore_lease(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let written = sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second',
                restore_lease_token = $2
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?
    .rows_affected();
    if written != 1 {
        return Err("the sandboxes row is missing".into());
    }
    Ok(())
}

/// Start the `creating` sandbox on a ready node with the pooled wake's stamp
/// (`stamp_pooled_post_wake`, which admits `creating`; a pooled row itself
/// starts `paused`), then put the node in a forced drain.
async fn place_on_force_draining_node(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    node_name: &str,
) -> TestResult {
    seed_ready_k8s_node(pool, node_id, node_name, "10.0.0.61").await?;
    if !action_stamp::stamp_pooled_post_wake(pool, sandbox_id, Some(node_id)).await? {
        return Err("the sandbox was not started on its node".into());
    }
    force_drain(pool, node_id).await?;
    Ok(())
}

/// Create the sandbox, start it on a force-draining node and pause it, then move it through the drain's
/// evacuation: its suspend claim (which writes the `evacuation_restore_target`
/// marker), the suspend's commit, and the evacuation's restore claim, which
/// writes no lease. Leaves the row `restoring` with marker `paused`, placed
/// on the node.
async fn seed_evacuation_restore(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    node_name: &str,
) -> TestResult {
    seed_sandbox(pool, sandbox_id, SandboxLifecycle::Creating).await?;
    place_on_force_draining_node(pool, sandbox_id, node_id, node_name).await?;
    if !action_stamp::stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Pause).await? {
        return Err("the pause stamp was refused".into());
    }
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Paused,
    )
    .await?
    {
        return Err("the evacuation suspend claim was refused".into());
    }
    pplx_space_sandbox_store::drain::commit_evacuation_suspend(pool, sandbox_id).await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(pool, sandbox_id, 0, 0, None)
        .await?
        .ok_or("the evacuation restore claim matched nothing")?;
    Ok(())
}

#[tokio::test]
async fn observe_user_restore_classifies_join_outcomes() -> TestResult {
    let fixture = postgres_store().await?;

    // A live markerless lease on a transient lifecycle: keep waiting.
    let leased = SandboxId::new();
    seed_sandbox(&fixture.pool, leased, SandboxLifecycle::Suspended).await?;
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        &fixture.pool,
        leased,
        90,
        Uuid::now_v7(),
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        None,
    )
    .await?
    .ok_or("the user restore claim matched nothing")?;
    let observation = fixture.store.observe_user_restore(leased).await?;
    let UserRestoreObservation::InFlight { lease_remaining } = observation else {
        panic!("live lease must observe as in-flight, got {observation:?}");
    };
    assert!(
        lease_remaining > Duration::ZERO && lease_remaining <= Duration::from_secs(90),
        "lease remaining must sit within the lease TTL, got {lease_remaining:?}"
    );

    // An expired lease on a transient lifecycle: the claim CAS adjudicates.
    // The lease is a memory drop's seal on a `suspended` row, which the
    // lease-clearing trigger keeps while the row stays `suspended`, aged out.
    let lapsed = SandboxId::new();
    seed_sandbox(&fixture.pool, lapsed, SandboxLifecycle::Suspended).await?;
    set_expired_restore_lease(&fixture.pool, lapsed).await?;
    assert_eq!(
        fixture.store.observe_user_restore(lapsed).await?,
        UserRestoreObservation::Claimable
    );
    let observations = fixture
        .store
        .observe_user_restores(&[leased, lapsed])
        .await?;
    assert!(matches!(
        observations.get(&leased),
        Some(UserRestoreObservation::InFlight { .. })
    ));
    assert_eq!(
        observations.get(&lapsed),
        Some(&UserRestoreObservation::Claimable)
    );

    // Started with a routable active execution: the owner finished.
    let routable = SandboxId::new();
    seed_sandbox(&fixture.pool, routable, SandboxLifecycle::Started).await?;
    let execution = fixture.store.ensure_active_execution_row(routable).await?;
    fixture
        .store
        .persist_pod_metadata(
            routable,
            execution.generation,
            Some("routable-pod-uid"),
            Some("127.0.0.1"),
            None,
        )
        .await?;
    assert_eq!(
        fixture.store.observe_user_restore(routable).await?,
        UserRestoreObservation::Routable {
            generation: execution.generation,
            pod_name: execution.pod_name,
            pod_ip: "127.0.0.1".to_string(),
        }
    );

    // A pod IP the pod's observation reported without a UID still routes:
    // the observation reads the IP, not the UID.
    let routable_without_uid = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        routable_without_uid,
        SandboxLifecycle::Started,
    )
    .await?;
    let uidless = fixture
        .store
        .ensure_active_execution_row(routable_without_uid)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            routable_without_uid,
            uidless.generation,
            None,
            Some("127.0.0.2"),
            None,
        )
        .await?;
    assert_eq!(
        fixture
            .store
            .observe_user_restore(routable_without_uid)
            .await?,
        UserRestoreObservation::Routable {
            generation: uidless.generation,
            pod_name: uidless.pod_name,
            pod_ip: "127.0.0.2".to_string(),
        }
    );

    // Started without a routable execution and no live lease: the
    // started-without-restore-context shape — joining cannot help.
    let phantom = SandboxId::new();
    seed_sandbox(&fixture.pool, phantom, SandboxLifecycle::Started).await?;
    assert_eq!(
        fixture.store.observe_user_restore(phantom).await?,
        UserRestoreObservation::StartedUnroutable
    );

    // A marker-owned restore belongs to the drain; the claim path (which
    // understands takeover semantics) adjudicates instead of the join, even
    // while the restore's fresh execution would hold a markerless row.
    let marked = SandboxId::new();
    seed_evacuation_restore(&fixture.pool, marked, NodeId::new(), "evacuating-node").await?;
    fixture.store.ensure_active_execution_row(marked).await?;
    assert_eq!(
        fixture.store.observe_user_restore(marked).await?,
        UserRestoreObservation::Claimable
    );

    Ok(())
}

fn user_fresh_restore_token(claim: RestoreClaim) -> Uuid {
    match claim {
        RestoreClaim::FreshFromSuspended {
            restore_lease_token: Some(token),
        } => token,
        other => panic!("expected user fresh restore claim, got {other:?}"),
    }
}

fn user_redrive_restore_token(claim: RestoreClaim) -> Uuid {
    match claim {
        RestoreClaim::RedroveRestoring {
            restore_lease_token: Some(token),
        } => token,
        other => panic!("expected user redrive restore claim, got {other:?}"),
    }
}

fn assert_evacuation_fresh_restore_claim(claim: RestoreClaim) {
    assert!(matches!(
        claim,
        RestoreClaim::FreshFromSuspended {
            restore_lease_token: None
        }
    ));
}

fn assert_evacuation_redrive_restore_claim(claim: RestoreClaim) {
    assert!(matches!(
        claim,
        RestoreClaim::RedroveRestoring {
            restore_lease_token: None
        }
    ));
}

#[test]
fn active_execution_state_round_trips() {
    for state in [
        ActiveExecutionState::Creating,
        ActiveExecutionState::Created,
        ActiveExecutionState::Recovering,
        ActiveExecutionState::RecoveryFailed,
        ActiveExecutionState::Running,
        ActiveExecutionState::Suspended,
    ] {
        let value = state.to_string();

        let parsed = value.parse::<ActiveExecutionState>();

        assert_eq!(value, state.as_str());
        assert_eq!(parsed, Ok(state));
    }
    "forgotten".parse::<ActiveExecutionState>().unwrap_err();
}

#[tokio::test(flavor = "current_thread")]
async fn missing_k8s_inventory_demotes_only_stale_ready_nodes() -> TestResult {
    let fixture = postgres_store().await?;
    let missing = Uuid::now_v7();
    let observed = Uuid::now_v7();
    let recent = Uuid::now_v7();
    let draining = Uuid::now_v7();
    let missing_name = format!("space-test-missing-{}", missing.simple());
    let observed_name = format!("space-test-observed-{}", observed.simple());
    let recent_name = format!("space-test-recent-{}", recent.simple());
    let draining_name = format!("space-test-draining-{}", draining.simple());

    for (node_id, node_name) in [
        (missing, missing_name.as_str()),
        (observed, observed_name.as_str()),
        (recent, recent_name.as_str()),
        (draining, draining_name.as_str()),
    ] {
        fixture
            .store
            .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                node_name,
                node_uid: &format!("uid-{node_id}"),
                node_id: NodeId::from_uuid(node_id),
                role: NodeRole::Worker,
                address: Some("10.0.0.20"),
                state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
                instance_id: None,
            })
            .await?;
    }

    sqlx::query(sql!(
        "UPDATE nodes
         SET last_heartbeat = NOW() - INTERVAL '1 hour'
         WHERE id = ANY($1::UUID[])"
    ))
    .bind(vec![missing, observed, draining])
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE node_k8s
         SET updated_at = NOW() - INTERVAL '1 hour'
         WHERE node_id = ANY($1::UUID[])"
    ))
    .bind(vec![missing, observed, draining])
    .execute(&fixture.pool)
    .await?;
    start_draining(&fixture.pool, NodeId::from_uuid(draining)).await?;

    // A sandbox resident on the missing node: its pod's placement recorded
    // there, and the sandbox started.
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
    let mut tx = fixture.pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(
        &mut *tx,
        sandbox_id,
        NodeId::from_uuid(missing),
    )
    .await?;
    tx.commit().await?;
    if !action_stamp::stamp_action_lifecycle(&fixture.pool, sandbox_id, ActionStamp::Resume).await?
    {
        return Err("the start stamp was refused".into());
    }

    let changed_from_empty_snapshot = fixture
        .store
        .demote_unobserved_k8s_nodes(&[], Duration::from_secs(60), 10)
        .await?;
    assert_eq!(
        changed_from_empty_snapshot,
        Vec::<String>::new(),
        "an empty Kubernetes snapshot must not demote any nodes"
    );

    let changed = fixture
        .store
        .demote_unobserved_k8s_nodes(
            std::slice::from_ref(&observed_name),
            Duration::from_secs(60),
            10,
        )
        .await?;

    assert_eq!(changed, vec![missing_name]);
    let mut states = Vec::new();
    for node_id in [missing, observed, recent, draining] {
        let state = stored_node(&fixture.pool, NodeId::from_uuid(node_id))
            .await?
            .state;
        states.extend(state.map(|state| (node_id, state)));
    }
    let state = |node_id| {
        states
            .iter()
            .find_map(|(id, state)| (*id == node_id).then_some(state.as_str()))
    };
    assert_eq!(state(missing), Some("registered"));
    assert_eq!(state(observed), Some("ready"));
    assert_eq!(state(recent), Some("ready"));
    assert_eq!(state(draining), Some("ready"));

    let sandbox = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    let placement = (
        sandbox.active_node_id.map(NodeId::as_uuid),
        sandbox.target_node_id.map(NodeId::as_uuid),
    );
    assert_eq!(placement, (Some(missing), Some(missing)));
    Ok(())
}

/// The admin inventory listing derives node state from node-api *pod*
/// readiness, which lags Kubernetes Node readiness during a node-api
/// rollout. It is not the lifecycle owner, so its `InsertOnly` write must
/// preserve a live `ready` node's state even when it observes an unready
/// pod — otherwise it recreates the same competing-writer oscillation the
/// placement fix removed (`kube_node_sync` writes `ready`, the listing
/// clobbers `registered`, the next sync restores `ready`).
#[tokio::test(flavor = "current_thread")]
async fn inventory_listing_insert_only_does_not_downgrade_ready_node() -> TestResult {
    let fixture = postgres_store().await?;

    // The lifecycle owner (`kube_node_sync`) reconciles the node to `ready`.
    let node_id = NodeId::new();
    let node_name = format!("space-test-inventory-node-{}", node_id.as_uuid().simple());
    fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-inv",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.50"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
        .await?;

    // The inventory listing observes an unready node-api pod (rollout) and
    // writes with insert-only semantics.
    fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-inv",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.50"),
            state: NodeStateWrite::InsertOnly(NodeLifecycleState::from_ready(false)),
            instance_id: None,
        })
        .await?;

    let state = stored_node(&fixture.pool, node_id).await?.state;
    assert_eq!(
        state.as_deref(),
        Some("ready"),
        "inventory listing must not downgrade a live ready node observed with an unready pod"
    );

    Ok(())
}

/// Pod placement must not own node lifecycle `state`. A live `ready`
/// node that has a pod placed on it must stay `ready`. The placement
/// writer previously clobbered `ready` -> `registered` on every pod
/// placement, and `kube_node_sync` then restored it on its next tick,
/// oscillating the ready-worker population and amplifying inventory
/// `changed=` churn.
#[tokio::test(flavor = "current_thread")]
async fn pod_placement_does_not_downgrade_ready_node_state() -> TestResult {
    let fixture = postgres_store().await?;

    // A live worker node reconciled to `ready` by the inventory owner.
    let node_id = NodeId::new();
    let node_name = format!("space-test-ready-node-{}", node_id.as_uuid().simple());
    fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-ready",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.30"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
        .await?;

    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    // A pod lands on the node.
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: &node_name,
            node_uid: "uid-ready",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.30"),
            instance_id: None,
        })
        .await?;

    let state = stored_node(&fixture.pool, node_id).await?.state;
    assert_eq!(
        state.as_deref(),
        Some("ready"),
        "pod placement must not downgrade a live ready node to registered"
    );

    // Placement with a CHANGED address exercises the conflict-update
    // branch (address differs, so the UPDATE actually fires): the address
    // is refreshed but `InsertOnly` still preserves the owner's `ready`
    // state.
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: &node_name,
            node_uid: "uid-ready",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.99"),
            instance_id: None,
        })
        .await?;
    let node = stored_node(&fixture.pool, node_id).await?;
    let (state, address) = (node.state, node.address.map(|address| address.to_string()));
    assert_eq!(
        state.as_deref(),
        Some("ready"),
        "conflict-update from placement must refresh address without downgrading state"
    );
    assert_eq!(
        address.as_deref(),
        Some("10.0.0.99"),
        "placement must refresh the node address"
    );

    // A genuinely new node discovered by placement (no prior inventory)
    // still gets an initial `registered` state on INSERT.
    let fresh_id = NodeId::new();
    let fresh_name = format!("space-test-fresh-node-{}", fresh_id.as_uuid().simple());
    let fresh_sandbox = SandboxId::new();
    seed_sandbox(&fixture.pool, fresh_sandbox, SandboxLifecycle::Started).await?;
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id: fresh_sandbox,
            node_name: &fresh_name,
            node_uid: "uid-fresh",
            node_id: fresh_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.31"),
            instance_id: None,
        })
        .await?;
    let fresh_state = stored_node(&fixture.pool, fresh_id).await?.state;
    assert_eq!(
        fresh_state.as_deref(),
        Some("registered"),
        "placement of a brand-new node still sets an initial registered state"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn materialization_claim_defers_when_suspend_commits_after_refresh() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
    place_on_force_draining_node(&fixture.pool, sandbox_id, node_id, "draining-node").await?;

    let refreshed = fixture.store.require_sandbox(sandbox_id).await?;
    assert_eq!(refreshed.lifecycle, SandboxLifecycle::Started.as_str());

    // The drain's evacuation claims the suspend, with no execution to suspend
    // yet, and holds the row lock until it commits.
    let mut suspend_tx = fixture.pool.begin().await?;
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        &mut *suspend_tx,
        sandbox_id,
        node_id,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the evacuation suspend claim was refused".into());
    }

    let store = fixture.store.clone();
    let mut claim_task = tokio::spawn(async move {
        store
            .ensure_active_execution_claim_for_lifecycle(
                sandbox_id,
                SandboxLifecycle::Started,
                None,
                None,
            )
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut claim_task)
            .await
            .is_err(),
        "materialization claim must wait for the concurrent suspend row lock"
    );

    suspend_tx.commit().await?;
    let result = tokio::time::timeout(Duration::from_secs(5), claim_task).await??;
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("materialization must defer after suspend commits"),
    };
    assert!(
        matches!(error, SubstrateError::SuspendInFlight { .. }),
        "expected retryable suspend ownership, got {error:?}"
    );

    let execution_count = stored_executions(&fixture.pool, sandbox_id).await?.len();
    assert_eq!(
        execution_count, 0,
        "deferred materialization must not allocate an execution generation"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn split_operation_stopped_start_retry_preserves_route_proof() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Stopped).await?;
    let id = sandbox_id;
    let route_a = SandboxActivationAttemptId::new();
    let claim = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            id,
            SandboxLifecycle::Stopped,
            None,
            Some((route_a, SandboxTransitionTargetState::Started)),
        )
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            claim.row.generation,
            Some("pod-proof"),
            Some("100.64.0.7"),
            None,
        )
        .await?;
    // Caller abandonment does not complete a stopped->started lifecycle; ownership
    // becomes reclaimable at the lease deadline, without rotating the route.
    assert!(
        !fixture
            .store
            .complete_activation_attempt(id, claim.row.generation, route_a)
            .await?
    );
    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1"))
        .bind(sandbox_id).execute(&fixture.pool).await?;
    let requested_b = SandboxActivationAttemptId::new_after(route_a).unwrap();
    let operation_b = fixture
        .store
        .assign_activation_attempt(
            id,
            claim.row.generation,
            requested_b,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    assert_ne!(operation_b, route_a);
    let (attempt, route) = active_fence(&fixture, sandbox_id).await?;
    let stored = (
        stored_lifecycle(&fixture.pool, sandbox_id).await?,
        route,
        attempt,
    );
    assert_eq!(
        stored,
        ("stopped".to_string(), Some(route_a), Some(operation_b))
    );
    Ok(())
}

async fn selected_route_pod_ip_refresh_is_fenced_by_complete_route(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let pod_uid = PodUid::parse("selected-pod-uid")?;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    // The route's attempt materializes the pod and completes; a later
    // operation's attempt then holds the execution under that route.
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let generation = execution.generation;
    let pod_name = execution.pod_name;
    let route = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            generation,
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Started,
        )
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some(pod_uid.as_str()),
            Some("10.90.0.7"),
            None,
        )
        .await?;
    if !fixture
        .store
        .complete_activation_attempt(sandbox_id, generation, route)
        .await?
    {
        return Err("the route's attempt did not complete".into());
    }
    let operation = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            generation,
            SandboxActivationAttemptId::new_after(route).ok_or("no attempt id after the route")?,
            SandboxTransitionTargetState::Started,
        )
        .await?;

    assert!(
        fixture
            .store
            .persist_selected_route_pod_ip(
                sandbox_id,
                generation,
                &pod_name,
                route,
                &pod_uid,
                PodIp::parse("10.90.0.8")?,
            )
            .await?,
        "the complete selected route may refresh its own dial address"
    );

    for (generation, pod_name, candidate_route, candidate_uid) in [
        (generation + 1, pod_name.as_str(), route, pod_uid.clone()),
        (generation, "replacement-pod", route, pod_uid.clone()),
        (
            generation,
            pod_name.as_str(),
            SandboxActivationAttemptId::new_after(operation).unwrap(),
            pod_uid.clone(),
        ),
        (
            generation,
            pod_name.as_str(),
            route,
            PodUid::parse("replacement-pod-uid")?,
        ),
    ] {
        assert!(
            !fixture
                .store
                .persist_selected_route_pod_ip(
                    sandbox_id,
                    generation,
                    pod_name,
                    candidate_route,
                    &candidate_uid,
                    PodIp::parse("10.90.0.99")?,
                )
                .await?,
            "stale selected-route evidence must not update the dial address"
        );
    }

    let persisted_ip = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .pod_ip;
    assert_eq!(persisted_ip.as_deref(), Some("10.90.0.8"));

    Ok(())
}

/// A stopped sandbox's start learns its new pod's IP only through the
/// selected route. The execution it leaves behind must be one suspend can
/// claim, as a created sandbox's is.
async fn selected_route_pod_ip_makes_a_started_execution_suspendable(
    fixture: &PostgresStore,
) -> TestResult {
    let pod_uid = PodUid::parse("started-pod-uid")?;
    let mut sandboxes = Vec::new();
    for state in ["created", "recovering"] {
        let sandbox_id = SandboxId::new();
        seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
        // A start's execution claim, or a started recovery's; the route's
        // attempt initializes the route, and the pod reports its UID.
        let generation = if state == "created" {
            fixture
                .store
                .ensure_active_execution_row(sandbox_id)
                .await?
                .generation
        } else {
            started_recovery_generation(&fixture.store, sandbox_id)
                .await?
                .get()
        };
        let pod_name = K8sStore::execution_pod_name(sandbox_id, generation);
        let route = fixture
            .store
            .assign_activation_attempt(
                sandbox_id,
                generation,
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )
            .await?;
        fixture
            .store
            .persist_pod_metadata(sandbox_id, generation, Some(pod_uid.as_str()), None, None)
            .await?;
        assert!(
            fixture
                .store
                .persist_selected_route_pod_ip(
                    sandbox_id,
                    generation,
                    &pod_name,
                    route,
                    &pod_uid,
                    PodIp::parse("10.90.0.10")?,
                )
                .await?
        );
        sandboxes.push((state, sandbox_id, ExecutionGeneration::new(generation)?));
    }

    for (state, sandbox_id, generation) in sandboxes {
        let claim = fixture
            .store
            .claim_suspend_execution(sandbox_id, generation, &pod_uid)
            .await;
        let stored: String = stored_active_execution(&fixture.pool, sandbox_id)
            .await?
            .state;
        if state == "created" {
            assert!(
                matches!(claim, Ok(SuspendExecutionClaim::Claimed)),
                "a started execution with a pod IP must be claimable: {claim:?}"
            );
            assert_eq!(stored, "running");
        } else {
            // The recovery flow owns promoting its own execution.
            assert!(claim.is_err(), "{claim:?}");
            assert_eq!(stored, "recovering");
        }
    }

    Ok(())
}

/// Each behavior runs against a store of its own, so none can depend on
/// rows another left behind.
mod k8s_store_postgres_behaviors {
    use super::*;

    macro_rules! behaviors {
        ($($behavior:ident),+ $(,)?) => {
            $(
                #[tokio::test(flavor = "current_thread")]
                async fn $behavior() -> TestResult {
                    super::$behavior(&postgres_store().await?).await
                }
            )+
        };
    }

    behaviors! {
        ensure_active_execution_row_is_idempotent,
        pod_materialization_claim_publishes_fresh_lease,
        started_recovery_claim_is_bounded_and_preserves_its_marker,
        failed_started_recovery_converges_unplaced_sandbox_with_current_snapshot,
        failed_started_recovery_converges_after_authoritative_pod_absence,
        failed_started_recovery_after_pod_absence_refuses_stale_snapshot,
        started_recovery_claim_on_lost_sandbox_mints_no_execution,
        failed_started_recovery_pod_absence_is_fenced_against_late_materialization,
        failed_started_recovery_without_current_snapshot_stays_started,
        failed_started_recovery_with_orphaned_snapshot_stays_started,
        stale_failed_started_recovery_does_not_converge_newer_execution,
        failed_started_recovery_without_attempt_does_not_steal_owned_generation,
        failed_started_recovery_follows_owned_successor_generation,
        failed_started_recovery_with_materialized_pod_stays_started,
        failed_started_recovery_with_node_placement_stays_started,
        failed_started_recovery_with_routable_pod_stays_started,
        started_recovery_follows_superseding_execution,
        stale_creating_started_recovery_claim_is_reclaimed,
        finish_active_execution_if_generation_guards_against_chained_bumps,
        abandon_created_unmaterialized_create_claim_preserves_observed_or_materialized_claim,
        abandon_unmaterialized_create_claim_retires_foreign_creating_claim,
        abandon_unmaterialized_create_claim_is_fenced_by_restore_lease_token,
        reset_active_execution_to_creating_reopens_a_scheduled_pinned_claim,
        transient_create_dodge_handoff_yields_fresh_claim,
        concurrent_handler_does_not_claim_g7_while_g6_create_is_in_flight,
        activation_attempt_assignment_is_monotonic_after_lease_expiry,
        route_less_activation_retains_completion_fence,
        completed_activation_cannot_release_a_later_clock_skewed_allocation,
        activation_attempt_assignment_adopts_route_less_legacy_resident_after_ack,
        suspend_superseded_activation_abandons_only_the_canonical_attempt,
        stale_generation_cannot_complete_or_abandon_reused_attempt,
        selected_route_pod_ip_refresh_is_fenced_by_complete_route,
        selected_route_pod_ip_makes_a_started_execution_suspendable,
        replacement_handler_claims_g7_after_lagging_g6_is_replaced,
        stale_generation_pod_metadata_does_not_update_new_active_execution,
        blank_pod_uid_decodes_as_absent_for_active_execution,
        persist_pod_metadata_normalizes_blank_pod_uid_to_null,
        persist_pod_metadata_reports_recovering_state_unchanged,
        forget_pod_tracking_if_generation_does_not_forget_newer_active_execution,
        forget_pod_tracking_if_generation_does_not_forget_successor_attempt,
        forget_pod_tracking_defers_to_suspend_finalization,
        explicit_teardown_forget_retires_execution_while_suspending,
        forget_pod_tracking_recovers_markerless_restoring_with_ready_snapshot,
        forget_pod_tracking_keeps_restoring_when_recovery_is_not_safe,
        forget_pod_tracking_recovers_started_suspended_by_node_after_current_backup,
        forget_pod_tracking_keeps_started_without_current_suspend_backup,
        unchanged_pod_metadata_does_not_touch_execution_row,
        unchanged_pod_node_placement_does_not_touch_current_rows,
        finishing_active_execution_preserves_active_node_for_replacement,
        finishing_active_execution_rolls_back_port_observation_failure,
        finish_suspended_execution_rejects_uncommitted_running_execution,
        suspend_commit_rejects_artifact_claimed_for_prune,
        finish_suspended_execution_rejects_mismatched_artifact,
        suspend_commit_finishes_after_exact_execution_is_forgotten,
        finish_suspended_execution_accepts_matching_projection_race,
        finish_suspended_execution_clears_active_node_but_preserves_target_node,
        finish_suspended_execution_deletes_bound_claimed_pool_slot,
        committed_suspend_artifact_belongs_to_the_active_execution,
        durable_suspend_snapshot_artifact_requires_this_suspends_snapshot,
        finish_suspended_execution_keeps_fresh_snapshot_portable,
        creating_snapshot_does_not_select_stale_remote_uri_until_ready,
        suspend_restore_selector_ignores_orphaned_storage_locations,
        stopped_disk_selector_requires_the_pinned_ready_disk_artifact,
        stopped_disk_selector_ignores_a_full_artifact_and_a_foreign_disk_artifact,
        stopped_disk_selector_agrees_with_the_retention_never_prune_guard,
        restoring_retry_uses_pre_restore_snapshot_when_late_branch_publishes_artifact,
        restoring_retry_refuses_prior_placement_snapshot_after_late_branch_artifact,
        restoring_retry_refuses_markerless_snapshot_after_late_branch_artifact,
        restoring_sandbox_selects_newest_ready_snapshot_after_placement_bump,
        forget_pod_tracking_keeps_restoring_with_late_branch_artifact,
        forget_pod_tracking_preserves_execution_history,
        forget_pod_tracking_deletes_bound_claimed_pool_slot,
        forget_pod_tracking_recovers_started_with_current_suspend_backup,
        forget_pod_tracking_clears_stale_marker_for_newest_current_suspend_backup,
        forget_pod_tracking_keeps_started_when_suspend_backup_is_unsafe,
        forget_pod_tracking_preserve_keeps_markerless_snapshot_selectable,
        begin_restore_lifecycle_preserves_retry_and_marker_claim_rules,
        user_restore_redrives_a_markerless_restoring_row_without_a_lease,
        evacuation_claim_takes_only_a_released_stopped_evacuation,
        a_fresh_stopped_claim_is_not_rolled_back_on_a_clean_failure,
        user_restore_lease_blocks_concurrent_redrive_until_expiry,
        expired_restore_lease_with_live_execution_stays_in_flight,
        a_dead_owners_unsent_restore_is_taken_over_once_its_fence_expires,
        the_markerless_lease_claim_takes_over_an_expired_fence,
        a_dispatched_restore_keeps_its_ownership_window,
        a_restore_without_its_owners_fence_keeps_its_ownership_window,
        a_re_drive_with_the_switch_off_takes_no_fence_over,
        a_renewed_fence_keeps_a_live_owners_restore,
        a_confirmed_dispatch_leaves_nothing_to_take_over,
        an_owners_rollback_before_its_wake_lets_the_next_claim_take_over,
        a_re_drive_refused_after_its_takeover_leaves_the_row_to_the_next,
        a_rolled_back_restore_keeps_its_window_unless_its_fence_is_the_latest_word,
        clean_redrive_failure_releases_restore_lease_for_immediate_retry,
        stale_restore_rollback_is_guarded_by_lease_token,
        restore_rollback_requires_fresh_claim_and_clean_failure,
        failed_restore_revert_retires_only_its_own_proven_execution,
        without_retirement_a_failed_restore_revert_moves_only_the_lifecycle,
        owned_restore_completion_requires_its_lease_and_a_routable_execution,
        started_recovery_followers_succeed_only_on_a_started_sandbox,
        prepare_wake_preserves_restore_source_boundary,
        prepare_wake_sandbox_restores_suspended_lifecycle,
        restored_generation_accepts_late_pod_metadata,
        persist_k8s_node_inventory_stores_canonical_role,
        upsert_clears_drain_state_when_k8s_node_uid_changes,
        upsert_preserves_drain_state_when_k8s_node_uid_unchanged,
        persist_k8s_node_inventory_repairs_missing_and_stale_address,
        azrebalance_variant_uid_change_does_not_leak_stale_drain_state_or_drain_started_at,
        node_registration_refuses_when_tombstoned,
        clear_command_ready_pending_is_a_cas_against_the_reaper,
        wake_signal_classifies_post_wake_flip_by_recency_not_lease,
        post_wake_update_does_not_resurrect_quarantined_sandbox,
    }

    /// A third connection beside the held retirement and the blocked
    /// persist, for the probe that sees the persist wait on the row lock.
    #[tokio::test(flavor = "current_thread")]
    async fn persist_pod_metadata_reports_noop_when_retirement_commits_mid_write() -> TestResult {
        super::persist_pod_metadata_reports_noop_when_retirement_commits_mid_write(
            &postgres_store_with_max_connections(3).await?,
        )
        .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn started_recovery_does_not_recreate_execution_after_teardown() -> TestResult {
    // Arrange: recovery observed `started`, then waits behind teardown's
    // sandbox-row lock while teardown retires the active execution.
    let fixture = postgres_store_with_max_connections(5).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    let mut teardown = fixture.pool.begin().await?;
    row_locks::lock_id(&mut *teardown, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;
    pplx_space_sandbox_store::delete::mark_deleting(&mut *teardown, sandbox_id).await?;
    if !k8s_executions::retire::finish_active(&mut *teardown, sandbox_id, "terminated").await? {
        return Err("teardown retired no execution".into());
    }

    let recovery_store = fixture.store.clone();
    let recovery =
        tokio::spawn(async move { recovery_store.claim_started_recovery(sandbox_id).await });
    wait_for_blocked_query(
        &fixture.pool,
        "%SELECT s.lifecycle, n.drain_engine%FOR UPDATE OF s%",
        None,
    )
    .await?;

    // Act.
    teardown.commit().await?;
    let error = tokio::time::timeout(Duration::from_secs(5), recovery)
        .await??
        .expect_err("recovery must lose to the committed teardown lifecycle");

    // Assert.
    assert!(matches!(error, SubstrateError::Conflict { .. }));
    let active_executions: i64 = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(active_executions, 0);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn started_recovery_maps_concurrent_suspend_to_retryable_deferral() -> TestResult {
    // Arrange: access observed `started`, then waits behind suspend's
    // sandbox-row lock while suspend claims the authoritative lifecycle.
    let fixture = postgres_store_with_max_connections(5).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("suspending-pod-uid"),
            Some("10.90.0.41"),
            None,
        )
        .await?;

    let mut suspend = fixture.pool.begin().await?;
    row_locks::lock_id(&mut *suspend, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;
    if !pplx_space_sandbox_store::suspend::claim(
        &mut *suspend,
        sandbox_id,
        ExecutionGeneration::new(execution.generation)?,
        &PodUid::parse("suspending-pod-uid")?,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the suspend claim was refused".into());
    }

    let recovery_store = fixture.store.clone();
    let recovery =
        tokio::spawn(async move { recovery_store.claim_started_recovery(sandbox_id).await });
    wait_for_blocked_query(
        &fixture.pool,
        "%SELECT s.lifecycle, n.drain_engine%FOR UPDATE OF s%",
        None,
    )
    .await?;

    // Act.
    suspend.commit().await?;
    let error = tokio::time::timeout(Duration::from_secs(5), recovery)
        .await??
        .expect_err("recovery must defer to the committed suspend lifecycle");

    // Assert: the atomic claim boundary preserves retryability and does not
    // allocate a successor after the caller's stale `started` read.
    assert!(matches!(error, SubstrateError::SuspendInFlight { .. }));
    let generations: Vec<i64> = stored_executions(&fixture.pool, sandbox_id)
        .await?
        .iter()
        .map(|execution| execution.generation)
        .collect();
    assert_eq!(generations, vec![1]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_claim_loses_to_cleanup_recovery_transitions() -> TestResult {
    for lifecycle in [SandboxLifecycle::Restoring, SandboxLifecycle::Started] {
        concurrent_claim_loses_to_cleanup_recovery(lifecycle).await?;
    }
    Ok(())
}

async fn concurrent_claim_loses_to_cleanup_recovery(lifecycle: SandboxLifecycle) -> TestResult {
    let fixture = postgres_store_with_max_connections(5).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, lifecycle).await?;
    match lifecycle {
        SandboxLifecycle::Restoring => {
            insert_ready_full_snapshot(
                &fixture.pool,
                sandbox_id,
                "s3://space-test/concurrent-markerless-cleanup?region=us-east-1",
            )
            .await?;
        }
        SandboxLifecycle::Started => {
            let artifact_id = LocalArtifactId::new();
            mark_current_local_artifact(&fixture.pool, sandbox_id, artifact_id, ArtifactKind::Full)
                .await?;
            insert_ready_full_snapshot_relative_to_lifecycle(
                &fixture.pool,
                sandbox_id,
                "s3://space-test/concurrent-started-cleanup?region=us-east-1",
                1,
                Some(artifact_id),
            )
            .await?;
        }
        _ => unreachable!("test only covers cleanup recovery lifecycles"),
    }
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    let mut cleanup = Db::from(fixture.pool.clone()).begin().await?;
    assert!(K8sStore::lock_sandbox_for_execution_mutation_in(&mut cleanup, sandbox_id).await?);
    assert!(
        fixture
            .store
            .finish_active_execution_generation_in(
                &mut cleanup,
                sandbox_id,
                execution.generation,
                "forgotten",
            )
            .await?
    );
    fixture
        .store
        .clear_pod_tracking_in(&mut cleanup, sandbox_id, PlacementClock::Bump)
        .await?;
    fixture
        .store
        .recover_markerless_restoring_after_execution_cleanup_in(&mut cleanup, sandbox_id)
        .await?;
    fixture
        .store
        .recover_started_after_suspend_cleanup_in(&mut cleanup, sandbox_id)
        .await?;

    let claim_store = fixture.store.clone();
    let claim = tokio::spawn(async move {
        claim_store
            .ensure_active_execution_claim_for_lifecycle(sandbox_id, lifecycle, None, None)
            .await
    });
    wait_for_blocked_query(
        &fixture.pool,
        "%SELECT s.lifecycle, n.drain_engine%FOR UPDATE OF s%",
        None,
    )
    .await?;

    cleanup.commit().await?;
    let claim_error = match tokio::time::timeout(Duration::from_secs(5), claim).await?? {
        Err(error) => error,
        Ok(_) => panic!("claim must observe the committed cleanup recovery"),
    };
    assert!(matches!(claim_error, SubstrateError::Conflict { .. }));

    let recovered_lifecycle = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    let active_executions = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(recovered_lifecycle, SandboxLifecycle::Suspended.as_str());
    assert_eq!(active_executions, 0);

    Ok(())
}

/// A dropped leader A's delayed create-claim cleanup must serialize against
/// a follower B's lease takeover of the same still-`creating` generation.
/// The two touch different rows (A retires the execution; B rewrites the
/// sandbox lease), so nothing forces an ordering unless A locks the sandbox
/// row `FOR UPDATE` before reading the token. Here B holds that lock open
/// while A's stale-token cleanup runs concurrently: A must block on the
/// lock, then read B's committed token and no-op, leaving B's adopted
/// generation intact. Without the lock, A retires B's claim on a stale
/// READ COMMITTED snapshot (the sequential fenced test cannot see this —
/// there B's token is already committed before A starts).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abandon_unmaterialized_create_claim_serializes_with_lease_takeover() -> TestResult {
    // Arrange: a still-`creating` generation that leader A owns via its
    // restore lease token.
    let fixture = postgres_store_with_max_connections(5).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    let token_a = Uuid::now_v7();
    let token_b = Uuid::now_v7();
    pplx_space_sandbox_store::restore_lease::claim_markerless_restoring_lease(
        &fixture.pool,
        sandbox_id,
        120,
        token_a,
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
    )
    .await?
    .ok_or("leader A's lease claim matched nothing")?;
    let claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert!(claim.created);
    let generation = claim.row.generation;

    // Follower B takes over: lock the sandbox row and rewrite the lease to
    // token B, holding the transaction open across A's cleanup attempt.
    let mut takeover = fixture.pool.begin().await?;
    row_locks::lock_id(&mut *takeover, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '120 seconds'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(token_b)
    .execute(&mut *takeover)
    .await?;

    // A's stale cleanup (its OLD token) runs concurrently; it must block on
    // the sandbox row lock B holds rather than retire on a stale snapshot.
    let cleanup_store = fixture.store.clone();
    let cleanup = tokio::spawn(async move {
        cleanup_store
            .abandon_unmaterialized_create_claim_by_generation(
                sandbox_id,
                generation,
                Some(token_a),
                None,
            )
            .await
    });
    wait_for_blocked_query(
        &fixture.pool,
        "%SELECT restore_lease_token FROM sandboxes WHERE id = $1 FOR UPDATE%",
        None,
    )
    .await?;

    // Act: B commits the takeover; A unblocks and reads token B.
    takeover.commit().await?;
    let cleanup_result = tokio::time::timeout(Duration::from_secs(5), cleanup).await??;

    // Assert: A no-ops (its token no longer matches) and B's adopted
    // generation survives; the current owner B can still retire it.
    assert!(
        !cleanup_result?,
        "A's stale-token cleanup must no-op after B's committed takeover"
    );
    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_some(),
        "B's adopted generation must survive A's serialized cleanup"
    );
    assert!(
        fixture
            .store
            .abandon_unmaterialized_create_claim_by_generation(
                sandbox_id,
                generation,
                Some(token_b),
                None,
            )
            .await?,
        "the current lease owner B must still be able to retire the generation"
    );

    Ok(())
}

/// The text of the generation-scoped pod-tracking cleanup's row lock
/// (`row_locks::lock_lifecycle_with_active_node_drain`), as
/// `pg_stat_activity` shows it while it waits.
const CLEANUP_LOCK_PATTERN: &str = "%FROM sandboxes s%LEFT JOIN nodes n%FOR UPDATE OF s%";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pod_placement_and_cleanup_do_not_deadlock() -> TestResult {
    // Arrange.
    let fixture = postgres_store_with_max_connections(5).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let node_id = NodeId::new();
    let mut sandbox_blocker = fixture.pool.begin().await?;
    row_locks::lock_id(&mut *sandbox_blocker, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;

    let cleanup_store = fixture.store.clone();
    let cleanup = tokio::spawn(async move {
        cleanup_store
            .forget_pod_tracking_if_generation(
                sandbox_id,
                execution.generation,
                PodTrackingCleanupCause::MissingPodObservation,
            )
            .await
    });
    // The cleanup's lock: the row lock that also reads the node's drain.
    wait_for_blocked_query(&fixture.pool, CLEANUP_LOCK_PATTERN, None).await?;

    let placement_store = fixture.store.clone();
    let placement = tokio::spawn(async move {
        placement_store
            .persist_pod_node_placement(PodNodePlacement {
                sandbox_id,
                node_name: "worker-node-placement-race",
                node_uid: "worker-node-placement-race-uid",
                node_id,
                role: NodeRole::Worker,
                address: Some("10.90.0.11"),
                instance_id: None,
            })
            .await
    });
    // The placement's row lock, and the cleanup's still behind it.
    wait_for_blocked_query_count(
        &fixture.pool,
        "%SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE%",
        Some(CLEANUP_LOCK_PATTERN),
        2,
    )
    .await?;

    // Act.
    sandbox_blocker.commit().await?;
    let cleanup_result = tokio::time::timeout(Duration::from_secs(5), cleanup).await??;
    let placement_result = tokio::time::timeout(Duration::from_secs(5), placement).await??;

    // Assert.
    cleanup_result?;
    placement_result?;
    let sandbox = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    let (placement, active_node_id) = (sandbox.placement, sandbox.active_node_id);
    let active_executions = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert_eq!(active_executions, 0);

    Ok(())
}

/// A pod placement that preserves node `state` (`InsertOnly`) must not
/// spuriously fail when a concurrent writer inserts the same node id.
/// Under READ COMMITTED the placement's `INSERT ... ON CONFLICT` blocks on
/// the unique index while the concurrent insert is in flight; when it
/// commits, the ON CONFLICT arm locks a row that is invisible to the
/// placement statement's snapshot and the change-detection WHERE skips the
/// now-redundant update (address and role already match). The single-query
/// fallback SELECT cannot see the row either, so without the ownership
/// re-check the placement would abort with a bogus "conflicts with a
/// non-Kubernetes node" error. The row must instead be recognized as an
/// existing Kubernetes node and its `ready` state left intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pod_placement_survives_concurrent_insert_of_same_node() -> TestResult {
    // Arrange.
    let fixture = postgres_store_with_max_connections(5).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let node_id = NodeId::new();
    let node_name = format!("space-test-race-node-{}", node_id.as_uuid().simple());

    // A concurrent writer inserts the node as `ready` but holds the
    // transaction open, so the row is not yet visible to other snapshots.
    let mut inserter = fixture.pool.begin().await?;
    let inserter_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *inserter)
        .await?;
    if !register_k8s_node(
        &mut *inserter,
        K8sNodeRegistration {
            node_id,
            name: &node_name,
            uid: "uid-race",
            role: NodeRole::Worker,
            address: Some("10.0.0.40"),
            state: NodeLifecycleState::Ready.as_str(),
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?
    {
        return Err("the concurrent registration wrote nothing".into());
    }

    // Placement for the same node id blocks on the unique index while the
    // concurrent insert is uncommitted; it writes the same address/role so
    // the change-detection WHERE will skip the update once it proceeds.
    let placement_store = fixture.store.clone();
    let placement_name = node_name.clone();
    let placement = tokio::spawn(async move {
        placement_store
            .persist_pod_node_placement(PodNodePlacement {
                sandbox_id,
                node_name: &placement_name,
                node_uid: "uid-race",
                node_id,
                role: NodeRole::Worker,
                address: Some("10.0.0.40"),
                instance_id: None,
            })
            .await
    });
    wait_until_blocked_by(&fixture.pool, inserter_pid).await?;

    // Act. Release the concurrent insert; placement's ON CONFLICT now
    // resolves against a row invisible to its statement snapshot.
    inserter.commit().await?;
    let placement_result = tokio::time::timeout(Duration::from_secs(5), placement).await??;

    // Assert. Placement succeeds and the concurrent writer's `ready` state
    // is preserved (not clobbered to `registered`).
    placement_result?;
    let state = stored_node(&fixture.pool, node_id).await?.state;
    assert_eq!(
        state.as_deref(),
        Some("ready"),
        "concurrent-insert race must preserve the node's ready state"
    );

    Ok(())
}

async fn wait_for_blocked_query(
    pool: &PgPool,
    query_pattern: &str,
    alternate_pattern: Option<&str>,
) -> TestResult {
    wait_for_blocked_query_count(pool, query_pattern, alternate_pattern, 1).await
}

/// Waits until a backend in this test's database is waiting on a lock that
/// `holder_pid` holds. Unlike `wait_for_blocked_query`, it does not read the
/// waiting statement's SQL text, so a rewrite of that statement cannot break
/// the wait.
async fn wait_until_blocked_by(pool: &PgPool, holder_pid: i32) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar(sql!(
                "SELECT EXISTS (
                     SELECT 1
                       FROM pg_stat_activity
                      WHERE datname = current_database()
                        AND wait_event_type = 'Lock'
                        AND $1 = ANY(pg_blocking_pids(pid))
                 )"
            ))
            .bind(holder_pid)
            .fetch_one(pool)
            .await?;
            if blocked {
                return Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

async fn wait_for_blocked_query_count(
    pool: &PgPool,
    query_pattern: &str,
    alternate_pattern: Option<&str>,
    minimum_count: i64,
) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar(sql!(
                "SELECT COUNT(*) >= $3
                 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND pid <> pg_backend_pid()
                   AND wait_event_type = 'Lock'
                   AND (query LIKE $1 OR ($2::TEXT IS NOT NULL AND query LIKE $2))"
            ))
            .bind(query_pattern)
            .bind(alternate_pattern)
            .bind(minimum_count)
            .fetch_one(pool)
            .await?;
            if blocked {
                return Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

/// The data-plane wake signal cannot rely on the restore lease surviving
/// the post-wake flip: the `sandboxes_clear_restore_lease` BEFORE UPDATE
/// trigger nulls the lease inside any write that leaves the row
/// non-`restoring`, so the flip and the lease-clear land atomically. The
/// post-flip listener-rebind window is therefore only observable through
/// `lifecycle_changed_at` recency — which is what
/// `fetch_sandbox_wake_signal` must classify on.
async fn wake_signal_classifies_post_wake_flip_by_recency_not_lease(
    fixture: &PostgresStore,
) -> TestResult {
    use crate::controllers::sandbox::{POST_WAKE_LISTENER_REBIND_GRACE, fetch_sandbox_wake_signal};
    use pplx_space_sandbox_model::SandboxLifecycle;

    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;

    // Claim a user restore lease through the real claim path.
    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    user_fresh_restore_token(claim);
    let lease_expires_at: Option<OffsetDateTime> = sqlx::query_scalar(sql!(
        "SELECT restore_lease_expires_at FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(
        lease_expires_at.is_some(),
        "user restore claim must install a restore lease"
    );

    // While `restoring`, the wake signal classifies as waking off the
    // lifecycle alone.
    let signal = fetch_sandbox_wake_signal(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
    )
    .await?
    .expect("sandbox row must exist");
    assert_eq!(signal.lifecycle, Some(SandboxLifecycle::Restoring));
    assert!(
        signal.is_plausibly_waking(),
        "restoring row must classify as waking"
    );

    // Finalize the wake through the wake's real completion CAS, as
    // `complete_wake_lifecycle` calls it; the lease-clear and
    // lifecycle-changed-at triggers fire inside this UPDATE.
    assert!(
        pplx_space_sandbox_store::wake::complete_wake(&fixture.pool, sandbox_id, true).await?,
        "the wake's completion CAS must move the `restoring` row to `started`"
    );

    let (lease_expires_at, lease_token): (Option<OffsetDateTime>, Option<Uuid>) =
        sqlx::query_as(sql!(
            "SELECT restore_lease_expires_at, restore_lease_token
               FROM sandboxes
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        (lease_expires_at, lease_token),
        (None, None),
        "the lifecycle flip to `started` must clear the restore lease atomically"
    );

    // The just-woken row still classifies as waking — via flip recency,
    // with no lease left to consult.
    let signal = fetch_sandbox_wake_signal(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
    )
    .await?
    .expect("sandbox row must exist");
    assert_eq!(signal.lifecycle, Some(SandboxLifecycle::Started));
    assert!(
        signal.lifecycle_changed_recently,
        "the post-wake flip must register as a recent lifecycle change"
    );
    assert!(
        signal.is_plausibly_waking(),
        "just-woken started row must classify as waking via the recent flip"
    );

    // Once the flip ages past the listener-rebind grace, the same
    // `started` row is a genuine fault, not a wake in progress.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $1)
          WHERE id = $2"
    ))
    .bind(POST_WAKE_LISTENER_REBIND_GRACE.as_secs_f64() + 1.0)
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;
    let signal = fetch_sandbox_wake_signal(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
    )
    .await?
    .expect("sandbox row must exist");
    assert_eq!(signal.lifecycle, Some(SandboxLifecycle::Started));
    assert!(
        !signal.lifecycle_changed_recently && !signal.is_plausibly_waking(),
        "a settled started row past the rebind grace must classify as a fault"
    );

    Ok(())
}

async fn post_wake_update_does_not_resurrect_quarantined_sandbox(
    fixture: &PostgresStore,
) -> TestResult {
    use crate::controllers::sandbox::update_and_fetch_post_wake_sandbox;

    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_started_on_node(&fixture.pool, sandbox_id, node_id, "quarantining-node").await?;
    // The node publishes a quarantine hold for the row it runs.
    let quarantined = pplx_space_sandbox_store::ingest::mark_published_quarantined(
        &fixture.pool,
        node_id,
        serde_json::json!([{ "sandbox_id": sandbox_id, "from_lifecycle": "started" }]),
    )
    .await?;
    if quarantined != [sandbox_id] {
        return Err("the published quarantine did not flip the sandbox".into());
    }

    let err = update_and_fetch_post_wake_sandbox(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
        None,
    )
    .await
    .expect_err("quarantine must win the post-wake CAS");
    assert!(
        err.to_string().contains("lifecycle CAS"),
        "unexpected error: {err}"
    );

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "quarantined");

    Ok(())
}

/// Register a ready Kubernetes worker named `node_name`, then create
/// `sandbox_id` as the create path does and finalize it `started` on that
/// node.
async fn seed_started_on_node(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    node_name: &str,
) -> TestResult {
    seed_ready_k8s_node(pool, node_id, node_name, "10.0.0.61").await?;
    seed_sandbox(pool, sandbox_id, SandboxLifecycle::Creating).await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        true,
        None,
    )
    .await?
    {
        return Err("the create finalize matched nothing".into());
    }
    Ok(())
}

/// Create `sandbox_id` and finalize it `started` before its guest reported
/// command readiness, which leaves `command_ready_pending` set.
async fn seed_started_command_ready_pending(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    seed_sandbox(pool, sandbox_id, SandboxLifecycle::Creating).await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        pool, sandbox_id, "started", "unplaced", None, false, None,
    )
    .await?
    {
        return Err("the create finalize matched nothing".into());
    }
    Ok(())
}

/// `clear_command_ready_pending` claims only a `started` row whose marker is
/// still set. The command-ready reaper's `started -> failed` flip clears the
/// marker in the same statement, so a clear that loses that race claims
/// nothing and a concurrent access can't hand back a client to a reaped
/// (deleting) pod.
async fn clear_command_ready_pending_is_a_cas_against_the_reaper(
    fixture: &PostgresStore,
) -> TestResult {
    // A started + marker row: the clear claims it and the marker is gone.
    let started = SandboxId::new();
    seed_started_command_ready_pending(&fixture.pool, started).await?;
    assert!(
        fixture.store.clear_command_ready_pending(started).await?,
        "clearing a started + marker row must claim it"
    );
    let still_pending: bool = sqlx::query_scalar(sql!(
        "SELECT command_ready_pending FROM sandboxes WHERE id = $1"
    ))
    .bind(started)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(!still_pending, "the marker must be cleared");
    // A second clear claims nothing (marker already gone) — benign.
    assert!(
        !fixture.store.clear_command_ready_pending(started).await?,
        "re-clearing an already-cleared row must claim nothing"
    );

    // A row the reaper already flipped to `failed`: its flip cleared the
    // marker, so the clear must NOT claim it — that is the lost-race signal
    // the access path uses to avoid returning a client to a doomed pod.
    let reaped = SandboxId::new();
    seed_started_command_ready_pending(&fixture.pool, reaped).await?;
    pplx_space_sandbox_store::sweeper::reap_command_ready_pending(&fixture.pool, reaped, "k8s")
        .await?
        .ok_or("the reaper did not fail the sandbox")?;
    assert!(
        !fixture.store.clear_command_ready_pending(reaped).await?,
        "a reaped row must not be claimed by the access-path clear"
    );

    Ok(())
}

async fn ensure_active_execution_row_is_idempotent(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;

    let first = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    let second = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;

    assert!(first.created);
    assert!(!second.created);
    assert_eq!(first.row.generation, 1);
    assert_eq!(first.row.pod_name, second.row.pod_name);
    assert_eq!(
        first.row.pod_name,
        format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple())
    );
    let status = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("active execution should exist");
    assert_eq!(status.state, ActiveExecutionState::Creating);
    assert!(!status.create_age_expired);

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
         SET updated_at = NOW() - make_interval(secs => $2)
         WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS + 1)
    .execute(&fixture.pool)
    .await?;
    let aged = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("active execution should exist");
    assert!(aged.create_age_expired);

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            first.row.generation,
            Some("pod-uid"),
            Some("10.90.0.7"),
            None,
        )
        .await?;
    let ExecutionRow { state, pod_ip, .. } =
        stored_active_execution(&fixture.pool, sandbox_id).await?;
    assert_eq!(state, "running");
    assert_eq!(pod_ip.as_deref(), Some("10.90.0.7"));
    Ok(())
}

async fn pod_materialization_claim_publishes_fresh_lease(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            claim.row.generation,
            Some("stale-pod-uid"),
            Some("10.90.0.8"),
            None,
        )
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
         SET updated_at = NOW() - make_interval(secs => $2)
         WHERE sandbox_id = $1 AND generation = $3 AND active"
    ))
    .bind(sandbox_id)
    .bind(super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS + 1)
    .bind(claim.row.generation)
    .execute(&fixture.pool)
    .await?;

    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .expect("active execution should exist")
            .create_age_expired
    );

    assert!(
        fixture
            .store
            .claim_active_execution_pod_materialization(
                sandbox_id,
                claim.row.generation,
                SandboxLifecycle::Started,
            )
            .await?,
        "active execution should claim pod materialization"
    );

    let status = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("active execution should exist");
    assert_eq!(status.state, ActiveExecutionState::Creating);
    assert_eq!(status.pod_uid, None);
    assert_eq!(status.pod_ip, None);
    assert!(!status.create_age_expired);

    Ok(())
}

async fn started_recovery_claim_is_bounded_and_preserves_its_marker(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let first = fixture.store.claim_started_recovery(typed).await?;
    let concurrent_create = fixture.store.claim_started_recovery(typed).await?;
    let generation = match first {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    assert!(matches!(
        concurrent_create,
        StartedRecoveryClaim::InFlight {
            generation: concurrent_generation,
            lease_remaining,
        } if concurrent_generation == generation && !lease_remaining.is_zero()
    ));

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("pod-uid"),
            Some("10.90.0.8"),
            None,
        )
        .await?;
    let state: String = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .state;
    assert_eq!(state, "recovering");
    assert_eq!(
        fixture
            .store
            .observe_started_recovery(typed, generation)
            .await?,
        StartedRecoveryObservation::Pending
    );
    fixture
        .store
        .complete_started_recovery(
            typed,
            generation,
            None,
            StartedRecoveryCompletion::Succeeded,
        )
        .await?;
    assert_eq!(
        fixture
            .store
            .observe_started_recovery(typed, generation)
            .await?,
        StartedRecoveryObservation::Succeeded {
            generation,
            pod_name: K8sStore::execution_pod_name(sandbox_id, generation),
            pod_ip: "10.90.0.8".to_string(),
        }
    );
    let recovery = fixture.store.claim_started_recovery(typed).await?;
    assert_eq!(
        recovery,
        StartedRecoveryClaim::ExistingExecution { generation }
    );
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("pod-uid"),
            Some("10.90.0.8"),
            None,
        )
        .await?;
    let state: String = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .state;
    assert_eq!(state, "recovering");
    assert!(matches!(
        fixture.store.claim_started_recovery(typed).await?,
        StartedRecoveryClaim::InFlight {
            generation: concurrent_generation,
            lease_remaining,
        } if concurrent_generation == generation && !lease_remaining.is_zero()
    ));

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
         SET updated_at = NOW() - make_interval(secs => $2)
         WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(recovery_lease_ttl_secs() + 1)
    .execute(&fixture.pool)
    .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("replacement-pod-uid"),
            Some("10.90.0.8"),
            None,
        )
        .await?;
    assert_eq!(
        fixture.store.claim_started_recovery(typed).await?,
        StartedRecoveryClaim::ExistingExecution { generation }
    );

    fixture
        .store
        .complete_started_recovery(
            typed,
            generation,
            None,
            StartedRecoveryCompletion::Succeeded,
        )
        .await?;
    let state: String = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .state;
    assert_eq!(state, "running");

    assert_eq!(
        fixture.store.claim_started_recovery(typed).await?,
        StartedRecoveryClaim::ExistingExecution { generation }
    );
    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;
    assert_eq!(
        fixture
            .store
            .observe_started_recovery(typed, generation)
            .await?,
        StartedRecoveryObservation::Failed
    );
    assert_eq!(
        fixture.store.claim_started_recovery(typed).await?,
        StartedRecoveryClaim::ExistingExecution { generation }
    );

    Ok(())
}

async fn failed_started_recovery_converges_unplaced_sandbox_with_current_snapshot(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/failed-started-recovery?region=us-east-1",
        -1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };

    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(
        lifecycle, "suspended",
        "terminal recovery failure should converge a recoverable started sandbox"
    );
    let ExecutionRow { state, active, .. } =
        stored_execution(&fixture.pool, sandbox_id, generation).await?;
    assert_eq!(state, "recovery_failed");
    assert!(!active, "converged failed execution must be retired");
    assert_eq!(
        fixture
            .store
            .persist_pod_metadata(
                sandbox_id,
                generation,
                Some("late-pod-uid"),
                Some("10.90.0.9"),
                None,
            )
            .await?,
        None,
        "late pod metadata must not resurrect a converged failed execution"
    );

    Ok(())
}

async fn failed_started_recovery_without_current_snapshot_stays_started(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };

    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "started");
    let state: String = stored_execution(&fixture.pool, sandbox_id, generation)
        .await?
        .state;
    assert_eq!(state, "recovery_failed");

    Ok(())
}

async fn failed_started_recovery_converges_after_authoritative_pod_absence(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/pod-absence-current?region=us-east-1",
        -1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("failed-pod-uid"), None, None)
        .await?;
    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    assert_eq!(
        stored_lifecycle(&fixture.pool, sandbox_id).await?,
        "started",
        "pod evidence must initially block failed-restore convergence"
    );

    assert_eq!(
        fixture
            .store
            .converge_failed_recovery_after_pod_absence_if_generation(
                sandbox_id,
                generation,
                Some("failed-pod-uid"),
                None,
                None,
            )
            .await?,
        FailedRecoveryPodAbsenceOutcome::ConvergedSuspended
    );

    // The failed execution must be retired (`suspended`/`recovery_failed`/
    // `active = false`) with its pod identity cleared.
    insta::assert_yaml_snapshot!(
        execution_by_generation_row(&fixture.pool, sandbox_id, generation).await?
    );

    Ok(())
}

/// A sandbox given up as lost is `failed` with its execution retired. A wake
/// that still reaches started recovery must be refused without allocating a
/// generation, so a retrying client stops minting executions.
async fn started_recovery_claim_on_lost_sandbox_mints_no_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_started_on_node(&fixture.pool, sandbox_id, node_id, "lost-node").await?;
    // Recovery fails with no restore source, then the give-up for a gone
    // node flips the row `failed` and writes its execution off.
    let generation = match fixture.store.claim_started_recovery(sandbox_id).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => return Err(format!("expected a new execution claim, got {other:?}").into()),
    };
    fixture
        .store
        .complete_started_recovery(
            sandbox_id,
            generation,
            None,
            StartedRecoveryCompletion::Failed,
        )
        .await?;
    let mut give_up = fixture.pool.begin().await?;
    row_locks::lock_id(&mut *give_up, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;
    if !pplx_space_sandbox_store::lost::mark_started_lost(
        &mut *give_up,
        sandbox_id,
        node_id,
        generation,
        pplx_space_sandbox_store::lost::DEAD_UPLOAD_SETTLE,
    )
    .await?
    {
        return Err("the lost give-up did not flip the sandbox".into());
    }
    pplx_space_sandbox_store::lost::write_off_lost_sandboxes(&mut *give_up, node_id, &[sandbox_id])
        .await?;
    give_up.commit().await?;

    let claim = fixture.store.claim_started_recovery(sandbox_id).await;
    assert!(
        matches!(claim, Err(SubstrateError::Conflict { .. })),
        "a lost sandbox must not be recovered, got {claim:?}"
    );
    let executions = stored_executions(&fixture.pool, sandbox_id).await?;
    let newest = executions
        .iter()
        .map(|execution| execution.generation)
        .max();
    assert_eq!((executions.len(), newest), (1, Some(generation)));
    Ok(())
}

async fn failed_started_recovery_after_pod_absence_refuses_stale_snapshot(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    let node_id = NodeId::new();
    seed_started_on_node(&fixture.pool, sandbox_id, node_id, "commanded-node").await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/pod-absence-stale?region=us-east-1",
        -1,
        None,
    )
    .await?;
    // The node reports a command after that snapshot (at the row's
    // database-stamped `updated_at`), then the pod teardown unplaces the row
    // without bumping its placement clock.
    let commanded_at = stored_sandbox_record(&fixture.pool, sandbox_id)
        .await?
        .updated_at
        .format(&time::format_description::well_known::Rfc3339)?;
    pplx_space_sandbox_store::ingest::advance_published_activity(
        &fixture.pool,
        node_id,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "last_used_at": commanded_at,
            "last_access_at": null,
            "last_command_at": commanded_at,
        }]),
    )
    .await?;
    let mut teardown = fixture.pool.begin().await?;
    if !pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown_preserving_placement_clock(
        &mut *teardown,
        sandbox_id,
    )
    .await?
    {
        return Err("the pod teardown did not unplace the sandbox".into());
    }
    teardown.commit().await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("failed-pod-uid"), None, None)
        .await?;
    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    assert_eq!(
        fixture
            .store
            .converge_failed_recovery_after_pod_absence_if_generation(
                sandbox_id,
                generation,
                Some("failed-pod-uid"),
                None,
                None,
            )
            .await?,
        FailedRecoveryPodAbsenceOutcome::ClaimPreserved
    );
    // Stale bytes must never be restored: lifecycle stays `started`, the
    // failed claim remains owned (`active`), and the authoritatively absent
    // pod metadata stays cleared.
    insta::assert_yaml_snapshot!(
        execution_by_generation_row(&fixture.pool, sandbox_id, generation).await?
    );

    // This is the reachable pod-less, route-less RecoveryFailed row. Neither
    // allocation entry point may silently treat it as a resident. Both roll
    // back without publishing a route or retaining a new operation lease.
    let candidate = SandboxActivationAttemptId::new();
    for direct_assignment in [true, false] {
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
        let result = if direct_assignment {
            fixture
                .store
                .assign_activation_attempt(
                    typed,
                    generation,
                    candidate,
                    SandboxTransitionTargetState::Started,
                )
                .await
                .map(|_| ())
        } else {
            fixture
                .store
                .begin_activation_execution_row(
                    typed,
                    candidate,
                    SandboxTransitionTargetState::Started,
                )
                .await
                .map(|_| ())
        };
        let counters = capture.finish();
        assert!(matches!(result, Err(SubstrateError::Unavailable { .. })));
        assert_eq!(
            counters
                .iter()
                .filter(
                    |counter| counter.name == "sandbox.api.k8s.route_identity.decision"
                        && counter
                            .tags
                            .iter()
                            .any(|tag| tag == "reason:rotation_required_unclassified")
                )
                .count(),
            1
        );
        let row = fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .unwrap();
        assert_eq!(row.activation_attempt_id, None);
        assert_eq!(row.route_activation_id, None);
        assert_eq!(row.state, ActiveExecutionState::RecoveryFailed);
    }
    // A subsequent Started access owns recovery through this bounded lease;
    // it changes the state before assignment, without restoring stale bytes.
    assert_eq!(
        fixture.store.claim_started_recovery(typed).await?,
        StartedRecoveryClaim::ExistingExecution { generation }
    );
    let assigned = fixture
        .store
        .assign_activation_attempt(
            typed,
            generation,
            candidate,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    let row = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .unwrap();
    assert_eq!(row.state, ActiveExecutionState::Recovering);
    assert_eq!(row.route_activation_id, Some(assigned));
    assert_eq!(row.activation_attempt_id, Some(assigned));

    Ok(())
}

async fn failed_started_recovery_pod_absence_is_fenced_against_late_materialization(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/pod-absence-race?region=us-east-1",
        -1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("observed-pod-uid"), None, None)
        .await?;
    // A replacement pod materializes after the observer saw
    // `observed-pod-uid` gone; the recovering execution keeps its state and
    // the failure then lands on the row tracking the late pod.
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("late-pod-uid"), None, None)
        .await?;
    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    assert_eq!(
        fixture
            .store
            .converge_failed_recovery_after_pod_absence_if_generation(
                sandbox_id,
                generation,
                Some("observed-pod-uid"),
                None,
                None,
            )
            .await?,
        FailedRecoveryPodAbsenceOutcome::NotMatched
    );
    // The race must leave the claim untouched: `started`/`active`, with the
    // late-materialized pod uid intact.
    insta::assert_yaml_snapshot!(
        execution_by_generation_row(&fixture.pool, sandbox_id, generation).await?
    );

    Ok(())
}

async fn failed_started_recovery_with_orphaned_snapshot_stays_started(
    fixture: &PostgresStore,
) -> TestResult {
    for artifact_id in [None, Some(Uuid::now_v7())] {
        let sandbox_id = SandboxId::new();
        let typed = sandbox_id;
        insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
        if let Some(artifact_id) = artifact_id {
            mark_current_local_artifact(
                &fixture.pool,
                sandbox_id,
                LocalArtifactId::from_uuid(artifact_id),
                ArtifactKind::Full,
            )
            .await?;
        }
        let snapshot_id = insert_ready_full_snapshot_relative_to_lifecycle(
            &fixture.pool,
            sandbox_id,
            "s3://space-test/orphaned-failed-started-recovery?region=us-east-1",
            1,
            artifact_id.map(LocalArtifactId::from_uuid),
        )
        .await?;
        // No writer is known to leave an attached location with
        // `orphaned_at` set: every orphaning write also detaches it. The raw
        // seed stays because this test is the only one reaching the revert
        // check's `ssl.orphaned_at IS NULL`, through
        // `failed_repair_revert_eligibility`:
        // crates/l30_storage/sandbox/portability/src/lib.rs:1214 for the
        // marked pass and :1434 for the markerless one.
        sqlx::query(sql!(
            "UPDATE snapshot_storage_locations
                SET orphaned_at = NOW()
              WHERE snapshot_id = $1"
        ))
        .bind(snapshot_id)
        .execute(&fixture.pool)
        .await?;
        let generation = match fixture.store.claim_started_recovery(typed).await? {
            StartedRecoveryClaim::CreatedExecution { generation } => generation,
            other => panic!("expected a new execution claim, got {other:?}"),
        };

        fixture
            .store
            .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
            .await?;

        let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
        assert_eq!(lifecycle, "started");
    }

    Ok(())
}

async fn stale_failed_started_recovery_does_not_converge_newer_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/stale-failed-started-recovery?region=us-east-1",
        1,
        None,
    )
    .await?;
    let stale_generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    let successor = fixture
        .store
        .replace_active_execution_claim_if_generation(typed, stale_generation, "replaced", None)
        .await?
        .expect("active recovery generation should be replaced");

    fixture
        .store
        .complete_started_recovery(
            typed,
            stale_generation,
            None,
            StartedRecoveryCompletion::Failed,
        )
        .await?;

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "started");
    let active = stored_active_execution(&fixture.pool, sandbox_id).await?;
    let active = (active.generation, active.state);
    assert_eq!(
        active,
        (
            successor.row.generation,
            ActiveExecutionState::Recovering.as_str().to_string(),
        )
    );

    Ok(())
}

/// The active execution's activation fence, `(activation_attempt_id,
/// route_activation_id)`, as the store's status read returns it.
async fn active_fence(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
) -> TestResult<(
    Option<SandboxActivationAttemptId>,
    Option<SandboxActivationAttemptId>,
)> {
    let status = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .ok_or("the sandbox has no active execution")?;
    Ok((status.activation_attempt_id, status.route_activation_id))
}

/// [`active_fence`], failing unless the active execution is the one at
/// `generation`.
async fn active_fence_at(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<(
    Option<SandboxActivationAttemptId>,
    Option<SandboxActivationAttemptId>,
)> {
    let status = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .filter(|status| status.generation == generation)
        .ok_or("the sandbox has no active execution at that generation")?;
    Ok((status.activation_attempt_id, status.route_activation_id))
}

async fn failed_started_recovery_follows_owned_successor_generation(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    let activation_attempt_id = SandboxActivationAttemptId::new();
    let artifact_id = LocalArtifactId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    mark_current_local_artifact(&fixture.pool, sandbox_id, artifact_id, ArtifactKind::Full).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/owned-successor-failed-recovery?region=us-east-1",
        1,
        Some(artifact_id),
    )
    .await?;
    let initial_generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    let materialization = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            typed,
            SandboxLifecycle::Started,
            None,
            Some((activation_attempt_id, SandboxTransitionTargetState::Started)),
        )
        .await?;
    assert_eq!(materialization.row.generation, initial_generation);
    let replacement = match fixture
        .store
        .replace_started_recovery_execution(
            typed,
            ExecutionGeneration::new(initial_generation)?,
            None,
        )
        .await?
    {
        StartedRecoveryReplacement::Replaced { claim, .. } => claim,
        other => panic!("expected an owned successor execution, got {other:?}"),
    };

    let preserved_owner = active_fence_at(fixture, sandbox_id, replacement.row.generation).await?;
    assert_eq!(
        preserved_owner,
        (Some(activation_attempt_id), Some(activation_attempt_id))
    );
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND generation = $2 AND active"
    ))
    .bind(sandbox_id)
    .bind(replacement.row.generation)
    .execute(&fixture.pool)
    .await?;
    let successor_attempt_id = fixture
        .store
        .assign_activation_attempt(
            typed,
            replacement.row.generation,
            activation_attempt_id,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    assert!(
        successor_attempt_id > activation_attempt_id,
        "a stale proposal after handoff must advance beyond the preserved route owner"
    );

    fixture
        .store
        .complete_started_recovery(
            typed,
            initial_generation,
            Some(successor_attempt_id),
            StartedRecoveryCompletion::Failed,
        )
        .await?;

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "suspended");
    let successor: (String, bool, Option<Uuid>, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT state, active, activation_attempt_id, route_activation_id
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(replacement.row.generation)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        successor,
        (
            "recovery_failed".to_string(),
            false,
            None,
            Some(activation_attempt_id.as_uuid()),
        ),
        "terminal recovery must release the lease while preserving the route high-water mark"
    );

    Ok(())
}

async fn failed_started_recovery_without_attempt_does_not_steal_owned_generation(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    let activation_attempt_id = SandboxActivationAttemptId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/same-generation-owner?region=us-east-1",
        -1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    let materialization = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            typed,
            SandboxLifecycle::Started,
            None,
            Some((activation_attempt_id, SandboxTransitionTargetState::Started)),
        )
        .await?;
    assert_eq!(materialization.row.generation, generation);

    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "started");
    let ExecutionRow { state, active, .. } =
        stored_execution(&fixture.pool, sandbox_id, generation).await?;
    // Only the active execution carries a fence the status read returns;
    // an inactive one at this generation reads as holding none.
    let attempt = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .filter(|status| status.generation == generation)
        .and_then(|status| status.activation_attempt_id);
    let execution = (state, active, attempt);
    assert_eq!(
        execution,
        (
            ActiveExecutionState::Recovering.as_str().to_string(),
            true,
            Some(activation_attempt_id),
        )
    );

    Ok(())
}

async fn failed_started_recovery_with_materialized_pod_stays_started(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/materialized-failed-started-recovery?region=us-east-1",
        -1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("pending-pod-uid"), None, None)
        .await?;

    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(
        lifecycle, "started",
        "a materialized Kubernetes pod must block lifecycle convergence"
    );

    Ok(())
}

async fn failed_started_recovery_with_node_placement_stays_started(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    let node_id = NodeId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/placed-failed-started-recovery?region=us-east-1",
        -1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: "placed-recovery-node",
            node_uid: "placed-recovery-node-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.90.0.10"),
            instance_id: None,
        })
        .await?;

    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    // A materialized pod placement blocks lifecycle convergence: the row
    // must stay `started`/`on_node` and pin exactly the placed node.
    insta::assert_yaml_snapshot!(
        sandbox_placement_row(&fixture.pool, sandbox_id).await?,
        {
            ".active_node_id" => insta::dynamic_redaction(move |value, _path| {
                assert_eq!(
                    value.as_str(),
                    Some(node_id.to_string().as_str()),
                    "placement must pin the recovery's placed node"
                );
                "[node_id]"
            }),
        }
    );

    Ok(())
}

async fn failed_started_recovery_with_routable_pod_stays_started(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/routable-failed-started-recovery?region=us-east-1",
        1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("routable-pod-uid"),
            Some("10.90.0.8"),
            None,
        )
        .await?;

    fixture
        .store
        .complete_started_recovery(typed, generation, None, StartedRecoveryCompletion::Failed)
        .await?;

    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "started");
    let state: String = stored_execution(&fixture.pool, sandbox_id, generation)
        .await?
        .state;
    assert_eq!(state, "recovery_failed");

    Ok(())
}

async fn stale_creating_started_recovery_claim_is_reclaimed(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let created = fixture.store.ensure_active_execution_claim(typed).await?;
    assert!(created.created);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
         SET updated_at = NOW() - make_interval(secs => $2)
         WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(recovery_lease_ttl_secs() + 1)
    .execute(&fixture.pool)
    .await?;

    let reclaimed = fixture.store.claim_started_recovery(typed).await?;

    assert_eq!(
        reclaimed,
        StartedRecoveryClaim::ExistingExecution {
            generation: created.row.generation,
        }
    );
    let state: String = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .state;
    assert_eq!(state, "recovering");
    Ok(())
}

async fn started_recovery_follows_superseding_execution(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed = sandbox_id;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let first_generation = match fixture.store.claim_started_recovery(typed).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    let replacement = fixture
        .store
        .replace_active_execution_claim_if_generation(typed, first_generation, "replaced", None)
        .await?
        .expect("active recovery generation should be replaced");

    let pending = fixture
        .store
        .observe_started_recovery(typed, first_generation)
        .await?;

    assert_eq!(pending, StartedRecoveryObservation::Pending);

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            replacement.row.generation,
            Some("replacement-pod-uid"),
            Some("10.90.0.9"),
            None,
        )
        .await?;

    let still_pending = fixture
        .store
        .observe_started_recovery(typed, first_generation)
        .await?;

    assert_eq!(still_pending, StartedRecoveryObservation::Pending);

    fixture
        .store
        .complete_started_recovery(
            typed,
            first_generation,
            None,
            StartedRecoveryCompletion::Succeeded,
        )
        .await?;

    let succeeded = fixture
        .store
        .observe_started_recovery(typed, first_generation)
        .await?;

    assert_eq!(
        succeeded,
        StartedRecoveryObservation::Succeeded {
            generation: replacement.row.generation,
            pod_name: replacement.row.pod_name,
            pod_ip: "10.90.0.9".to_string(),
        }
    );
    Ok(())
}

/// The wake path's transient-create dodge hands its finished generation
/// off WITHOUT pre-inserting the successor claim. A successor row in
/// `creating` state that the next `ensure_pod_exists` round did not
/// insert itself trips the concurrent-create dedupe guard
/// (`claim.created == false`), so the replacement pod would never be
/// created and the wake would wedge until timeout.
async fn transient_create_dodge_handoff_yields_fresh_claim(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let typed = sandbox_id;

    let first = fixture.store.ensure_active_execution_claim(typed).await?;
    assert!(first.created);

    // The trap shape: replace_… pre-inserts the successor in `creating`,
    // so a later claim attempt dedupes against it instead of inserting.
    let replaced = fixture
        .store
        .replace_active_execution_claim_if_generation(typed, first.row.generation, "replaced", None)
        .await?
        .expect("replacement claim");
    let reacquired = fixture.store.ensure_active_execution_claim(typed).await?;
    assert!(!reacquired.created);
    assert_eq!(reacquired.row.state, ActiveExecutionState::Creating);
    assert_eq!(reacquired.row.generation, replaced.row.generation);

    // The dodge contract: finishing the generation without a successor
    // makes the next claim a fresh insert (`created == true`), which is
    // what lets the wake loop's second round create the replacement pod.
    assert!(
        fixture
            .store
            .finish_active_execution_if_generation(sandbox_id, replaced.row.generation, "replaced",)
            .await?
    );
    let fresh = fixture.store.ensure_active_execution_claim(typed).await?;
    assert!(fresh.created);
    assert_eq!(fresh.row.state, ActiveExecutionState::Creating);
    assert!(fresh.row.generation > replaced.row.generation);

    Ok(())
}

async fn finish_active_execution_if_generation_guards_against_chained_bumps(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let first = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    assert_eq!(first.generation, 1);

    // Arrange: one restorer retires generation 1 and allocates generation 2.
    assert!(
        fixture
            .store
            .finish_active_execution_if_generation(sandbox_id, first.generation, "replaced")
            .await?
    );
    let second = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    assert_eq!(second.generation, 2);

    // Act: a lagging restorer still holding generation 1 tries to finish.
    assert!(
        !fixture
            .store
            .finish_active_execution_if_generation(sandbox_id, first.generation, "replaced")
            .await?
    );

    // Assert: generation 2 remains active.
    let converged = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    assert_eq!(converged.generation, 2);
    assert_eq!(converged.pod_name, second.pod_name);

    Ok(())
}

async fn abandon_created_unmaterialized_create_claim_preserves_observed_or_materialized_claim(
    fixture: &PostgresStore,
) -> TestResult {
    let observed_sandbox_id = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        observed_sandbox_id,
        SandboxLifecycle::Started,
    )
    .await?;
    let winner = fixture
        .store
        .ensure_active_execution_claim(observed_sandbox_id)
        .await?;
    assert!(winner.created);
    let observed = fixture
        .store
        .ensure_active_execution_claim(observed_sandbox_id)
        .await?;
    assert!(!observed.created);

    let abandoned_observed = fixture
        .store
        .abandon_created_unmaterialized_create_claim(observed_sandbox_id, &observed)
        .await?;

    assert!(!abandoned_observed);
    let active_observed = fixture
        .store
        .active_execution_status(observed_sandbox_id)
        .await?
        .expect("observed execution should remain active");
    assert_eq!(active_observed.generation, winner.row.generation);

    let materialized_sandbox_id = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        materialized_sandbox_id,
        SandboxLifecycle::Started,
    )
    .await?;
    let materialized = fixture
        .store
        .ensure_active_execution_claim(materialized_sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            materialized_sandbox_id,
            materialized.row.generation,
            Some("materialized-pod-uid"),
            None,
            None,
        )
        .await?;

    let abandoned_materialized = fixture
        .store
        .abandon_created_unmaterialized_create_claim(materialized_sandbox_id, &materialized)
        .await?;

    assert!(!abandoned_materialized);
    let active_materialized = fixture
        .store
        .active_execution_status(materialized_sandbox_id)
        .await?
        .expect("materialized execution should remain active");
    assert_eq!(active_materialized.generation, materialized.row.generation);
    assert_eq!(
        active_materialized.pod_uid.as_ref().map(PodUid::as_str),
        Some("materialized-pod-uid")
    );

    let unmaterialized_sandbox_id = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        unmaterialized_sandbox_id,
        SandboxLifecycle::Started,
    )
    .await?;
    let unmaterialized = fixture
        .store
        .ensure_active_execution_claim(unmaterialized_sandbox_id)
        .await?;

    let abandoned_unmaterialized = fixture
        .store
        .abandon_created_unmaterialized_create_claim(unmaterialized_sandbox_id, &unmaterialized)
        .await?;

    assert!(abandoned_unmaterialized);
    assert!(
        fixture
            .store
            .active_execution_status(unmaterialized_sandbox_id)
            .await?
            .is_none()
    );
    let terminal_state: String = stored_execution(
        &fixture.pool,
        unmaterialized_sandbox_id,
        unmaterialized.row.generation,
    )
    .await?
    .state;
    assert_eq!(terminal_state, "replaced");

    Ok(())
}

/// The re-drive failure path retires a `creating` claim it did NOT create
/// (`claim.created == false` on a retry): the created-guarded wrapper must
/// refuse it, the no-guard variant must retire it, and a materialized row
/// must stay protected by the SQL CAS either way.
async fn abandon_unmaterialized_create_claim_retires_foreign_creating_claim(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    let winner = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert!(winner.created);
    let retry = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert!(!retry.created);

    // The created-guarded wrapper refuses a claim this request didn't make.
    assert!(
        !fixture
            .store
            .abandon_created_unmaterialized_create_claim(sandbox_id, &retry)
            .await?
    );
    // The no-guard variant retires it: nothing is in flight behind it once
    // the re-drive deleted the pinned pod.
    assert!(
        fixture
            .store
            .abandon_unmaterialized_create_claim(sandbox_id, &retry)
            .await?
    );
    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_none()
    );

    // A materialized row is protected by the SQL CAS even without the
    // created guard.
    let materialized_sandbox_id = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        materialized_sandbox_id,
        SandboxLifecycle::Restoring,
    )
    .await?;
    let materialized = fixture
        .store
        .ensure_active_execution_claim(materialized_sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            materialized_sandbox_id,
            materialized.row.generation,
            Some("redrive-materialized-pod-uid"),
            None,
            None,
        )
        .await?;
    assert!(
        !fixture
            .store
            .abandon_unmaterialized_create_claim(materialized_sandbox_id, &materialized)
            .await?
    );
    assert!(
        fixture
            .store
            .active_execution_status(materialized_sandbox_id)
            .await?
            .is_some()
    );

    Ok(())
}

/// Create `sandbox_id`, suspend it, and claim its user restore under
/// `token`, leased for 120 seconds.
async fn seed_restoring_under_lease(
    pool: &PgPool,
    sandbox_id: SandboxId,
    token: Uuid,
) -> TestResult {
    seed_sandbox(pool, sandbox_id, SandboxLifecycle::Suspended).await?;
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        pool,
        sandbox_id,
        120,
        token,
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        None,
    )
    .await?
    .ok_or("the user restore claim matched nothing")?;
    Ok(())
}

/// The re-drive cancellation guard's background retirement is fenced on the
/// leader's restore-lease token: once a follower B has taken over the same
/// still-`creating` generation with a fresh token, A's stale cleanup must
/// no-op (and thus never delete B's successor pod).
async fn abandon_unmaterialized_create_claim_is_fenced_by_restore_lease_token(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    // Follower B took over: the row holds B's NEW live lease token, and B
    // adopted the same still-`creating` generation.
    let token_a = Uuid::now_v7();
    let token_b = Uuid::now_v7();
    seed_restoring_under_lease(&fixture.pool, sandbox_id, token_b).await?;
    let claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert!(claim.created);
    let generation = claim.row.generation;

    // A's stale cleanup (its OLD token) must no-op — B's adopted claim survives.
    assert!(
        !fixture
            .store
            .abandon_unmaterialized_create_claim_by_generation(
                sandbox_id,
                generation,
                Some(token_a),
                None,
            )
            .await?
    );
    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_some(),
        "a stale-token retirement must not retire the follower's adopted claim"
    );

    // The current owner's token retires it.
    assert!(
        fixture
            .store
            .abandon_unmaterialized_create_claim_by_generation(
                sandbox_id,
                generation,
                Some(token_b),
                None,
            )
            .await?
    );
    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_none()
    );

    Ok(())
}

/// A source-pinned pod's UID is persisted before the scheduler's verdict,
/// so an `Unschedulable` pin leaves the row `created` (pod_ip NULL). The
/// re-drive's `creating`-scoped cancellation cleanup can't match that, which
/// would strand the cross-node successor on a client disconnect. The re-
/// drive resets the row to `creating` after deleting the pinned pod; this
/// proves that reset reopens the claim so retirement matches again, and that
/// it is lease-fenced.
async fn reset_active_execution_to_creating_reopens_a_scheduled_pinned_claim(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    let claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert!(claim.created);
    let generation = claim.row.generation;
    // The pinned pod's UID persists with no IP (Unschedulable), advancing
    // the row to `created`.
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("pinned-pod-uid"), None, None)
        .await?;
    let state: String = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .state;
    assert_eq!(
        state, "created",
        "a pinned pod with no IP advances to created"
    );

    // The `creating`-scoped retirement cannot match the `created` row — the
    // orphan-successor gap.
    assert!(
        !fixture
            .store
            .abandon_unmaterialized_create_claim(sandbox_id, &claim)
            .await?
    );
    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_some()
    );

    // Reset (as the re-drive does after deleting the pinned pod) reopens the
    // claim so the guard's retirement matches and clears it.
    assert!(
        fixture
            .store
            .reset_active_execution_to_creating_if_generation(sandbox_id, generation, None, None)
            .await?
    );
    assert!(
        fixture
            .store
            .abandon_unmaterialized_create_claim(sandbox_id, &claim)
            .await?
    );
    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_none()
    );

    // Lease fence: a foreign token must no-op the reset.
    let fenced_id = SandboxId::new();
    let owner_token = Uuid::now_v7();
    let foreign_token = Uuid::now_v7();
    seed_restoring_under_lease(&fixture.pool, fenced_id, owner_token).await?;
    let fenced_claim = fixture
        .store
        .ensure_active_execution_claim(fenced_id)
        .await?;
    let fenced_generation = fenced_claim.row.generation;
    fixture
        .store
        .persist_pod_metadata(
            fenced_id,
            fenced_generation,
            Some("pinned-pod-uid"),
            None,
            None,
        )
        .await?;
    assert!(
        !fixture
            .store
            .reset_active_execution_to_creating_if_generation(
                fenced_id,
                fenced_generation,
                Some(foreign_token),
                None,
            )
            .await?,
        "a foreign lease token must not reset another owner's claim"
    );
    let fenced_state: String = stored_active_execution(&fixture.pool, fenced_id)
        .await?
        .state;
    assert_eq!(
        fenced_state, "created",
        "the foreign-token reset must not apply"
    );
    assert!(
        fixture
            .store
            .reset_active_execution_to_creating_if_generation(
                fenced_id,
                fenced_generation,
                Some(owner_token),
                None,
            )
            .await?,
        "the current lease owner can reset its own claim"
    );

    Ok(())
}

async fn concurrent_handler_does_not_claim_g7_while_g6_create_is_in_flight(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let mut handler_a_claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    while handler_a_claim.row.generation < 6 {
        assert!(
            fixture
                .store
                .finish_active_execution_if_generation(
                    sandbox_id,
                    handler_a_claim.row.generation,
                    "replaced",
                )
                .await?
        );
        handler_a_claim = fixture
            .store
            .ensure_active_execution_claim(sandbox_id)
            .await?;
    }
    assert!(handler_a_claim.created);
    assert_eq!(handler_a_claim.row.state, ActiveExecutionState::Creating);
    assert_eq!(handler_a_claim.row.generation, 6);
    assert_eq!(
        handler_a_claim.row.pod_name,
        format!("space-sbx-{}-g6", sandbox_id.as_uuid().simple())
    );

    let attempt_a = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    let initialized_claim = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Started,
            None,
            Some((attempt_a, SandboxTransitionTargetState::Started)),
        )
        .await?;
    assert_eq!(
        initialized_claim.row.generation,
        handler_a_claim.row.generation
    );
    let attempt_b = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    let concurrent_error = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            handler_a_claim.row.generation,
            attempt_b,
            SandboxTransitionTargetState::Started,
        )
        .await
        .expect_err("a second request must not adopt another activation attempt");
    assert!(matches!(
        concurrent_error,
        SubstrateError::ActivationInFlight {
            same_target: true,
            lease_remaining,
            ..
        } if lease_remaining > Duration::ZERO
    ));
    let different_target_error = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            handler_a_claim.row.generation,
            pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Paused,
        )
        .await
        .expect_err("a different target must not join the live activation lease");
    assert!(matches!(
        different_target_error,
        SubstrateError::ActivationInFlight {
            same_target: false,
            ..
        }
    ));
    let (persisted_attempt, route_attempt) = active_fence(fixture, sandbox_id).await?;
    assert_eq!(persisted_attempt, Some(attempt_a));
    assert_eq!(route_attempt, Some(attempt_a));

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;
    let assigned_attempt = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            handler_a_claim.row.generation,
            attempt_b,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    assert_eq!(assigned_attempt, attempt_b);
    assert!(
        !fixture
            .store
            .complete_activation_attempt(sandbox_id, handler_a_claim.row.generation, attempt_a,)
            .await?,
        "an expired owner must not release its successor's lease"
    );
    let (persisted_attempt, route_attempt) = active_fence(fixture, sandbox_id).await?;
    assert_eq!(persisted_attempt, Some(attempt_b));
    assert_eq!(
        route_attempt,
        Some(attempt_a),
        "activation ownership transfer must preserve the resident route incarnation"
    );

    let handler_b_claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert!(!handler_b_claim.created);
    assert_eq!(
        handler_b_claim.row.generation,
        handler_a_claim.row.generation
    );
    assert_eq!(handler_b_claim.row.pod_name, handler_a_claim.row.pod_name);
    assert_eq!(handler_b_claim.row.state, ActiveExecutionState::Creating);

    let generations: Vec<i64> = stored_executions(&fixture.pool, sandbox_id)
        .await?
        .iter()
        .map(|execution| execution.generation)
        .collect();
    assert_eq!(generations, vec![1, 2, 3, 4, 5, 6]);

    // The lifecycle leaves the attempt's `started` target (a pause's
    // post-action stamp keeps the execution active), then comes back.
    if !action_stamp::stamp_action_lifecycle(&fixture.pool, sandbox_id, ActionStamp::Pause).await? {
        return Err("the pause stamp was refused".into());
    }
    assert!(
        !fixture
            .store
            .complete_activation_attempt(sandbox_id, handler_a_claim.row.generation, attempt_b,)
            .await?,
        "an API fast-path completion must retain the receipt fence until lifecycle converges"
    );
    assert_eq!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .unwrap()
            .activation_attempt_id,
        Some(attempt_b)
    );

    // A restore still converging holds its `started`-target attempt the same
    // way: its row is `restoring`, not the attempt's target.
    let restoring = SandboxId::new();
    seed_sandbox(&fixture.pool, restoring, SandboxLifecycle::Restoring).await?;
    let restoring_attempt = SandboxActivationAttemptId::new();
    let restoring_claim = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            restoring,
            SandboxLifecycle::Restoring,
            None,
            Some((restoring_attempt, SandboxTransitionTargetState::Started)),
        )
        .await?;
    assert!(
        !fixture
            .store
            .complete_activation_attempt(
                restoring,
                restoring_claim.row.generation,
                restoring_attempt,
            )
            .await?,
        "a completion must retain the attempt while the restore has not converged"
    );
    assert_eq!(
        fixture
            .store
            .active_execution_status(restoring)
            .await?
            .and_then(|execution| execution.activation_attempt_id),
        Some(restoring_attempt)
    );

    if !action_stamp::stamp_action_lifecycle(&fixture.pool, sandbox_id, ActionStamp::Resume).await?
    {
        return Err("the resume stamp was refused".into());
    }
    assert!(
        fixture
            .store
            .complete_activation_attempt(sandbox_id, handler_a_claim.row.generation, attempt_b,)
            .await?
    );
    let disappeared_join = fixture
        .store
        .reconcile_activation_fence(
            sandbox_id,
            pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
            Some(attempt_b),
            SandboxTransitionTargetState::Started,
        )
        .await;
    assert!(
        matches!(disappeared_join, Err(SubstrateError::Unavailable { .. })),
        "a join racing attempt release must remain retryable"
    );

    Ok(())
}

async fn activation_attempt_assignment_is_monotonic_after_lease_expiry(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let attempt_a = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        Uuid::parse_str("019f8000-0000-7000-8000-000000000001")?,
    );
    let claim = fixture
        .store
        .begin_activation_execution_row(
            sandbox_id,
            attempt_a,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;

    // Attempt B claims the expired fence over A's published route, and its
    // lease expires in turn.
    let attempt_b = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        Uuid::parse_str("019f8000-0000-7000-8000-000000000003")?,
    );
    let mut claim_b = fixture.pool.begin().await?;
    let claimed = k8s_executions::activation_fence::claim_attempt_with_published_route(
        &mut *claim_b,
        sandbox_id,
        claim.generation,
        attempt_b,
        SandboxTransitionTargetState::Started.as_str(),
        super::super::ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
    )
    .await?;
    claim_b.commit().await?;
    if claimed != Some(attempt_b.as_uuid()) {
        return Err("attempt B did not claim the fence".into());
    }
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;

    let delayed_proposal = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        Uuid::parse_str("019f8000-0000-7000-8000-000000000002")?,
    );
    let attempt_c = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            claim.generation,
            delayed_proposal,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    assert!(
        attempt_c > attempt_b,
        "Postgres must canonicalize a non-monotonic proposal into a successor dispatch"
    );
    let (_, route_attempt) = active_fence(fixture, sandbox_id).await?;
    assert_eq!(
        route_attempt,
        Some(attempt_a),
        "successor operation leases must not rotate the resident route"
    );

    Ok(())
}

async fn completed_activation_cannot_release_a_later_clock_skewed_allocation(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let route: SandboxActivationAttemptId = "ffffffff-0000-7000-8000-000000000001".parse()?;
    let execution = fixture
        .store
        .begin_activation_execution_row(sandbox_id, route, SandboxTransitionTargetState::Started)
        .await?;
    assert!(
        fixture
            .store
            .complete_activation_attempt(sandbox_id, execution.generation, route)
            .await?
    );
    let mut completed = vec![route];
    for _ in 0..3 {
        let operation = fixture
            .store
            .assign_activation_attempt(
                sandbox_id,
                execution.generation,
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )
            .await?;
        for stale in &completed {
            assert!(
                !fixture
                    .store
                    .complete_activation_attempt(sandbox_id, execution.generation, *stale)
                    .await?,
                "an old completion must not release a fresh operation after the allocator forgets completed owners"
            );
        }
        assert!(
            fixture
                .store
                .complete_activation_attempt(sandbox_id, execution.generation, operation)
                .await?
        );
        completed.push(operation);
    }
    assert_eq!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .unwrap()
            .route_activation_id,
        Some(route)
    );
    Ok(())
}

async fn activation_attempt_assignment_adopts_route_less_legacy_resident_after_ack(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let stale_proposal = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    let legacy_owner =
        pplx_space_sandbox_model::SandboxActivationAttemptId::new_after(stale_proposal)
            .expect("test activation identity space must have a successor");
    // A route-less resident: claimed with no activation attempt, then its
    // pod materialized and ran.
    let execution = seed_route_less_resident(fixture, sandbox_id, "legacy-pod-uid").await?;
    // The legacy owner adopted it without publishing a route, and its lease
    // expired.
    let mut adoption = fixture.pool.begin().await?;
    let adopted = k8s_executions::activation_fence::claim_attempt_adopting_legacy_route(
        &mut *adoption,
        sandbox_id,
        execution.generation,
        legacy_owner,
        SandboxTransitionTargetState::Started.as_str(),
        super::super::ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
    )
    .await?;
    adoption.commit().await?;
    if adopted != Some(legacy_owner.as_uuid()) {
        return Err("the legacy owner did not adopt the resident".into());
    }
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;

    let assigned = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            execution.generation,
            stale_proposal,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    assert!(assigned > legacy_owner);
    let (_, unpublished_route) = active_fence(fixture, sandbox_id).await?;
    assert_eq!(
        unpublished_route, None,
        "legacy adoption must not publish before the typed Wake acknowledgement"
    );

    let wrong_pod = fixture
        .store
        .publish_legacy_route_identity_after_ack(
            sandbox_id,
            execution.generation,
            assigned,
            "replacement-pod-uid",
        )
        .await;
    assert!(
        matches!(wrong_pod, Err(SubstrateError::Conflict { .. })),
        "acknowledgement from a replaced pod must not publish its route"
    );

    fixture
        .store
        .publish_legacy_route_identity_after_ack(
            sandbox_id,
            execution.generation,
            assigned,
            "legacy-pod-uid",
        )
        .await?;
    let (_, published_route) = active_fence(fixture, sandbox_id).await?;
    assert_eq!(published_route, Some(assigned));

    Ok(())
}

/// Claim an execution for `sandbox_id` with no activation attempt, so it
/// publishes no route, and record its pod `pod_uid` running at an address.
async fn seed_route_less_resident(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
    pod_uid: &str,
) -> TestResult<SandboxExecutionRow> {
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let state = fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some(pod_uid),
            Some("10.90.0.20"),
            None,
        )
        .await?;
    if state != Some(ActiveExecutionState::Running) {
        return Err(format!("the resident's pod did not run: {state:?}").into());
    }
    Ok(execution)
}

async fn route_less_activation_retains_completion_fence(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    // The attempt adopts a route-less resident, whose route stays
    // unpublished until the Wake acknowledgement.
    let execution = seed_route_less_resident(fixture, sandbox_id, "resident-pod-uid").await?;
    let attempt = SandboxActivationAttemptId::new();
    fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            execution.generation,
            attempt,
            SandboxTransitionTargetState::Started,
        )
        .await?;

    assert!(
        !fixture
            .store
            .complete_activation_attempt(sandbox_id, execution.generation, attempt,)
            .await?,
        "a completion must not clear the operation that fences unpublished route adoption"
    );
    let execution = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .unwrap();
    assert_eq!(execution.activation_attempt_id, Some(attempt));
    assert_eq!(execution.route_activation_id, None);

    Ok(())
}

async fn suspend_superseded_activation_abandons_only_the_canonical_attempt(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let requested_attempt = SandboxActivationAttemptId::new();
    let prior_route_owner = SandboxActivationAttemptId::new_after(requested_attempt)
        .expect("a fresh activation ID has a successor");
    // The prior owner published the execution's route, then finished,
    // leaving its route and no fence.
    let execution = fixture
        .store
        .begin_activation_execution_row(
            sandbox_id,
            prior_route_owner,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    if k8s_executions::activation_fence::release_finished_attempt(
        &fixture.pool,
        sandbox_id,
        execution.generation,
        prior_route_owner,
    )
    .await?
        != 1
    {
        return Err("the prior owner's fence was not released".into());
    }

    let assigned_attempt = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            execution.generation,
            requested_attempt,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    assert!(assigned_attempt > prior_route_owner);
    assert_ne!(assigned_attempt, requested_attempt);

    stamp_suspended(&fixture.pool, sandbox_id).await?;
    assert!(
        !fixture
            .store
            .complete_activation_attempt(sandbox_id, execution.generation, assigned_attempt,)
            .await?,
        "ordinary completion must not clear a lease after suspend wins the lifecycle race"
    );
    assert!(
        !fixture
            .store
            .abandon_activation_attempt_superseded_by_suspend(
                sandbox_id,
                execution.generation,
                requested_attempt,
            )
            .await?,
        "the caller's stale proposal must not clear Postgres' canonical owner"
    );
    assert!(
        fixture
            .store
            .abandon_activation_attempt_superseded_by_suspend(
                sandbox_id,
                execution.generation,
                assigned_attempt,
            )
            .await?,
        "the exact canonical owner must be abandoned after suspend supersedes recovery"
    );
    let (persisted_attempt, _) = active_fence(fixture, sandbox_id).await?;
    assert_eq!(persisted_attempt, None);

    Ok(())
}

/// Move the row to `suspended` with its execution still active, the state
/// these tests need a suspend to have won the lifecycle race in, through
/// the `Suspend` post-action stamp (which production writes only for a
/// Direct suspend).
async fn stamp_suspended(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    if !action_stamp::stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Suspend).await? {
        return Err("the suspend stamp was refused".into());
    }
    Ok(())
}

async fn stale_generation_cannot_complete_or_abandon_reused_attempt(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let attempt = SandboxActivationAttemptId::new();
    let first = fixture
        .store
        .begin_activation_execution_row(sandbox_id, attempt, SandboxTransitionTargetState::Started)
        .await?;
    // A replacement retires generation N and claims N+1 for the same
    // attempt, whose pod then runs.
    let successor_generation = fixture
        .store
        .replace_active_execution_claim_if_generation(
            sandbox_id,
            first.generation,
            "replaced",
            Some((attempt, SandboxTransitionTargetState::Started)),
        )
        .await?
        .ok_or("the replacement claimed nothing")?
        .row
        .generation;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            successor_generation,
            Some("successor-pod"),
            Some("10.90.0.21"),
            None,
        )
        .await?;
    if active_fence_at(fixture, sandbox_id, successor_generation).await?
        != (Some(attempt), Some(attempt))
    {
        return Err("the successor generation does not hold the reused attempt".into());
    }

    assert!(
        !fixture
            .store
            .complete_activation_attempt(sandbox_id, first.generation, attempt,)
            .await?,
        "generation-N completion must not clear generation N+1"
    );
    stamp_suspended(&fixture.pool, sandbox_id).await?;
    assert!(
        !fixture
            .store
            .abandon_activation_attempt_superseded_by_suspend(
                sandbox_id,
                first.generation,
                attempt,
            )
            .await?,
        "generation-N abandonment must not clear generation N+1"
    );
    let (persisted, _) = active_fence_at(fixture, sandbox_id, successor_generation).await?;
    assert_eq!(persisted, Some(attempt));

    Ok(())
}

async fn replacement_handler_claims_g7_after_lagging_g6_is_replaced(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let mut active_claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    while active_claim.row.generation < 6 {
        assert!(
            fixture
                .store
                .finish_active_execution_if_generation(
                    sandbox_id,
                    active_claim.row.generation,
                    "replaced",
                )
                .await?
        );
        active_claim = fixture
            .store
            .ensure_active_execution_claim(sandbox_id)
            .await?;
    }
    let handler_a_claim = active_claim;
    assert_eq!(handler_a_claim.row.generation, 6);
    assert_eq!(
        handler_a_claim.row.pod_name,
        format!("space-sbx-{}-g6", sandbox_id.as_uuid().simple())
    );
    assert!(
        fixture
            .store
            .active_execution_is_generation(sandbox_id, handler_a_claim.row.generation,)
            .await?
    );

    let replacement_attempt = SandboxActivationAttemptId::new();
    let handler_b_claim = fixture
        .store
        .replace_active_execution_claim_if_generation(
            sandbox_id,
            handler_a_claim.row.generation,
            "replaced",
            Some((replacement_attempt, SandboxTransitionTargetState::Started)),
        )
        .await?
        .expect("handler B should replace the stale generation");
    assert!(handler_b_claim.created);
    assert_eq!(handler_b_claim.row.generation, 7);
    assert_eq!(
        handler_b_claim.row.pod_name,
        format!("space-sbx-{}-g7", sandbox_id.as_uuid().simple())
    );
    assert_eq!(
        handler_b_claim.row.activation_attempt_id,
        Some(replacement_attempt)
    );
    let (_, replacement_route) =
        active_fence_at(fixture, sandbox_id, handler_b_claim.row.generation).await?;
    assert_eq!(
        replacement_route,
        Some(replacement_attempt),
        "a replacement execution initializes its first route in the replacement transaction"
    );

    let lagging_handler_a_replacement = fixture
        .store
        .replace_active_execution_claim_if_generation(
            sandbox_id,
            handler_a_claim.row.generation,
            "replaced",
            None,
        )
        .await?;
    assert!(
        lagging_handler_a_replacement.is_none(),
        "handler A must not replace the new active generation with its stale g6 claim"
    );
    assert!(
        !fixture
            .store
            .active_execution_is_generation(sandbox_id, handler_a_claim.row.generation,)
            .await?,
        "handler A's lagging g6 claim must not create a pod after handler B replaces it"
    );
    assert!(
        fixture
            .store
            .active_execution_is_generation(sandbox_id, handler_b_claim.row.generation,)
            .await?
    );
    Ok(())
}

async fn stale_generation_pod_metadata_does_not_update_new_active_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let stale = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert_eq!(stale.row.generation, 1);

    assert!(
        fixture
            .store
            .finish_active_execution_if_generation(sandbox_id, stale.row.generation, "replaced",)
            .await?
    );
    let active = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert_eq!(active.row.generation, 2);

    let stale_write_landed = fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            stale.row.generation,
            Some("stale-pod-uid"),
            Some("10.90.0.7"),
            None,
        )
        .await?;
    assert!(
        stale_write_landed.is_none(),
        "a stale-generation pod metadata write must report itself as a no-op — \
         callers that treat 'metadata persisted' as evidence branch on this"
    );

    let active_after_stale_write = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("replacement execution should remain active");
    assert_eq!(active_after_stale_write.generation, active.row.generation);
    assert_eq!(active_after_stale_write.pod_uid, None);
    assert_eq!(active_after_stale_write.pod_ip, None);

    let active_write_landed = fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            active.row.generation,
            Some("active-pod-uid"),
            Some("10.90.0.8"),
            None,
        )
        .await?;
    assert_eq!(
        active_write_landed,
        Some(ActiveExecutionState::Running),
        "a current-generation pod metadata write with an IP must report the \
         promoted running state"
    );
    let active_after_active_write = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("replacement execution should remain active");
    assert_eq!(active_after_active_write.generation, active.row.generation);
    assert_eq!(
        active_after_active_write
            .pod_uid
            .as_ref()
            .map(PodUid::as_str),
        Some("active-pod-uid")
    );
    assert_eq!(
        active_after_active_write.pod_ip.as_deref(),
        Some("10.90.0.8")
    );

    Ok(())
}

async fn blank_pod_uid_decodes_as_absent_for_active_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    // A teardown's pod-UID fill writes the observed UID as given: here the
    // blank a pod object carried.
    let mut fill = fixture.pool.begin().await?;
    let filled = k8s_executions::pod_tracking::backfill_missing_pod_uid(
        &mut *fill,
        sandbox_id,
        Some(execution.generation),
        None,
        "   ",
        None,
    )
    .await?;
    fill.commit().await?;
    if !filled {
        return Err("the pod UID fill matched nothing".into());
    }
    let stored =
        execution_by_generation_row(&fixture.pool, sandbox_id, execution.generation).await?;
    assert_eq!(
        stored.pod_uid.as_deref(),
        Some("   "),
        "the fill must store the blank UID as given, so the reads below decode a stored blank"
    );

    let active = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("active execution should exist");
    assert_eq!(active.pod_uid, None);

    let attempt = SandboxActivationAttemptId::new();
    let initialized = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Started,
            None,
            Some((attempt, SandboxTransitionTargetState::Started)),
        )
        .await?;
    assert_eq!(initialized.row.activation_attempt_id, Some(attempt));
    let (_, route) = active_fence_at(fixture, sandbox_id, execution.generation).await?;
    assert_eq!(route, Some(attempt));

    Ok(())
}

/// A `recovering` execution keeps its state through a pod metadata write
/// (the node-side recovery flow owns the promote to `running`), and the
/// persist reports that resulting state so callers cannot mistake
/// "pod IP recorded" for "execution is routable". The sweeper's
/// hydration claims `Hydrated` only on a resulting `running` state — a
/// `recovering` row defers instead of emitting a repair that the
/// converge CAS's `state = 'running'` predicate would refuse anyway.
async fn persist_pod_metadata_reports_recovering_state_unchanged(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    // A started recovery claims the execution `recovering`.
    let generation = match fixture.store.claim_started_recovery(sandbox_id).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => return Err(format!("expected a new execution claim, got {other:?}").into()),
    };

    let resulting_state = fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("pod-uid"),
            Some("10.90.0.13"),
            None,
        )
        .await?;
    assert_eq!(
        resulting_state,
        Some(ActiveExecutionState::Recovering),
        "a recovering execution must keep its state and report it — not a \
         routable running result"
    );
    let stored = stored_execution(&fixture.pool, sandbox_id, generation).await?;
    if !stored.active {
        return Err("the execution is not active".into());
    }
    let ExecutionRow { state, pod_ip, .. } = stored;
    assert_eq!(state, "recovering");
    assert_eq!(pod_ip.as_deref(), Some("10.90.0.13"));
    Ok(())
}

/// A retirement that commits while the metadata persist is waiting on
/// the row lock must make the persist report a no-op. The old
/// data-modifying-CTE + `SELECT EXISTS` shape got this wrong: the UPDATE
/// re-checked `active` via EvalPlanQual and matched zero rows, but the
/// trailing EXISTS read the statement-start snapshot — which still held
/// the pre-retirement active version — and reported success.
async fn persist_pod_metadata_reports_noop_when_retirement_commits_mid_write(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    // Conn A: retire the active row and hold the transaction open, so
    // the persist blocks on the row lock.
    let mut retiring_tx = fixture.pool.begin().await?;
    if !k8s_executions::retire::finish_generation(
        &mut *retiring_tx,
        sandbox_id,
        execution.generation,
        "suspended",
    )
    .await?
    {
        return Err("the retirement matched nothing".into());
    }

    // Conn B: the persist, which must block behind A's row lock.
    let store = K8sStore::new(
        fixture.pool.clone(),
        "space".to_string(),
        crate::controllers::substrate::ActivationClientAttribution::Enabled,
    );
    let generation = execution.generation;
    let persist = tokio::spawn(async move {
        store
            .persist_pod_metadata(
                sandbox_id,
                generation,
                Some("pod-uid"),
                Some("10.90.0.12"),
                None,
            )
            .await
    });
    // Once the persist is blocked on the locked row, commit the retirement
    // out from under it.
    wait_for_blocked_query(
        &fixture.pool,
        "%FROM sandbox_k8s_executions%FOR UPDATE%",
        None,
    )
    .await?;
    retiring_tx.commit().await?;

    let persisted = persist.await??;
    assert!(
        persisted.is_none(),
        "a persist that lost to a concurrently-committed retirement must \
         report itself as a no-op, not a successful write"
    );
    // The UID as stored, not as the read verbs trim it: a blank write must
    // fail this too.
    let pod_uid = execution_by_generation_row(&fixture.pool, sandbox_id, generation)
        .await?
        .pod_uid;
    let pod_ip = stored_execution(&fixture.pool, sandbox_id, generation)
        .await?
        .pod_ip;
    assert_eq!((pod_uid, pod_ip), (None, None), "nothing may be written");
    Ok(())
}

async fn persist_pod_metadata_normalizes_blank_pod_uid_to_null(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("   "),
            Some("10.90.0.8"),
            None,
        )
        .await?;

    let active_pod_uid: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid
         FROM sandbox_k8s_executions
         WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(execution.generation)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(active_pod_uid, None);

    Ok(())
}

async fn forget_pod_tracking_if_generation_does_not_forget_newer_active_execution(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let first = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    assert!(
        fixture
            .store
            .finish_active_execution_if_generation(sandbox_id, first.generation, "replaced")
            .await?
    );
    let second = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    // Act.
    let forgotten = fixture
        .store
        .forget_pod_tracking_if_generation(
            sandbox_id,
            first.generation,
            PodTrackingCleanupCause::MissingPodObservation,
        )
        .await?;

    // Assert.
    assert!(!forgotten);
    let active = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("newer execution should remain active");
    assert_eq!(active.generation, second.generation);
    assert_eq!(active.pod_name, second.pod_name);

    Ok(())
}

async fn forget_pod_tracking_if_generation_does_not_forget_successor_attempt(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let stale_attempt = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    let successor_attempt = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    let assigned = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            execution.generation,
            successor_attempt,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    if assigned != successor_attempt {
        return Err("the successor attempt was not assigned as proposed".into());
    }

    assert!(
        !fixture
            .store
            .forget_pod_tracking_if_generation_and_attempt(
                sandbox_id,
                execution.generation,
                stale_attempt,
            )
            .await?,
        "a stale activation must not retire a successor that reused its generation"
    );
    let (active_attempt, _) = active_fence(fixture, sandbox_id).await?;
    assert_eq!(active_attempt, Some(successor_attempt));

    Ok(())
}

async fn forget_pod_tracking_defers_to_suspend_finalization(fixture: &PostgresStore) -> TestResult {
    // A pod death observed while the row is `suspending` belongs to the
    // suspend flow: finalization retires the execution as `suspended`.
    // Forgetting it here clears placement, which makes the publish
    // ingest drop the node's final `suspended` record and strands the
    // row in `suspending`.
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_started_on_node(&fixture.pool, sandbox_id, node_id, "evacuating-node").await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    // A forced drain of the node claims the resident for an evacuation
    // suspend while its execution is still being created.
    force_drain(&fixture.pool, node_id).await?;
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        &fixture.pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the evacuation suspend claim matched nothing".into());
    }

    let forgotten = fixture
        .store
        .forget_pod_tracking_if_generation(
            sandbox_id,
            execution.generation,
            PodTrackingCleanupCause::MissingPodObservation,
        )
        .await?;

    assert!(
        !forgotten,
        "missing-pod cleanup must defer while the sandbox is suspending"
    );
    let active = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("suspending sandbox must keep its active execution for finalization");
    assert_eq!(active.generation, execution.generation);
    assert_eq!(
        active.state,
        ActiveExecutionState::Creating,
        "the deferred execution must stay in its pre-suspend state for finalization to retire"
    );

    // Once the suspend resolves (here the evacuation's suspend failed and
    // its claim was put back), the same cleanup must work again.
    if !pplx_space_sandbox_store::drain::revert_evacuation_suspend_claim(
        &fixture.pool,
        sandbox_id,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the evacuation suspend claim was not reverted".into());
    }
    let forgotten = fixture
        .store
        .forget_pod_tracking_if_generation(
            sandbox_id,
            execution.generation,
            PodTrackingCleanupCause::MissingPodObservation,
        )
        .await?;
    assert!(
        forgotten,
        "the deferral must end with the suspending lifecycle"
    );

    // An ordinary suspend, with no drain on the node, owns the pod's death
    // the same way.
    let suspending = SandboxId::new();
    let (suspending_generation, _) = seed_suspending(fixture, suspending).await?;
    assert!(
        !fixture
            .store
            .forget_pod_tracking_if_generation(
                suspending,
                suspending_generation.get(),
                PodTrackingCleanupCause::MissingPodObservation,
            )
            .await?,
        "missing-pod cleanup must defer while an ordinary suspend is in flight"
    );
    assert_eq!(
        fixture
            .store
            .active_execution_status(suspending)
            .await?
            .map(|execution| execution.generation),
        Some(suspending_generation.get()),
        "the suspend's execution must stay active for its finalization"
    );

    // A stopped sandbox's pod death is no suspend's to finish: the cleanup
    // retires its execution.
    let stopped = SandboxId::new();
    seed_sandbox(&fixture.pool, stopped, SandboxLifecycle::Started).await?;
    let stopped_execution = fixture.store.ensure_active_execution_row(stopped).await?;
    if !action_stamp::stamp_action_lifecycle(&fixture.pool, stopped, ActionStamp::Stop).await? {
        return Err("the stop stamp was refused".into());
    }
    assert!(
        fixture
            .store
            .forget_pod_tracking_if_generation(
                stopped,
                stopped_execution.generation,
                PodTrackingCleanupCause::MissingPodObservation,
            )
            .await?,
        "missing-pod cleanup must retire a stopped sandbox's execution"
    );
    assert!(
        fixture
            .store
            .active_execution_status(stopped)
            .await?
            .is_none(),
        "the stopped sandbox's execution must be retired"
    );

    Ok(())
}

/// Seed `sandbox_id` as a suspend in flight, as production reaches it: a
/// started sandbox whose active execution runs a pod (UID and IP recorded)
/// and whose suspend claimed that execution. Returns the claimed execution.
async fn seed_suspending(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
) -> TestResult<(ExecutionGeneration, PodUid)> {
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let claim = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let generation = ExecutionGeneration::new(claim.generation)?;
    let pod_uid = PodUid::parse(Uuid::now_v7().to_string())?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            claim.generation,
            Some(pod_uid.as_str()),
            Some("10.90.0.20"),
            None,
        )
        .await?;
    let suspend = fixture
        .store
        .claim_suspend_execution(sandbox_id, generation, &pod_uid)
        .await?;
    if suspend != SuspendExecutionClaim::Claimed {
        return Err(format!("the suspend claim answered {suspend:?}").into());
    }
    Ok((generation, pod_uid))
}

/// Finish the create of a `creating` sandbox as `started` on `node_id`,
/// still awaiting command readiness (`command_ready_pending`).
async fn finish_create_awaiting_command_readiness(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        sandbox_id,
        SandboxLifecycle::Started.as_str(),
        "on_node",
        Some(node_id),
        false,
        None,
    )
    .await?
    {
        return Err("the create finalization matched nothing".into());
    }
    Ok(())
}

/// Seed `sandbox_id` as a node drain's evacuation of a `started` sandbox
/// being restored: placed on a forced-draining node, claimed for the
/// evacuation suspend (marker `started`), suspended through the committed
/// artifact, then claimed for the evacuation restore.
async fn seed_started_evacuation_restoring(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
) -> TestResult {
    let node_id = NodeId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let claim = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let generation = ExecutionGeneration::new(claim.generation)?;
    let pod_uid = PodUid::parse(Uuid::now_v7().to_string())?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            claim.generation,
            Some(pod_uid.as_str()),
            Some("10.90.0.21"),
            None,
        )
        .await?;
    place_on_node(
        fixture,
        sandbox_id,
        node_id,
        &format!("space-test-node-{}", node_id.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;
    force_drain(&fixture.pool, node_id).await?;
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        &fixture.pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the evacuation suspend claim matched nothing".into());
    }
    let artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    fixture
        .store
        .persist_or_accept_suspend_commit(sandbox_id, generation, &pod_uid, artifact)
        .await?;
    fixture
        .store
        .finish_suspended_execution(sandbox_id, generation, &pod_uid, artifact)
        .await?;
    // The evacuation's own backup: a ready full snapshot of the artifact
    // the suspend committed, registered before the restore claim.
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/marked-restore?region=us-east-1",
        None,
        Some((artifact.id, ArtifactKind::Full, ArtifactOrigin::Suspend)),
    )
    .await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        &fixture.pool,
        sandbox_id,
        60,
        60,
        None,
    )
    .await?
    .ok_or("the evacuation restore claim matched nothing")?;
    Ok(())
}

async fn explicit_teardown_forget_retires_execution_while_suspending(
    fixture: &PostgresStore,
) -> TestResult {
    // Explicit delete/retire teardown deletes the pod itself and has no
    // suspend finalizer behind it: it must retire tracking even while
    // the sandbox row is `suspending`, or the row lingers with stale
    // tracking until the sweeper.
    let sandbox_id = SandboxId::new();
    seed_suspending(fixture, sandbox_id).await?;

    fixture
        .store
        .forget_pod_tracking(sandbox_id, PlacementClock::Bump)
        .await?;

    assert!(
        fixture
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_none(),
        "explicit teardown must retire the execution even while suspending"
    );
    let retired_state = stored_executions(&fixture.pool, sandbox_id)
        .await?
        .pop()
        .ok_or("the sandbox has no execution")?
        .state;
    assert_eq!(
        retired_state, "forgotten",
        "explicit teardown must retire the execution as forgotten"
    );

    Ok(())
}

async fn forget_pod_tracking_recovers_markerless_restoring_with_ready_snapshot(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    let uri = "s3://space-test/recovered-markerless-restore?region=us-east-1";
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;
    insert_ready_full_snapshot(&fixture.pool, sandbox_id, uri).await?;
    // A user restore holding a live two-minute lease, whose pod was placed.
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        &fixture.pool,
        sandbox_id,
        120,
        Uuid::now_v7(),
        60,
        None,
    )
    .await?
    .ok_or("the user restore claim matched nothing")?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let node_id = NodeId::new();
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: "worker-node-markerless",
            node_uid: "worker-node-markerless-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.90.0.12"),
            instance_id: None,
        })
        .await?;

    // Act.
    let forgotten = fixture
        .store
        .forget_pod_tracking_if_generation(
            sandbox_id,
            execution.generation,
            PodTrackingCleanupCause::MissingPodObservation,
        )
        .await?;

    // Assert.
    assert!(forgotten);
    let (
        lifecycle,
        placement,
        active_node_id,
        target_node_id,
        placement_changed_at,
        restore_lease_expires_at,
        restore_lease_token,
    ): ForgottenRestoreRow = sqlx::query_as(sql!(
        "SELECT lifecycle,
                placement,
                active_node_id,
                target_node_id,
                placement_changed_at,
                restore_lease_expires_at,
                restore_lease_token
         FROM sandboxes
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert_eq!(target_node_id, None);
    assert_eq!(placement_changed_at, None);
    assert_eq!(restore_lease_expires_at, None);
    assert_eq!(restore_lease_token, None);

    let active_count: i64 = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(active_count, 0);

    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;
    let selected_uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(selected_uri.as_deref(), Some(uri));

    Ok(())
}

async fn forget_pod_tracking_keeps_restoring_when_recovery_is_not_safe(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let no_snapshot = SandboxId::new();
    seed_sandbox(&fixture.pool, no_snapshot, SandboxLifecycle::Restoring).await?;
    let no_snapshot_execution = fixture
        .store
        .ensure_active_execution_row(no_snapshot)
        .await?;

    let marked = SandboxId::new();
    seed_started_evacuation_restoring(fixture, marked).await?;
    let marked_execution = fixture.store.ensure_active_execution_row(marked).await?;

    // Act.
    assert!(
        fixture
            .store
            .forget_pod_tracking_if_generation(
                no_snapshot,
                no_snapshot_execution.generation,
                PodTrackingCleanupCause::MissingPodObservation
            )
            .await?
    );
    assert!(
        fixture
            .store
            .forget_pod_tracking_if_generation(
                marked,
                marked_execution.generation,
                PodTrackingCleanupCause::MissingPodObservation
            )
            .await?
    );

    // Assert.
    let no_snapshot_lifecycle: String = stored_lifecycle(&fixture.pool, no_snapshot).await?;
    assert_eq!(no_snapshot_lifecycle, "restoring");

    let snapshot = pplx_space_sandbox_store::restore_lease::restore_ownership_snapshot(
        &fixture.pool,
        marked,
        0,
    )
    .await?
    .ok_or("the sandboxes row is missing")?;
    let (marked_lifecycle, marker) = (snapshot.lifecycle, snapshot.evacuation_restore_target);
    assert_eq!(marked_lifecycle, "restoring");
    assert_eq!(marker.as_deref(), Some("started"));

    Ok(())
}

async fn forget_pod_tracking_keeps_restoring_with_late_branch_artifact(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    let source_artifact_id = LocalArtifactId::new();
    let late_branch_artifact_id = LocalArtifactId::new();
    let source_uri = "s3://space-test/g2-source?region=us-east-1";

    // The source backup predates the restore claim; the late branch's
    // artifact is published after it.
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        source_uri,
        None,
        Some((
            source_artifact_id,
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
        )),
    )
    .await?;
    let token = Uuid::now_v7();
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        &fixture.pool,
        sandbox_id,
        60,
        token,
        60,
        None,
    )
    .await?
    .ok_or("the user restore claim matched nothing")?;
    pplx_space_sandbox_store::restore_lease::release_user_restore_lease(
        &fixture.pool,
        sandbox_id,
        token,
    )
    .await?;
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        late_branch_artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/g3-late-branch?region=us-east-1",
        None,
        Some((
            late_branch_artifact_id,
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
        )),
    )
    .await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    // Act.
    let forgotten = fixture
        .store
        .forget_pod_tracking_if_generation(
            sandbox_id,
            execution.generation,
            PodTrackingCleanupCause::MissingPodObservation,
        )
        .await?;

    // Assert.
    assert!(forgotten);
    let lifecycle: String = stored_lifecycle(&fixture.pool, sandbox_id).await?;
    assert_eq!(
        lifecycle, "restoring",
        "cleanup must not flip to suspended when suspended selection would choose a late branch artifact"
    );

    let active_count: i64 = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(active_count, 0);

    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;
    let selected_uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(selected_uri.as_deref(), Some(source_uri));

    Ok(())
}

async fn insert_ready_full_snapshot_relative_to_lifecycle(
    pool: &PgPool,
    sandbox_id: SandboxId,
    uri: &str,
    timestamp_offset_minutes: i32,
    local_artifact_id: Option<LocalArtifactId>,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let artifact_kind = local_artifact_id.map(|_| "full");
    let artifact_origin = local_artifact_id.map(|_| "suspend");
    sqlx::query(sql!(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, timestamp, org_id,
              local_artifact_id, artifact_kind, artifact_origin)
         VALUES ($1, $2, 'full', 'ready',
                 (SELECT lifecycle_changed_at + ($3 * INTERVAL '1 minute')
                    FROM sandboxes WHERE id = $2),
                 '00000000-0000-0000-0000-000000000001',
                 $4, $5, $6)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(timestamp_offset_minutes)
    .bind(local_artifact_id)
    .bind(artifact_kind)
    .bind(artifact_origin)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
             (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, '00000000-0000-0000-0000-000000000001')"
    ))
    .bind(snapshot_id)
    .bind(uri)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

async fn forget_pod_tracking_recovers_started_suspended_by_node_after_current_backup(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let uri = "s3://space-test/current-access-idle-suspend?region=us-east-1";
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: "worker-node-a",
            node_uid: "worker-node-a-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.90.0.10"),
            instance_id: None,
        })
        .await?;
    finish_create_awaiting_command_readiness(&fixture.pool, sandbox_id, node_id).await?;
    let current_artifact_id = LocalArtifactId::new();
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        current_artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        uri,
        None,
        Some((
            current_artifact_id,
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
        )),
    )
    .await?;

    let forgotten = fixture
        .store
        .forget_pod_tracking_if_generation(
            sandbox_id,
            execution.generation,
            PodTrackingCleanupCause::MissingPodObservation,
        )
        .await?;

    assert!(forgotten);
    let (
        lifecycle,
        placement,
        active_node_id,
        target_node_id,
        placement_changed_at,
        command_ready_pending,
    ): (
        String,
        String,
        Option<NodeId>,
        Option<NodeId>,
        Option<OffsetDateTime>,
        bool,
    ) = sqlx::query_as(sql!(
        "SELECT lifecycle,
                placement,
                active_node_id,
                target_node_id,
                placement_changed_at,
                command_ready_pending
         FROM sandboxes
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert_eq!(target_node_id, None);
    assert_eq!(placement_changed_at, None);
    assert!(!command_ready_pending);

    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;
    let selected_uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(selected_uri.as_deref(), Some(uri));
    let source_node = fixture.store.restore_source_node_name(&sandbox).await?;
    assert_eq!(source_node.as_deref(), Some("worker-node-a"));

    Ok(())
}

async fn forget_pod_tracking_keeps_started_without_current_suspend_backup(
    fixture: &PostgresStore,
) -> TestResult {
    // The backup was taken before a pause and resume moved the lifecycle on.
    let stale_backup = SandboxId::new();
    seed_sandbox(&fixture.pool, stale_backup, SandboxLifecycle::Started).await?;
    let stale_execution = fixture
        .store
        .ensure_active_execution_row(stale_backup)
        .await?;
    register_snapshot(
        &fixture.pool,
        stale_backup,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/stale-access-idle-suspend?region=us-east-1",
        None,
        None,
    )
    .await?;
    for stamp in [ActionStamp::Pause, ActionStamp::Resume] {
        if !action_stamp::stamp_action_lifecycle(&fixture.pool, stale_backup, stamp).await? {
            return Err(format!("the {stamp:?} stamp was refused").into());
        }
    }

    let no_backup = SandboxId::new();
    seed_sandbox(&fixture.pool, no_backup, SandboxLifecycle::Started).await?;
    let no_backup_execution = fixture.store.ensure_active_execution_row(no_backup).await?;

    assert!(
        fixture
            .store
            .forget_pod_tracking_if_generation(
                stale_backup,
                stale_execution.generation,
                PodTrackingCleanupCause::MissingPodObservation
            )
            .await?
    );
    assert!(
        fixture
            .store
            .forget_pod_tracking_if_generation(
                no_backup,
                no_backup_execution.generation,
                PodTrackingCleanupCause::MissingPodObservation
            )
            .await?
    );

    let stale_lifecycle: String = stored_lifecycle(&fixture.pool, stale_backup).await?;
    assert_eq!(stale_lifecycle, "started");

    let no_backup_lifecycle: String = stored_lifecycle(&fixture.pool, no_backup).await?;
    assert_eq!(no_backup_lifecycle, "started");

    Ok(())
}

/// An instant long past, for clocks a test ages to show that time has passed
/// since a row's last write.
fn aged_clock() -> TestResult<OffsetDateTime> {
    Ok(OffsetDateTime::from_unix_timestamp(1_704_067_200)?)
}

/// Age the sandbox's active execution's `updated_at` to `at`, as it reads
/// once time has passed since its last write.
async fn age_active_execution_updated_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
    at: OffsetDateTime,
) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET updated_at = $2 WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(at)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the sandbox has no active execution".into());
    }
    Ok(())
}

/// Age the sandbox's `placement_changed_at` to `at`, as it reads once time
/// has passed since its last placement.
async fn age_placement_changed_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
    at: OffsetDateTime,
) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = $2 WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(at)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the sandboxes row is missing".into());
    }
    Ok(())
}

/// Age the sandbox's `lifecycle_changed_at` an hour on the database clock, as
/// it reads once a slow restore has been in its lifecycle that long.
async fn age_lifecycle_changed_at(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the sandboxes row is missing".into());
    }
    Ok(())
}

async fn unchanged_pod_metadata_does_not_touch_execution_row(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("pod-uid"),
            Some("10.90.0.7"),
            None,
        )
        .await?;
    // The same observation arrives long after the last write.
    let first_write = aged_clock()?;
    age_active_execution_updated_at(&fixture.pool, sandbox_id, first_write).await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("pod-uid"),
            Some("10.90.0.7"),
            None,
        )
        .await?;

    let execution_unchanged = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .updated_at
        == first_write;
    assert!(execution_unchanged);

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("pod-uid"),
            Some("10.90.0.8"),
            None,
        )
        .await?;
    let execution = stored_active_execution(&fixture.pool, sandbox_id).await?;
    let (state, execution_ip, execution_touched) = (
        execution.state,
        execution.pod_ip,
        execution.updated_at != first_write,
    );
    assert_eq!(state, "running");
    assert_eq!(execution_ip.as_deref(), Some("10.90.0.8"));
    assert!(execution_touched);

    Ok(())
}

async fn unchanged_pod_node_placement_does_not_touch_current_rows(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let node_name = format!("space-test-node-{}", node_id.as_uuid().simple());
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: &node_name,
            node_uid: "node-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.9"),
            instance_id: None,
        })
        .await?;
    // The same placement is observed again long after both rows were last
    // written.
    let execution_written_at = aged_clock()?;
    let placement_changed_at = execution_written_at;
    age_active_execution_updated_at(&fixture.pool, sandbox_id, execution_written_at).await?;
    age_placement_changed_at(&fixture.pool, sandbox_id, placement_changed_at).await?;

    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: &node_name,
            node_uid: "node-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.9"),
            instance_id: None,
        })
        .await?;

    let execution_unchanged = stored_active_execution(&fixture.pool, sandbox_id)
        .await?
        .updated_at
        == execution_written_at;
    let sandbox_unchanged = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .placement_changed_at
        == Some(placement_changed_at);
    assert!(execution_unchanged);
    assert!(sandbox_unchanged);
    Ok(())
}

async fn finishing_active_execution_preserves_active_node_for_replacement(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let first = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    place_on_node(
        fixture,
        sandbox_id,
        node_id,
        &format!("space-test-node-{}", node_id.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;

    fixture
        .store
        .finish_active_execution_if_generation(sandbox_id, first.generation, "replaced")
        .await?;
    let second = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    assert_eq!(first.generation, 1);
    assert_eq!(second.generation, 2);
    assert_eq!(
        second.pod_name,
        format!("space-sbx-{}-g2", sandbox_id.as_uuid().simple())
    );

    let active_count: i64 = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(active_count, 1);

    let sandbox = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    let (placement, active_node_id, target_node_id) = (
        sandbox.placement,
        sandbox.active_node_id,
        sandbox.target_node_id,
    );
    assert_eq!(placement, "on_node");
    assert_eq!(active_node_id, Some(node_id));
    assert_eq!(target_node_id, Some(node_id));
    Ok(())
}

async fn finishing_active_execution_rolls_back_port_observation_failure(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    place_on_node(
        fixture,
        sandbox_id,
        node_id,
        &format!("space-test-node-{}", node_id.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;
    pplx_space_sandbox_store::port_exposures::upsert_open(
        &fixture.pool,
        sandbox_id,
        "tcp",
        9012,
        "private",
        "api",
    )
    .await?;
    pplx_space_sandbox_store::port_exposures::mark_applied(
        &fixture.pool,
        sandbox_id,
        9012,
        node_id,
        pplx_space_sandbox_store::port_exposures::BridgeObservation {
            bridge_status: "loopback_forwarded",
            service_generation: None,
        },
    )
    .await?
    .ok_or("the open exposure was not marked applied")?;

    sqlx::query(sql!(
        "DROP TRIGGER IF EXISTS fail_port_exposure_observation_update ON sandbox_port_exposures"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "DROP FUNCTION IF EXISTS fail_port_exposure_observation_update()"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE FUNCTION fail_port_exposure_observation_update()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION 'forced port exposure observation update failure';
         END;
         $$"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_port_exposure_observation_update
         BEFORE UPDATE ON sandbox_port_exposures
         FOR EACH ROW
         EXECUTE FUNCTION fail_port_exposure_observation_update();"
    ))
    .execute(&fixture.pool)
    .await?;

    let result = fixture
        .store
        .finish_active_execution_if_generation(sandbox_id, execution.generation, "replaced")
        .await;
    sqlx::query(sql!(
        "DROP TRIGGER fail_port_exposure_observation_update ON sandbox_port_exposures"
    ))
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "DROP FUNCTION fail_port_exposure_observation_update()"
    ))
    .execute(&fixture.pool)
    .await?;
    result.unwrap_err();

    let active_count: i64 = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(active_count, 1);

    let exposure = first_port_exposure(&fixture.pool, sandbox_id).await?;
    let (apply_state, bridge_status, has_observation) = (
        exposure.apply_state,
        exposure.last_bridge_status,
        exposure.last_observed_at.is_some(),
    );
    assert_eq!(apply_state, "applied");
    assert_eq!(bridge_status.as_deref(), Some("loopback_forwarded"));
    assert!(has_observation);

    let sandbox = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    let (placement, active_node_id, target_node_id) = (
        sandbox.placement,
        sandbox.active_node_id,
        sandbox.target_node_id,
    );
    assert_eq!(placement, "on_node");
    assert_eq!(active_node_id, Some(node_id));
    assert_eq!(target_node_id, Some(node_id));
    Ok(())
}

async fn finish_suspended_execution_clears_active_node_but_preserves_target_node(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    // A create placed on the node that finished awaiting command readiness.
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    place_on_node(
        fixture,
        sandbox_id,
        node_id,
        &format!("space-test-node-{}", node_id.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;
    finish_create_awaiting_command_readiness(&fixture.pool, sandbox_id, node_id).await?;
    // The node applied the exposure, then a later apply on it failed.
    pplx_space_sandbox_store::port_exposures::upsert_open(
        &fixture.pool,
        sandbox_id,
        "tcp",
        9013,
        "private",
        "api",
    )
    .await?;
    pplx_space_sandbox_store::port_exposures::mark_applied(
        &fixture.pool,
        sandbox_id,
        9013,
        node_id,
        pplx_space_sandbox_store::port_exposures::BridgeObservation {
            bridge_status: "loopback_forwarded",
            service_generation: Some("bridge-generation-1"),
        },
    )
    .await?
    .ok_or("the open exposure was not marked applied")?;
    if !pplx_space_sandbox_store::port_exposures::mark_failed(
        &fixture.pool,
        sandbox_id,
        9013,
        node_id,
        "stale error",
        None,
        0,
    )
    .await?
    {
        return Err("the exposure failure was not recorded".into());
    }
    // A second exposure the node applied, still applied when the suspend
    // finalizes.
    pplx_space_sandbox_store::port_exposures::upsert_open(
        &fixture.pool,
        sandbox_id,
        "tcp",
        9014,
        "private",
        "api",
    )
    .await?;
    pplx_space_sandbox_store::port_exposures::mark_applied(
        &fixture.pool,
        sandbox_id,
        9014,
        node_id,
        pplx_space_sandbox_store::port_exposures::BridgeObservation {
            bridge_status: "loopback_forwarded",
            service_generation: Some("bridge-generation-2"),
        },
    )
    .await?
    .ok_or("the second open exposure was not marked applied")?;
    let before = port_exposure_at(&fixture.pool, sandbox_id, 9014).await?;
    assert_eq!(
        (before.apply_state.as_str(), before.last_applied_node_id),
        ("applied", Some(node_id)),
        "the second exposure enters finalization applied on the node"
    );

    finish_suspended_execution_for_test(fixture, sandbox_id).await?;

    let sandbox = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    assert_eq!(sandbox.lifecycle, "suspended");
    assert_eq!(sandbox.placement, "unplaced");
    assert_eq!(sandbox.active_node_id, None);
    assert_eq!(sandbox.target_node_id, Some(node_id));
    let command_ready_pending: bool = sqlx::query_scalar(sql!(
        "SELECT command_ready_pending FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(!command_ready_pending);

    let active_execution_exists = stored_executions(&fixture.pool, sandbox_id)
        .await?
        .iter()
        .any(|execution| execution.active);
    assert!(!active_execution_exists);

    let (
        apply_state,
        last_applied_node_id,
        last_error,
        last_bridge_status,
        last_applied_bridge_generation,
        has_last_observed_at,
    ) = {
        let exposure = first_port_exposure(&fixture.pool, sandbox_id).await?;
        (
            exposure.apply_state,
            exposure.last_applied_node_id,
            exposure.last_error,
            exposure.last_bridge_status,
            exposure.last_applied_bridge_generation,
            exposure.last_observed_at.is_some(),
        )
    };
    assert_eq!(apply_state, "pending");
    assert_eq!(last_applied_node_id, None);
    assert_eq!(last_error, None);
    assert_eq!(last_bridge_status, None);
    assert_eq!(last_applied_bridge_generation, None);
    assert!(!has_last_observed_at);
    let after = port_exposure_at(&fixture.pool, sandbox_id, 9014).await?;
    assert_eq!(
        (
            after.apply_state.as_str(),
            after.last_applied_node_id,
            after.last_bridge_status.as_deref(),
            after.last_applied_bridge_generation.as_deref(),
            after.last_observed_at.is_some(),
        ),
        ("pending", None, None, None, false),
        "finalization must reset an applied exposure as well as a failed one"
    );
    Ok(())
}

async fn finish_suspended_execution_rejects_uncommitted_running_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let (generation, pod_uid) = seed_suspending(fixture, sandbox_id).await?;

    let error = fixture
        .store
        .finish_suspended_execution(
            sandbox_id,
            generation,
            &pod_uid,
            super::super::super::PublishedLocalArtifact {
                id: LocalArtifactId::new(),
                kind: ArtifactKind::Full,
            },
        )
        .await
        .expect_err("running execution without durable evidence must stay active");
    assert!(matches!(error, SubstrateError::Unavailable { .. }));

    let execution = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("uncommitted execution must remain active");
    assert_eq!(execution.state, ActiveExecutionState::Running);
    Ok(())
}

async fn suspend_commit_rejects_artifact_claimed_for_prune(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed_sandbox_id = sandbox_id;
    let (generation, pod_uid) = seed_suspending(fixture, sandbox_id).await?;

    let published_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    // A backup of the artifact that retention has since claimed for prune.
    let claimed_snapshot = register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/claimed-for-prune?region=us-east-1",
        None,
        Some((
            published_artifact.id,
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
        )),
    )
    .await?;
    let mut tx = fixture.pool.begin().await?;
    if !pplx_space_snapshot_store::retention::claim(&mut *tx, claimed_snapshot).await? {
        return Err("the retention claim matched nothing".into());
    }
    tx.commit().await?;

    let error = fixture
        .store
        .persist_or_accept_suspend_commit(
            typed_sandbox_id,
            generation,
            &pod_uid,
            published_artifact,
        )
        .await
        .expect_err("a prune claim must fence a matching suspend completion retry");
    assert!(matches!(error, SubstrateError::Unavailable { .. }));

    let current_artifact = stored_sandbox_record(&fixture.pool, sandbox_id)
        .await?
        .current_local_artifact_id;
    assert_eq!(current_artifact, None);
    let execution = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("rejected completion must leave the execution active");
    assert_eq!(execution.state, ActiveExecutionState::Running);
    Ok(())
}

async fn finish_suspended_execution_rejects_mismatched_artifact(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed_sandbox_id = sandbox_id;
    let (generation, pod_uid) = seed_suspending(fixture, sandbox_id).await?;
    let committed_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    fixture
        .store
        .persist_or_accept_suspend_commit(
            typed_sandbox_id,
            generation,
            &pod_uid,
            committed_artifact,
        )
        .await?;

    let mismatched_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    assert!(matches!(
        fixture
            .store
            .finish_suspended_execution(sandbox_id, generation, &pod_uid, mismatched_artifact,)
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    let execution = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("artifact mismatch must keep the execution active");
    assert_eq!(execution.state, ActiveExecutionState::Suspended);
    Ok(())
}

async fn finish_suspended_execution_accepts_matching_projection_race(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id =
        seed_bound_claimed_pool_slot(fixture, "suspending", "pool-projection-race").await?;
    let execution = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("seeded execution must be active");
    let generation = ExecutionGeneration::new(execution.generation)?;
    let pod_uid = execution
        .pod_uid
        .expect("seeded execution must have a pod UID");
    let published_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    fixture
        .store
        .persist_or_accept_suspend_commit(sandbox_id, generation, &pod_uid, published_artifact)
        .await?;

    // The node's published suspend finalizes the row before the API does.
    let mut tx = fixture.pool.begin().await?;
    row_locks::lock_id(&mut *tx, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;
    let finalized = pplx_space_sandbox_store::ingest::finalize_suspended(
        &mut *tx,
        &[
            pplx_space_sandbox_store::ingest::SuspendedFinalizationCandidate {
                sandbox_id,
                clear_marker: false,
                published_artifact: Some(
                    pplx_space_sandbox_store::ingest::PublishedSuspendArtifact {
                        id: published_artifact.id,
                        kind: published_artifact.kind,
                        origin: ArtifactOrigin::Suspend,
                    },
                ),
                published_execution_identity: Some(
                    pplx_space_sandbox_store::ingest::PublishedExecutionIdentity {
                        generation,
                        pod_uid: pod_uid.clone(),
                        pod_uid_was_missing: false,
                    },
                ),
            },
        ],
    )
    .await?;
    if finalized.len() != 1 {
        return Err("the published suspend finalized nothing".into());
    }
    tx.commit().await?;

    assert_eq!(
        fixture
            .store
            .committed_suspend_artifact(sandbox_id, generation, &pod_uid,)
            .await?,
        Some(published_artifact),
        "the retirement handoff must accept the exact artifact after projection finalizes"
    );

    let mismatched_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    assert!(matches!(
        fixture
            .store
            .finish_suspended_execution(sandbox_id, generation, &pod_uid, mismatched_artifact,)
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert_eq!(
        claimed_slot_count(fixture, sandbox_id).await?,
        1,
        "artifact mismatch must not consume remaining finalization cleanup"
    );

    fixture
        .store
        .finish_suspended_execution(sandbox_id, generation, &pod_uid, published_artifact)
        .await?;
    assert_eq!(
        claimed_slot_count(fixture, sandbox_id).await?,
        0,
        "the API finalizer must complete cleanup after an exact projection race"
    );
    assert_eq!(
        fixture
            .store
            .claim_suspend_execution(sandbox_id, generation, &pod_uid)
            .await?,
        SuspendExecutionClaim::Completed(published_artifact),
        "a concurrent pause that read the exact execution before finalization must receive its completed suspend"
    );

    let successor = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    assert!(matches!(
        fixture
            .store
            .claim_suspend_execution(sandbox_id, generation, &pod_uid)
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert!(matches!(
        fixture
            .store
            .committed_suspend_artifact(sandbox_id, generation, &pod_uid,)
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    if !fixture
        .store
        .finish_active_execution_if_generation(sandbox_id, successor.generation, "replaced")
        .await?
    {
        return Err("the successor execution was not retired".into());
    }

    let successor_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        successor_artifact.id,
        successor_artifact.kind,
    )
    .await?;

    assert!(matches!(
        fixture
            .store
            .committed_suspend_artifact(sandbox_id, generation, &pod_uid,)
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert!(matches!(
        fixture
            .store
            .finish_suspended_execution(sandbox_id, generation, &pod_uid, successor_artifact,)
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    Ok(())
}

/// Seed a pooled sandbox in the shape `persist_pooled_execution_claim`
/// leaves behind after bind: an active execution running a pod on a node,
/// plus a slot bound to it, whose reserved sandbox id and pod name match it.
/// `lifecycle` is `started`, or `suspending` for a suspend that then claimed
/// the execution.
/// `template_name` must be unique per call — it names the template, its
/// release and the slot's template columns.
async fn seed_bound_claimed_pool_slot(
    fixture: &PostgresStore,
    lifecycle: &str,
    template_name: &str,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("pod-uid"),
            Some("10.90.0.9"),
            None,
        )
        .await?;
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name: "worker-1",
            node_uid: "worker-1-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.11"),
            instance_id: None,
        })
        .await?;

    pplx_space_template_store::templates::insert_if_absent(
        &fixture.pool,
        pplx_space_template_store::templates::NewTemplate {
            id: TemplateId::new(),
            name: template_name,
            description: None,
            org_id: None,
            visibility: TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("the template name is already taken")?;
    let content_hash = pplx_space_content_digest::ContentHash::new(
        pplx_space_content_digest::Digest::sha256([0x5d; 32]),
    );
    let mut tx = fixture.pool.begin().await?;
    let template_release_id = pplx_space_template_release_store::registration::insert_release(
        &mut *tx,
        template_name,
        "fc",
        &content_hash.to_string(),
        None,
        None,
    )
    .await?
    .ok_or("the template release was not inserted")?
    .id;
    let config_id = WarmPoolStore::upsert_manual_config(
        &mut *tx,
        template_release_id,
        &pplx_space_cluster_pool::ManualPoolConfigSpec {
            vcpu: 2,
            memory_mib: 1024,
            disk_mib: None,
            reset_disk_to_template_default: false,
            target_ready_slots: 1,
            refill_per_tick: 1,
            max_warming_slots: 1,
            namespace: "space",
            enabled: true,
            encryptable: false,
        },
    )
    .await?;
    tx.commit().await?;

    // The warm pool warms the slot under the sandbox's reserved id, the
    // create claims it, and the bind stamps it bound.
    let pool_store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(fixture.pool.clone()));
    let slot = pool_store
        .insert_warming_slot(pplx_space_cluster_pool::NewPoolSlot {
            config_id,
            template_release_id,
            reserved_sandbox_id: sandbox_id,
            template_name: &pplx_space_template_model::TemplateName::parse(template_name)?,
            content_hash,
            vcpu: pplx_space_execution_spec::VcpuCount::try_from_u32(2)?,
            memory: pplx_space_byte_size::MemorySize::mib(1024)?,
            pod_name: &execution.pod_name,
            pod_namespace: "space",
        })
        .await?;
    pool_store
        .mark_slot_ready(slot.id, "pod-uid", "10.90.0.9", "worker-1")
        .await?;
    let claim_id = Uuid::now_v7();
    let mut tx = fixture.pool.begin().await?;
    WarmPoolStore::claim_ready_slot_for_release(
        &mut *tx,
        template_release_id,
        "space",
        claim_id,
        false,
    )
    .await?
    .ok_or("the ready slot was not claimed")?;
    if !WarmPoolStore::bind_claimed_slot(&mut *tx, claim_id, sandbox_id).await? {
        return Err("the claimed slot was not bound".into());
    }
    tx.commit().await?;

    match lifecycle {
        "started" => {}
        "suspending" => {
            let generation = ExecutionGeneration::new(execution.generation)?;
            let suspend = fixture
                .store
                .claim_suspend_execution(sandbox_id, generation, &PodUid::parse("pod-uid")?)
                .await?;
            if suspend != SuspendExecutionClaim::Claimed {
                return Err(format!("the suspend claim answered {suspend:?}").into());
            }
        }
        other => {
            return Err(format!("seed_bound_claimed_pool_slot does not reach {other}").into());
        }
    }
    Ok(sandbox_id)
}

/// How many pool slots, in any state, reserve `sandbox_id`.
async fn claimed_slot_count(fixture: &PostgresStore, sandbox_id: SandboxId) -> TestResult<i64> {
    let pool_store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(fixture.pool.clone()));
    Ok(i64::try_from(
        pool_store.pool_reservations(&[sandbox_id]).await?.len(),
    )?)
}

async fn finish_suspended_execution_deletes_bound_claimed_pool_slot(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id =
        seed_bound_claimed_pool_slot(fixture, "suspending", "pool-suspended-slot").await?;
    finish_suspended_execution_for_test(fixture, sandbox_id).await?;
    assert_eq!(
        claimed_slot_count(fixture, sandbox_id).await?,
        0,
        "suspend finalization must delete the bound claimed pool slot"
    );
    Ok(())
}

/// Claim the suspend of `sandbox_id`'s running execution at `generation` on
/// `pod_uid` as the suspend operation does, failing unless this call claimed
/// it (from `started` or `paused`).
async fn claim_suspend(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> TestResult {
    match fixture
        .store
        .claim_suspend_execution(sandbox_id, generation, pod_uid)
        .await?
    {
        SuspendExecutionClaim::Claimed => Ok(()),
        other => Err(format!("the suspend claim returned {other:?}").into()),
    }
}

/// Record the worker node `node_name` (registered as `node_id` at `address`)
/// as the node of `sandbox_id`'s active execution, as the pod's node
/// observation does: both node columns become `node_id`, placement
/// `on_node`, and `placement_changed_at` the database clock.
async fn place_on_node(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
    node_id: NodeId,
    node_name: &str,
    address: &str,
) -> TestResult {
    let node_uid = format!("uid-{node_name}");
    fixture
        .store
        .persist_pod_node_placement(PodNodePlacement {
            sandbox_id,
            node_name,
            node_uid: &node_uid,
            node_id,
            role: NodeRole::Worker,
            address: Some(address),
            instance_id: None,
        })
        .await?;
    if stored_sandbox_record(&fixture.pool, sandbox_id)
        .await?
        .active_node_id
        != Some(node_id)
    {
        return Err("the pod node placement was not recorded".into());
    }
    Ok(())
}

/// Stamp `sandbox_id`'s placement clock with the database clock through the
/// unplace a pod teardown writes. It also clears `active_node_id` and
/// `target_node_id`, refuses a `stopped` row, and leaves the lifecycle as it is.
async fn bump_placement_clock(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    let unplaced =
        pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown(&mut *tx, sandbox_id)
            .await?;
    tx.commit().await?;
    if !unplaced {
        return Err("the pod teardown unplace refused the row".into());
    }
    Ok(())
}

async fn suspend_commit_finishes_after_exact_execution_is_forgotten(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed_sandbox_id = sandbox_id;
    let pod_uid = PodUid::parse("forgotten-suspend-pod-uid")?;
    let published_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };

    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(typed_sandbox_id)
        .await?;
    let generation = ExecutionGeneration::new(execution.generation)?;
    // An observed pod IP moves the execution to `running`.
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some(pod_uid.as_str()),
            Some("100.64.101.40"),
            None,
        )
        .await?;
    claim_suspend(fixture, sandbox_id, generation, &pod_uid).await?;

    assert!(
        fixture
            .store
            .forget_pod_tracking_if_generation(
                sandbox_id,
                execution.generation,
                PodTrackingCleanupCause::ExplicitTeardown,
            )
            .await?,
        "terminal cleanup must retire the execution used by this regression"
    );

    fixture
        .store
        .persist_or_accept_suspend_commit(
            typed_sandbox_id,
            generation,
            &pod_uid,
            published_artifact,
        )
        .await?;

    let (lifecycle, placement, marker_id, marker_kind): (
        String,
        String,
        Option<Uuid>,
        Option<String>,
    ) = sqlx::query_as(sql!(
        "SELECT lifecycle,
                placement,
                current_local_artifact_id,
                current_local_artifact_kind
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(placement, "unplaced");
    assert_eq!(marker_id, Some(published_artifact.id.as_uuid()));
    assert_eq!(marker_kind.as_deref(), Some("full"));

    let ExecutionRow { active, state, .. } = stored_executions(&fixture.pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| {
            execution.generation == generation.get() && execution.pod_uid.as_ref() == Some(&pod_uid)
        })
        .ok_or("the sandbox has no execution at that generation and pod")?;
    assert!(!active);
    assert_eq!(state, "suspended");

    fixture
        .store
        .finish_suspended_execution(sandbox_id, generation, &pod_uid, published_artifact)
        .await?;
    Ok(())
}

async fn durable_suspend_snapshot_artifact_requires_this_suspends_snapshot(
    fixture: &PostgresStore,
) -> TestResult {
    let node = NodeId::new();
    let other_node = NodeId::new();
    for (id, name) in [(node, "suspend-node"), (other_node, "other-node")] {
        seed_ready_k8s_node(&fixture.pool, id, name, "10.0.0.30").await?;
    }
    // (case, snapshot node, taken before the suspend began, live location, accepted)
    let cases = [
        ("this suspend's snapshot", node, false, true, true),
        ("an earlier suspend's snapshot", node, true, true, false),
        ("another node's snapshot", other_node, false, true, false),
        ("an orphaned snapshot", node, false, false, false),
    ];
    for (case, source_node, before_suspend, live_location, accepted) in cases {
        let sandbox_id = SandboxId::new();
        let artifact = super::super::super::PublishedLocalArtifact {
            id: LocalArtifactId::new(),
            kind: ArtifactKind::Full,
        };
        // A pooled wake's stamp starts the sandbox on `node` as its active
        // node and records no target node, so only a check against the
        // active node accepts this suspend's snapshot.
        seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
        if !action_stamp::stamp_pooled_post_wake(&fixture.pool, sandbox_id, Some(node)).await? {
            return Err(format!("{case}: the sandbox was not started on its node").into());
        }
        let execution = fixture
            .store
            .ensure_active_execution_row(sandbox_id)
            .await?;
        let generation = ExecutionGeneration::new(execution.generation)?;
        let pod_uid = PodUid::parse("suspend-pod-uid")?;
        fixture
            .store
            .persist_pod_metadata(
                sandbox_id,
                execution.generation,
                Some(pod_uid.as_str()),
                Some("100.64.101.30"),
                None,
            )
            .await?;
        // The snapshot's timestamp is its registration's clock, so an earlier
        // suspend's snapshot is one registered before this suspend's claim.
        let register = || {
            register_snapshot(
                &fixture.pool,
                sandbox_id,
                pplx_space_snapshot_model::SnapshotKind::Full,
                pplx_space_snapshot_model::SnapshotState::Ready,
                "s3://space-test/suspend?region=us-east-1",
                Some(source_node),
                Some((artifact.id, ArtifactKind::Full, ArtifactOrigin::Suspend)),
            )
        };
        let snapshot_id = if before_suspend {
            let snapshot_id = register().await?;
            claim_suspend(fixture, sandbox_id, generation, &pod_uid).await?;
            snapshot_id
        } else {
            claim_suspend(fixture, sandbox_id, generation, &pod_uid).await?;
            register().await?
        };
        if !live_location {
            // No writer is known to leave an attached location with
            // `orphaned_at` set: every orphaning write also detaches it. The
            // raw seed stays because this case is the only test reaching the
            // durable suspend-snapshot read's live-location check
            // (crates/l30_storage/sandbox/store/src/suspend_reads.rs:205).
            sqlx::query(sql!(
                "UPDATE snapshot_storage_locations
                    SET orphaned_at = NOW()
                  WHERE snapshot_id = $1"
            ))
            .bind(snapshot_id)
            .execute(&fixture.pool)
            .await?;
        }

        let found = fixture
            .store
            .durable_suspend_snapshot_artifact(sandbox_id, generation, &pod_uid)
            .await?;
        assert_eq!(found, accepted.then_some(artifact), "{case}");
        if accepted {
            // The handoff then runs as for the node's published identity:
            // nothing is committed yet, the commit takes the recovered
            // artifact, and finishing leaves the sandbox suspended.
            assert_eq!(
                fixture
                    .store
                    .committed_suspend_artifact(sandbox_id, generation, &pod_uid)
                    .await?,
                None,
                "{case}"
            );
            fixture
                .store
                .persist_or_accept_suspend_commit(sandbox_id, generation, &pod_uid, artifact)
                .await?;
            assert_eq!(
                fixture
                    .store
                    .committed_suspend_artifact(sandbox_id, generation, &pod_uid)
                    .await?,
                Some(artifact),
                "{case}"
            );
            fixture
                .store
                .finish_suspended_execution(sandbox_id, generation, &pod_uid, artifact)
                .await?;
            let pplx_space_sandbox_store::SandboxRecord {
                lifecycle,
                placement,
                current_local_artifact_id: marker,
                ..
            } = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
            let ExecutionRow {
                active: execution_active,
                state: execution_state,
                ..
            } = stored_execution(&fixture.pool, sandbox_id, generation.get()).await?;
            assert_eq!(
                (
                    lifecycle.as_str(),
                    placement.as_str(),
                    marker,
                    execution_active,
                    execution_state.as_str()
                ),
                (
                    "suspended",
                    "unplaced",
                    Some(artifact.id),
                    false,
                    "suspended"
                ),
                "{case}"
            );
        }
    }
    Ok(())
}

async fn committed_suspend_artifact_belongs_to_the_active_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let typed_sandbox_id = sandbox_id;
    let stale_artifact_id = LocalArtifactId::new();
    let current_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };

    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let prior_execution = fixture
        .store
        .ensure_active_execution_row(typed_sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            prior_execution.generation,
            Some("prior-pod-uid"),
            Some("100.64.101.20"),
            None,
        )
        .await?;
    if !fixture
        .store
        .finish_active_execution_if_generation(sandbox_id, prior_execution.generation, "suspended")
        .await?
    {
        return Err("the prior execution was not retired".into());
    }
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        stale_artifact_id,
        ArtifactKind::Full,
    )
    .await?;

    let current_execution = fixture
        .store
        .ensure_active_execution_row(typed_sandbox_id)
        .await?;
    let current_generation = ExecutionGeneration::new(current_execution.generation)?;
    let current_pod_uid = PodUid::parse("current-pod-uid")?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            current_execution.generation,
            Some(current_pod_uid.as_str()),
            Some("100.64.101.21"),
            None,
        )
        .await?;
    claim_suspend(fixture, sandbox_id, current_generation, &current_pod_uid).await?;

    assert_eq!(
        fixture
            .store
            .committed_suspend_artifact(typed_sandbox_id, current_generation, &current_pod_uid,)
            .await?,
        None,
        "a prior execution's artifact pointer must not commit the current execution's suspend"
    );

    fixture
        .store
        .persist_or_accept_suspend_commit(
            typed_sandbox_id,
            current_generation,
            &current_pod_uid,
            current_artifact,
        )
        .await?;
    assert_eq!(
        fixture
            .store
            .committed_suspend_artifact(typed_sandbox_id, current_generation, &current_pod_uid,)
            .await?,
        Some(current_artifact)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_worker_suspend_result_cannot_retire_replacement() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    let typed_sandbox_id = sandbox_id;
    let stale_artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    let stale_pod_uid = PodUid::parse("old-worker-pod-uid")?;
    let replacement_pod_uid = PodUid::parse("new-worker-pod-uid")?;

    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let stale_execution = fixture
        .store
        .ensure_active_execution_row(typed_sandbox_id)
        .await?;
    let stale_generation = ExecutionGeneration::new(stale_execution.generation)?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            stale_execution.generation,
            Some(stale_pod_uid.as_str()),
            Some("100.64.101.30"),
            None,
        )
        .await?;
    if !fixture
        .store
        .finish_active_execution_if_generation(sandbox_id, stale_execution.generation, "forgotten")
        .await?
    {
        return Err("the stale execution was not retired".into());
    }

    let replacement_execution = fixture
        .store
        .ensure_active_execution_row(typed_sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            replacement_execution.generation,
            Some(replacement_pod_uid.as_str()),
            Some("100.64.101.31"),
            None,
        )
        .await?;
    claim_suspend(
        &fixture,
        sandbox_id,
        ExecutionGeneration::new(replacement_execution.generation)?,
        &replacement_pod_uid,
    )
    .await?;

    assert!(matches!(
        fixture
            .store
            .persist_or_accept_suspend_commit(
                typed_sandbox_id,
                stale_generation,
                &stale_pod_uid,
                stale_artifact,
            )
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert!(matches!(
        fixture
            .store
            .finish_suspended_execution(
                sandbox_id,
                stale_generation,
                &stale_pod_uid,
                stale_artifact,
            )
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));

    let ExecutionRow {
        generation,
        pod_uid,
        ..
    } = stored_active_execution(&fixture.pool, sandbox_id).await?;
    assert_eq!(
        (generation, pod_uid),
        (
            replacement_execution.generation,
            Some(replacement_pod_uid.clone())
        )
    );
    // As stored, untrimmed: a later suspend compares the UID exactly.
    let replacement =
        execution_by_generation_row(&fixture.pool, sandbox_id, replacement_execution.generation)
            .await?;
    assert_eq!(
        (replacement.active, replacement.pod_uid.as_deref()),
        (true, Some(replacement_pod_uid.as_str())),
        "the replacement stays active with its pod UID stored exactly"
    );
    Ok(())
}

async fn finish_suspended_execution_keeps_fresh_snapshot_portable(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();

    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    place_on_node(fixture, sandbox_id, node_id, "portable-node", "10.90.0.10").await?;
    // Time passes since the placement, so a finalization that refreshed or
    // clamped an old placement clock would show.
    let prior_placement = aged_clock()?;
    age_placement_changed_at(&fixture.pool, sandbox_id, prior_placement).await?;

    // The suspend's backup is registered before the suspend finalizes, for
    // the artifact the suspend then commits.
    let artifact_id = LocalArtifactId::new();
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        pplx_space_snapshot_model::SnapshotState::Ready,
        "s3://space-test/suspend-snapshot?region=us-east-1",
        Some(node_id),
        Some((artifact_id, ArtifactKind::Full, ArtifactOrigin::Suspend)),
    )
    .await?;
    finish_suspended_execution_with_artifact(fixture, sandbox_id, artifact_id).await?;

    let placement_changed_at = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .placement_changed_at;
    assert_eq!(placement_changed_at, Some(prior_placement));

    let portable =
        pplx_space_sandbox_store::placement_gate::placement_gate(&fixture.pool, sandbox_id)
            .await?
            .ok_or("the sandboxes row is missing")?
            .portable;
    assert!(
        portable,
        "fresh ready S3 snapshot should drop restore node affinity after suspend cleanup"
    );

    Ok(())
}

async fn creating_snapshot_does_not_select_stale_remote_uri_until_ready(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();

    // Each step stamps the database clock, so their order sets the previous
    // snapshot before the placement and the current upload after it.
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        pplx_space_snapshot_model::SnapshotState::Ready,
        "s3://space-test/previous-suspend?region=us-east-1",
        None,
        None,
    )
    .await?;
    bump_placement_clock(&fixture.pool, sandbox_id).await?;
    let current_snapshot_id = register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        pplx_space_snapshot_model::SnapshotState::Creating,
        "s3://space-test/current-suspend?region=us-east-1",
        None,
        None,
    )
    .await?;
    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;

    let uri_while_creating = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;

    assert_eq!(uri_while_creating, None);

    // Evacuation mode must ALSO refuse the stale prior-cycle snapshot
    // while the current suspend upload is still `creating`. The newest
    // full snapshot is the `creating` one, so `no_newer_full_snapshot`
    // excludes the older `ready` row — restoring it would lose every
    // change since the previous wake (the data-loss bug this guards).
    let evac_uri_while_creating = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::NewestRemote)
        .await?;
    assert_eq!(
        evac_uri_while_creating, None,
        "evacuation restore must not select a stale snapshot while the current upload is in flight"
    );

    pplx_space_snapshot_store::upload::finalize_attempt(
        &fixture.pool,
        current_snapshot_id,
        pplx_space_snapshot_model::SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the current upload was not creating")?;

    let uri_after_ready = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;

    assert_eq!(
        uri_after_ready.as_deref(),
        Some("s3://space-test/current-suspend?region=us-east-1")
    );

    // Once the current upload finalizes, the newest full snapshot is
    // `ready`, so the evacuation path selects it (not the stale one).
    let evac_uri_after_ready = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::NewestRemote)
        .await?;
    assert_eq!(
        evac_uri_after_ready.as_deref(),
        Some("s3://space-test/current-suspend?region=us-east-1"),
        "evacuation restore selects the current snapshot once it is the newest ready one"
    );
    Ok(())
}

async fn restoring_sandbox_selects_newest_ready_snapshot_after_placement_bump(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();

    // The snapshot is registered before the restore claim and the restore's
    // placement after it, each stamped with the database clock.
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;
    let snapshot_id = register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        pplx_space_snapshot_model::SnapshotState::Ready,
        "s3://space-test/restoring-suspend?region=us-east-1",
        None,
        None,
    )
    .await?;
    // A second passes before the restore places the sandbox, so the snapshot
    // predates the bumped placement clock by more than the statements' gap.
    let aged = sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - INTERVAL '1 second' WHERE id = $1"
    ))
    .bind(snapshot_id)
    .execute(&fixture.pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the snapshot is missing".into());
    }
    user_fresh_restore_token(
        fixture
            .store
            .begin_restore_lifecycle(sandbox_id, false)
            .await?,
    );
    bump_placement_clock(&fixture.pool, sandbox_id).await?;
    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;

    let uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;

    assert_eq!(
        uri.as_deref(),
        Some("s3://space-test/restoring-suspend?region=us-east-1"),
        "restoring retries should not strand a durable snapshot just because restore placement bumped placement_changed_at"
    );
    Ok(())
}

async fn suspend_restore_selector_ignores_orphaned_storage_locations(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "suspended").await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/live-older?region=us-east-1",
        1,
        None,
    )
    .await?;
    let newer_snapshot_id = insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/orphaned-newer?region=us-east-1",
        2,
        None,
    )
    .await?;
    // Production orphaning also detaches snapshot_id atomically, and no
    // writer is known to leave an attached location with `orphaned_at` set.
    // The raw seed stays because this test is the only one reaching the
    // suspend restore selector's `ssl.orphaned_at IS NULL`
    // (crates/l30_storage/sandbox/store/src/restore_source.rs:255). The
    // production detach is modeled below.
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
            SET orphaned_at = NOW()
          WHERE snapshot_id = $1"
    ))
    .bind(newer_snapshot_id)
    .execute(&fixture.pool)
    .await?;
    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;

    let fallback = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(
        fallback.as_deref(),
        Some("s3://space-test/live-older?region=us-east-1"),
        "an orphaned newer location must not hide the newest live snapshot"
    );

    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
            SET snapshot_id = NULL
          WHERE snapshot_id = $1"
    ))
    .bind(newer_snapshot_id)
    .execute(&fixture.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
             (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, '00000000-0000-0000-0000-000000000001')"
    ))
    .bind(newer_snapshot_id)
    .bind("s3://space-test/live-newer?region=us-east-1")
    .execute(&fixture.pool)
    .await?;
    let newest_live = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(
        newest_live.as_deref(),
        Some("s3://space-test/live-newer?region=us-east-1"),
        "a replacement live location must make the newer snapshot selectable while the detached orphan remains"
    );

    Ok(())
}

async fn restoring_retry_uses_pre_restore_snapshot_when_late_branch_publishes_artifact(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    let source_artifact_id = LocalArtifactId::new();
    let late_branch_artifact_id = LocalArtifactId::new();

    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        late_branch_artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/g2-source?region=us-east-1",
        -1,
        Some(source_artifact_id),
    )
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/g3-late-branch?region=us-east-1",
        1,
        Some(late_branch_artifact_id),
    )
    .await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    user_redrive_restore_token(claim);
    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;

    // Act.
    let uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;

    // Assert.
    assert_eq!(
        uri.as_deref(),
        Some("s3://space-test/g2-source?region=us-east-1")
    );
    Ok(())
}

async fn restoring_retry_refuses_prior_placement_snapshot_after_late_branch_artifact(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    let late_branch_artifact_id = LocalArtifactId::new();

    // The placement precedes the restore claim, each stamped with the
    // database clock; the late branch publishes its artifact during restore.
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;
    bump_placement_clock(&fixture.pool, sandbox_id).await?;
    user_fresh_restore_token(
        fixture
            .store
            .begin_restore_lifecycle(sandbox_id, false)
            .await?,
    );
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        late_branch_artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    // The placement came half an hour before the restore claim, so the prior
    // snapshot an hour before the claim predates it by half an hour.
    let aged = sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement_changed_at = lifecycle_changed_at - INTERVAL '30 minutes'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the sandboxes row is missing".into());
    }
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/g1-prior-placement?region=us-east-1",
        -60,
        None,
    )
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/g3-late-branch?region=us-east-1",
        1,
        Some(late_branch_artifact_id),
    )
    .await?;
    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;

    // Act.
    let uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;

    // Assert.
    assert_eq!(uri, None);
    Ok(())
}

async fn restoring_retry_refuses_markerless_snapshot_after_late_branch_artifact(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    let late_branch_artifact_id = LocalArtifactId::new();

    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        late_branch_artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/markerless-prior?region=us-east-1",
        -60,
        None,
    )
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/g3-late-branch?region=us-east-1",
        1,
        Some(late_branch_artifact_id),
    )
    .await?;
    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;

    // Act.
    let uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;

    // Assert.
    assert_eq!(uri, None);
    Ok(())
}

async fn forget_pod_tracking_preserves_execution_history(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    place_on_node(fixture, sandbox_id, node_id, "history-node", "10.90.0.10").await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("pod-uid"),
            Some("10.90.0.9"),
            None,
        )
        .await?;
    fixture
        .store
        .forget_pod_tracking(sandbox_id, PlacementClock::Bump)
        .await?;

    let ExecutionRow {
        generation,
        pod_name,
        active,
        state,
        pod_ip,
        ..
    } = stored_executions(&fixture.pool, sandbox_id)
        .await?
        .into_iter()
        .next()
        .ok_or("the sandbox has no execution")?;
    assert_eq!(generation, execution.generation);
    assert_eq!(pod_name, execution.pod_name);
    assert!(!active);
    assert_eq!(state, "forgotten");
    assert_eq!(pod_ip, None);

    let pplx_space_sandbox_store::SandboxRecord {
        lifecycle,
        placement,
        active_node_id,
        target_node_id,
        ..
    } = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    assert_eq!(lifecycle, "started");
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert_eq!(target_node_id, None);
    Ok(())
}

async fn forget_pod_tracking_deletes_bound_claimed_pool_slot(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = seed_bound_claimed_pool_slot(fixture, "started", "pool-retired-slot").await?;
    fixture
        .store
        .forget_pod_tracking(sandbox_id, PlacementClock::Bump)
        .await?;
    assert_eq!(
        claimed_slot_count(fixture, sandbox_id).await?,
        0,
        "pod-tracking teardown must delete the bound claimed pool slot"
    );
    Ok(())
}

async fn forget_pod_tracking_recovers_started_with_current_suspend_backup(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let artifact_id = LocalArtifactId::new();
    let uri = "s3://space-test/generic-current-suspend?region=us-east-1";

    // A create whose pod is placed but not yet command-ready finishes
    // `started` with `command_ready_pending` set.
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    place_on_node(fixture, sandbox_id, node_id, "backup-node", "10.90.0.10").await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        &fixture.pool,
        sandbox_id,
        SandboxLifecycle::Started.as_str(),
        "on_node",
        Some(node_id),
        false,
        None,
    )
    .await?
    {
        return Err("the create finalization matched no row".into());
    }
    mark_current_local_artifact(&fixture.pool, sandbox_id, artifact_id, ArtifactKind::Full).await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("pod-uid"),
            Some("10.90.0.9"),
            None,
        )
        .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        uri,
        1,
        Some(artifact_id),
    )
    .await?;

    fixture
        .store
        .forget_pod_tracking(sandbox_id, PlacementClock::Bump)
        .await?;

    let (
        lifecycle,
        placement,
        active_node_id,
        target_node_id,
        placement_changed_at,
        command_ready_pending,
        current_artifact_id,
    ): ForgottenSuspendedRow = sqlx::query_as(sql!(
        "SELECT lifecycle,
                placement,
                active_node_id,
                target_node_id,
                placement_changed_at,
                command_ready_pending,
                current_local_artifact_id
         FROM sandboxes
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(placement, "unplaced");
    assert_eq!(active_node_id, None);
    assert_eq!(target_node_id, None);
    assert_eq!(placement_changed_at, None);
    assert!(!command_ready_pending);
    assert_eq!(current_artifact_id, Some(artifact_id));

    let active_count: i64 = stored_active_execution_count(&fixture.pool, sandbox_id).await?;
    assert_eq!(active_count, 0);

    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;
    let selected_uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(selected_uri.as_deref(), Some(uri));
    Ok(())
}

async fn forget_pod_tracking_clears_stale_marker_for_newest_current_suspend_backup(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let stale_artifact_id = LocalArtifactId::new();
    let current_artifact_id = LocalArtifactId::new();
    let current_uri = "s3://space-test/generic-newest-suspend?region=us-east-1";

    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    mark_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        stale_artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("pod-uid"),
            Some("10.90.0.9"),
            None,
        )
        .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        "s3://space-test/generic-stale-suspend?region=us-east-1",
        -1,
        Some(stale_artifact_id),
    )
    .await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        current_uri,
        1,
        Some(current_artifact_id),
    )
    .await?;

    fixture
        .store
        .forget_pod_tracking(sandbox_id, PlacementClock::Bump)
        .await?;

    let sandbox = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    let (lifecycle, current_artifact_id) = (sandbox.lifecycle, sandbox.current_local_artifact_id);
    assert_eq!(lifecycle, "suspended");
    assert_eq!(
        current_artifact_id, None,
        "stale marker must be cleared so restore selects the newest current snapshot"
    );

    let sandbox = fixture.store.require_sandbox(sandbox_id).await?;
    let selected_uri = fixture
        .store
        .selected_suspend_restore_storage_uri(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(selected_uri.as_deref(), Some(current_uri));
    Ok(())
}

async fn forget_pod_tracking_keeps_started_when_suspend_backup_is_unsafe(
    fixture: &PostgresStore,
) -> TestResult {
    // Activity the node published exactly a minute after the suspend
    // snapshot, so the snapshot no longer covers the sandbox's last access or
    // command, by the publisher's one-minute throttle and no more.
    let stale_activity = SandboxId::new();
    seed_sandbox(&fixture.pool, stale_activity, SandboxLifecycle::Started).await?;
    let stale_activity_generation = fixture
        .store
        .ensure_active_execution_row(stale_activity)
        .await?
        .generation;
    let stale_activity_node = NodeId::new();
    place_on_node(
        fixture,
        stale_activity,
        stale_activity_node,
        &format!("space-test-node-{}", stale_activity_node.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;
    fixture
        .store
        .persist_pod_metadata(
            stale_activity,
            stale_activity_generation,
            Some("pod-uid"),
            Some("10.90.0.9"),
            None,
        )
        .await?;
    let stale_snapshot = register_snapshot(
        &fixture.pool,
        stale_activity,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/generic-stale-vs-activity?region=us-east-1",
        None,
        Some((
            LocalArtifactId::new(),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
        )),
    )
    .await?;
    let stale_snapshot_timestamp = pplx_space_snapshot_store::get(&fixture.pool, stale_snapshot)
        .await?
        .ok_or("the suspend snapshot is missing")?
        .timestamp();
    let activity_at =
        OffsetDateTime::from_unix_timestamp_nanos(stale_snapshot_timestamp.as_nanosecond())?
            + Duration::from_secs(60);
    pplx_space_sandbox_store::ingest::advance_published_activity(
        &fixture.pool,
        stale_activity_node,
        serde_json::json!([{
            "sandbox_id": stale_activity,
            "last_used_at": activity_at,
            "last_access_at": activity_at,
            "last_command_at": activity_at,
        }]),
    )
    .await?;
    // The publisher throttles small moves, so check that it stored both
    // clocks: the gap the cleanup sees is the one published.
    let published =
        pplx_space_sandbox_store::direct::sandbox_listing::by_id(&fixture.pool, stale_activity)
            .await?
            .ok_or("the sandboxes row is missing")?;
    assert_eq!(
        (published.last_access_at, published.last_command_at),
        (Some(activity_at), Some(activity_at)),
        "the publisher must store both activity clocks a minute after the snapshot"
    );

    // A full `stop` snapshot registered after the suspend snapshot, so the
    // suspend snapshot is no longer the newest one a restore would select.
    let newer_non_suspend = SandboxId::new();
    seed_sandbox(&fixture.pool, newer_non_suspend, SandboxLifecycle::Started).await?;
    let newer_non_suspend_execution = fixture
        .store
        .ensure_active_execution_row(newer_non_suspend)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            newer_non_suspend,
            newer_non_suspend_execution.generation,
            Some("pod-uid"),
            Some("10.90.0.10"),
            None,
        )
        .await?;
    register_snapshot(
        &fixture.pool,
        newer_non_suspend,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/generic-current-suspend-blocked?region=us-east-1",
        None,
        Some((
            LocalArtifactId::new(),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
        )),
    )
    .await?;
    register_snapshot(
        &fixture.pool,
        newer_non_suspend,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/generic-newer-stop?region=us-east-1",
        None,
        Some((
            LocalArtifactId::new(),
            ArtifactKind::Full,
            ArtifactOrigin::Stop,
        )),
    )
    .await?;

    fixture
        .store
        .forget_pod_tracking(stale_activity, PlacementClock::Bump)
        .await?;
    fixture
        .store
        .forget_pod_tracking(newer_non_suspend, PlacementClock::Bump)
        .await?;

    let stale_activity_lifecycle: String = stored_lifecycle(&fixture.pool, stale_activity).await?;
    assert_eq!(stale_activity_lifecycle, "started");

    let newer_non_suspend_lifecycle: String =
        stored_lifecycle(&fixture.pool, newer_non_suspend).await?;
    assert_eq!(newer_non_suspend_lifecycle, "started");
    Ok(())
}

/// A `PlacementClock::Preserve` forget (the `retire_execution` path the
/// failed-sandbox cleanup uses) must not bump `placement_changed_at`, or a
/// markerless (`current_local_artifact_id IS NULL`) failed row's ready
/// snapshot — selectable before the retire under the legacy freshness gate
/// — would flip to "stale" afterward and strand a recoverable sandbox even
/// though the snapshot rows are untouched.
async fn forget_pod_tracking_preserve_keeps_markerless_snapshot_selectable(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    // A started sandbox placed on its pod's node, then failed there by the
    // node drain's give-up, keeping that placement and its clock.
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let generation = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?
        .generation;
    let node_id = NodeId::new();
    place_on_node(
        fixture,
        sandbox_id,
        node_id,
        &format!("space-test-node-{}", node_id.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;
    let failed_from = pplx_space_sandbox_store::drain::mark_sandbox_failed_on_node(
        &fixture.pool,
        sandbox_id,
        node_id,
        &[SandboxLifecycle::Started.as_str()],
    )
    .await?;
    if failed_from != [SandboxLifecycle::Started.as_str()] {
        return Err("the drain give-up did not fail the started sandbox".into());
    }
    // Time passes since the placement, so a retire that refreshed or clamped
    // an old placement clock would show.
    let prior_placement = aged_clock()?;
    age_placement_changed_at(&fixture.pool, sandbox_id, prior_placement).await?;

    // Markerless on purpose: nothing above sets `current_local_artifact_id`,
    // so portability falls to the legacy
    // `sn.timestamp >= placement_changed_at` branch this test guards. The
    // snapshot is registered after the placement, so it is fresh relative to
    // it before the retire runs.
    register_snapshot(
        &fixture.pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        SnapshotState::Ready,
        "s3://space-test/failed-snapshot?region=us-east-1",
        None,
        None,
    )
    .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("pod-uid"),
            Some("10.90.0.9"),
            None,
        )
        .await?;

    let fresh_query = format!(
        "SELECT EXISTS (
             SELECT 1 FROM sandboxes s WHERE s.id = $1 AND {}
         )",
        fresh_ready_snapshot_exists("s")
    );
    let selectable_before: bool =
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(fresh_query.as_str())))
            .bind(sandbox_id)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(
        selectable_before,
        "the ready snapshot must be selectable before the retire"
    );

    fixture
        .store
        .forget_pod_tracking(sandbox_id, PlacementClock::Preserve)
        .await?;

    let placement_changed_at = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .placement_changed_at;
    assert_eq!(
        placement_changed_at,
        Some(prior_placement),
        "a preserving retire must not bump placement_changed_at"
    );

    let selectable_after: bool =
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(fresh_query.as_str())))
            .bind(sandbox_id)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(
        selectable_after,
        "the ready snapshot must stay selectable after a preserving retire — \
         the failed-cleanup reap must not strand a recoverable snapshot"
    );
    Ok(())
}

async fn begin_restore_lifecycle_preserves_retry_and_marker_claim_rules(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let err = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await
        .expect_err("started sandbox should not enter restore lifecycle");
    assert!(matches!(err, SubstrateError::Conflict { .. }));

    if !action_stamp::stamp_action_lifecycle(&fixture.pool, sandbox_id, ActionStamp::Suspend)
        .await?
    {
        return Err("the suspend stamp was refused".into());
    }
    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let first_token = user_fresh_restore_token(claim);

    let (lifecycle, lease_active, lease_token): (String, bool, Option<Uuid>) =
        sqlx::query_as(sql!(
            "SELECT lifecycle,
                COALESCE(restore_lease_expires_at > NOW(), FALSE),
                restore_lease_token
           FROM sandboxes
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(lifecycle, "restoring");
    assert!(lease_active, "user restore claim must acquire a live lease");
    assert_eq!(lease_token, Some(first_token));

    // A slow restore: `restoring` long enough to be near the sweeper's reap
    // window, so a retry that clamped the source cutoff forward would show.
    age_lifecycle_changed_at(&fixture.pool, sandbox_id).await?;

    let err = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await
        .expect_err("a live restore lease must block a concurrent redrive");
    let SubstrateError::RestoreInFlight {
        lease_remaining, ..
    } = err
    else {
        panic!("expected RestoreInFlight, got {err:?}");
    };
    let lease_remaining =
        lease_remaining.expect("a collision against a live lease must carry lease remaining");
    assert!(
        lease_remaining > Duration::ZERO
            && lease_remaining <= Duration::from_secs(u64::try_from(recovery_lease_ttl_secs())?),
        "lease remaining must sit within the lease TTL, got {lease_remaining:?}"
    );

    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;

    let original_source_boundary: OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;

    // User retry after the lease expires: a timed-out restore intentionally
    // stays `restoring`; retrying must preserve the original source boundary
    // while taking ownership with a fresh lease.
    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let second_token = user_redrive_restore_token(claim);
    assert_ne!(
        first_token, second_token,
        "a redrive must take ownership with a fresh lease token"
    );
    let (lifecycle, source_boundary, lease_token): (String, OffsetDateTime, Option<Uuid>) =
        sqlx::query_as(sql!(
            "SELECT lifecycle, lifecycle_changed_at, restore_lease_token
           FROM sandboxes
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        lifecycle, "restoring",
        "user restore retry should idempotently keep restoring lifecycle"
    );
    assert_eq!(
        source_boundary, original_source_boundary,
        "re-driving a restoring row must not widen the pre-restore source window"
    );
    assert_eq!(lease_token, Some(second_token));

    // Marker-required claim (the cluster-controller's deferred cohort
    // restore). A suspended row with NO `evacuation_restore_target` must
    // lose the claim — this is what stops the drain re-drive from
    // restoring a sandbox a concurrent user restore cleared the marker
    // on. With the marker set, the claim succeeds.
    let unmarked_id = SandboxId::new();
    seed_sandbox(&fixture.pool, unmarked_id, SandboxLifecycle::Suspended).await?;
    let err = fixture
        .store
        .begin_restore_lifecycle(unmarked_id, true)
        .await
        .expect_err("marker-required claim must fail when the marker is NULL");
    // The marker-loss CAS surfaces the dedicated `EvacuationClaimLost`
    // variant (NOT a generic `Conflict`), so the cohort-restore caller can
    // treat it as a clean deferral without swallowing real `Conflict`s
    // like a wake-RPC failure on the rebuilt pod.
    assert!(matches!(err, SubstrateError::EvacuationClaimLost { .. }));
    let lifecycle: String = stored_lifecycle(&fixture.pool, unmarked_id).await?;
    assert_eq!(lifecycle, "suspended", "lost claim must not flip lifecycle");

    let marker_id = SandboxId::new();
    seed_evacuated_suspended(fixture, marker_id).await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(marker_id, true)
        .await?;
    assert_evacuation_fresh_restore_claim(claim);
    // Evacuation restore claims must not acquire user restore leases: the row
    // flips to `restoring` with no `restore_lease_token`, and the marker
    // that gated the claim is still visible.
    insta::assert_yaml_snapshot!(sandbox_lease_row(&fixture.pool, marker_id).await?);

    // The user restore path must NOT grab a `restoring` row whose
    // evacuation marker is still set: that is a drain restore in flight,
    // and claiming it would double-drive a second wake. (A *markerless*
    // `restoring` row — the user's own timed-out restore — is re-drivable;
    // see the user-retry case earlier.) The claim loses, and neither the
    // lifecycle nor the marker changes.
    let err = fixture
        .store
        .begin_restore_lifecycle(marker_id, false)
        .await
        .expect_err("user restore must not take over a marker-set restoring row");
    assert!(matches!(err, SubstrateError::Conflict { .. }));
    // A rejected user claim must not flip lifecycle or clear the in-flight
    // drain marker.
    insta::assert_yaml_snapshot!(sandbox_lease_row(&fixture.pool, marker_id).await?);

    // Crash-recovery re-drive: the evacuation claim accepts an already-
    // `restoring` row (marker still set) so the recovery sweep can resume
    // a restore whose controller died before finalize. Idempotent — the
    // row stays `restoring`, and the marker remains required.
    let claim = fixture
        .store
        .begin_restore_lifecycle(marker_id, true)
        .await?;
    assert_evacuation_redrive_restore_claim(claim);
    let lifecycle: String = stored_lifecycle(&fixture.pool, marker_id).await?;
    assert_eq!(
        lifecycle, "restoring",
        "recovery re-claim of a restoring row is idempotent"
    );

    // A markerless `restoring` row: the user's own restore, claimed from
    // `suspended` and released after a clean failure.
    let markerless_restoring_id = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        markerless_restoring_id,
        SandboxLifecycle::Restoring,
    )
    .await?;
    let err = fixture
        .store
        .begin_restore_lifecycle(markerless_restoring_id, true)
        .await
        .expect_err("marker-required claim must fail for restoring rows without the marker");
    assert!(matches!(err, SubstrateError::EvacuationClaimLost { .. }));
    let lifecycle: String = stored_lifecycle(&fixture.pool, markerless_restoring_id).await?;
    assert_eq!(
        lifecycle, "restoring",
        "lost restoring claim must not change lifecycle"
    );

    // User-takeover claim (`require_evacuation_marker = false`) clears the
    // marker atomically in the same CAS, so a later user suspend can't
    // leave a stale marker for the restore sweep — and so the drain claim
    // can't double-drive a user-claimed `restoring` row.
    let user_sandbox_id = SandboxId::new();
    seed_evacuated_suspended(fixture, user_sandbox_id).await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(user_sandbox_id, false)
        .await?;
    let user_token = user_fresh_restore_token(claim);
    // The user-takeover claim must clear the evacuation marker atomically
    // and acquire exactly the fresh lease token the claim returned — the
    // redaction below asserts that exact match inline rather than erasing
    // it, since `restore_lease_token` is otherwise a run-varying UUID.
    insta::assert_yaml_snapshot!(
        sandbox_lease_row(&fixture.pool, user_sandbox_id).await?,
        {
            ".restore_lease_token" => insta::dynamic_redaction(move |value, _path| {
                assert_eq!(
                    value.as_str(),
                    Some(user_token.to_string().as_str()),
                    "user-takeover claim must acquire the fresh lease token"
                );
                "[lease_token]"
            }),
        }
    );
    Ok(())
}

async fn user_restore_redrives_a_markerless_restoring_row_without_a_lease(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange: a markerless `restoring` row with no restore lease at all and
    // no active execution. No writer is known to leave this row: every claim
    // to `restoring` either writes a lease (the user and Direct claims) or
    // keeps the evacuation marker (the evacuation claim), and the release
    // expires a lease rather than clearing it. The user claim still accepts
    // it (`restore_lease_expires_at IS NULL` in `claim_user_restore`'s
    // `restoring` arm, `sandbox/store/src/restore_lease.rs:154`), and this is
    // the only test that reaches that arm. The lease pair CHECK clears the
    // token with the expiry.
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    let cleared = sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NULL,
                restore_lease_token = NULL
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?
    .rows_affected();
    if cleared != 1 {
        return Err("the sandboxes row is missing".into());
    }

    // Act.
    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;

    // Assert.
    user_redrive_restore_token(claim);
    Ok(())
}

async fn user_restore_lease_blocks_concurrent_redrive_until_expiry(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;

    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let first_token = user_fresh_restore_token(claim);

    let err = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await
        .expect_err("concurrent user restore must not re-drive a live lease");
    assert!(
        matches!(err, SubstrateError::RestoreInFlight { .. }),
        "active restore lease should surface as retryable in-flight work, not a conflict"
    );
    // A denied redrive must not steal the active lease: lifecycle stays
    // `restoring` and the token is exactly the still-live first claim's.
    insta::assert_yaml_snapshot!(
        sandbox_lease_row(&fixture.pool, sandbox_id).await?,
        {
            ".restore_lease_token" => insta::dynamic_redaction(move |value, _path| {
                assert_eq!(
                    value.as_str(),
                    Some(first_token.to_string().as_str()),
                    "denied redrive must not steal the active lease"
                );
                "[lease_token]"
            }),
        }
    );

    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let second_token = user_redrive_restore_token(claim);
    assert_ne!(first_token, second_token);

    // The restore's pod comes up routable and the owner of the second claim
    // completes the restore.
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some("restore-pod-uid"),
            Some("10.90.0.11"),
            None,
        )
        .await?;
    if !fixture
        .store
        .complete_owned_user_restore(sandbox_id, second_token)
        .await?
    {
        return Err("the owned restore completion matched nothing".into());
    }
    let lease_token: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        lease_token, None,
        "successful restore finalization must clear the user restore lease"
    );
    Ok(())
}

async fn expired_restore_lease_with_live_execution_stays_in_flight(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;
    let first_claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let first_token = user_fresh_restore_token(first_claim);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;
    k8s_executions::claim::insert_creating_claim(
        &fixture.pool,
        sandbox_id,
        1,
        &format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple()),
        "space",
    )
    .await?
    .ok_or("the creating claim was not inserted")?;

    // Act.
    let error = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await
        .expect_err("a live execution must keep an expired restore lease in flight");

    // Assert.
    let SubstrateError::RestoreInFlight {
        lease_remaining: Some(lease_remaining),
        ..
    } = error
    else {
        panic!("expected RestoreInFlight with execution-derived retry hint")
    };
    assert!(lease_remaining > Duration::from_secs(150));
    assert!(matches!(
        fixture.store.observe_user_restore(sandbox_id).await?,
        UserRestoreObservation::InFlight { .. }
    ));
    let token: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(token, Some(first_token));
    Ok(())
}

async fn clean_redrive_failure_releases_restore_lease_for_immediate_retry(
    fixture: &PostgresStore,
) -> TestResult {
    use super::super::execution::{
        restore_failure_should_revert_to_suspended, wake_failure_should_revert_to_suspended,
    };
    use super::super::pod_ops::WakeDispatchStatus;

    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;

    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    user_fresh_restore_token(claim);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;

    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let redrive_token = user_redrive_restore_token(claim);
    let clean_err = SubstrateError::Conflict {
        message: "wake failed before live work landed".to_string(),
    };
    assert!(!restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&clean_err),
        WakeDispatchStatus::NotDispatched,
    ));
    assert!(wake_failure_should_revert_to_suspended(
        Some(&clean_err),
        WakeDispatchStatus::NotDispatched,
    ));
    fixture
        .store
        .release_user_restore_lease(sandbox_id, redrive_token)
        .await?;
    let (lease_token, lease_expiry): (Option<Uuid>, Option<time::OffsetDateTime>) =
        sqlx::query_as(sql!(
            "SELECT restore_lease_token, restore_lease_expires_at
               FROM sandboxes
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        lease_token,
        Some(redrive_token),
        "clean redrive failure expires the owner pair without reverting"
    );
    let lease_expiry = lease_expiry.expect("release retains the restore-attempt clock");
    let now = time::OffsetDateTime::now_utc();
    assert!(lease_expiry <= now + time::Duration::seconds(1));
    assert!(
        lease_expiry >= now - time::Duration::seconds(10),
        "release starts the sweeper quiet window at the last restore activity"
    );

    let claim = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let retry_token = user_redrive_restore_token(claim);
    assert_ne!(redrive_token, retry_token);

    fixture
        .store
        .release_user_restore_lease(sandbox_id, redrive_token)
        .await?;
    let lease_token: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        lease_token,
        Some(retry_token),
        "late cleanup from an old attempt must not clear a newer retry's lease"
    );

    Ok(())
}

/// A stale clean-failure rollback (delayed past the lease TTL, carrying an
/// OLD token) must not flip a row that a retry has already re-claimed with a
/// NEW token back to `suspended` — that would orphan the newer live restore.
/// The token-guarded `revert_restore_claim_to_suspended` is a CAS on the
/// claim's token; `None` (the tokenless evacuation claim) is unguarded.
async fn stale_restore_rollback_is_guarded_by_lease_token(fixture: &PostgresStore) -> TestResult {
    let id = SandboxId::new();
    seed_sandbox(&fixture.pool, id, SandboxLifecycle::Restoring).await?;
    // A retry has taken over: the row holds a NEW live lease token.
    let new_token = Uuid::now_v7();
    pplx_space_sandbox_store::restore_lease::claim_markerless_restoring_lease(
        &fixture.pool,
        id,
        120,
        new_token,
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
    )
    .await?
    .ok_or("the retry's restore lease claim matched nothing")?;

    // A stale rollback from the earlier attempt (its OLD token) must no-op.
    let old_token = Uuid::now_v7();
    fixture
        .store
        .revert_restore_claim_to_suspended(
            id,
            Some(old_token),
            None,
            crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
        )
        .await?;
    // A stale-token rollback must not flip the newer retry to `suspended`
    // nor clear its lease — the redaction asserts the token is exactly the
    // newer retry's, since it is otherwise a run-varying UUID.
    insta::assert_yaml_snapshot!(
        sandbox_lease_row(&fixture.pool, id).await?,
        {
            ".restore_lease_token" => insta::dynamic_redaction(move |value, _path| {
                assert_eq!(
                    value.as_str(),
                    Some(new_token.to_string().as_str()),
                    "a stale-token rollback must not clear the newer retry's lease"
                );
                "[lease_token]"
            }),
        }
    );

    // The rollback whose token matches the current holder DOES revert (and
    // the clear-trigger drops the lease as the row leaves `restoring`).
    fixture
        .store
        .revert_restore_claim_to_suspended(
            id,
            Some(new_token),
            None,
            crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
        )
        .await?;
    // A matching-token rollback reverts, and leaving `restoring` clears the
    // lease (no run-varying value survives here, so a plain snapshot pins
    // both facts).
    insta::assert_yaml_snapshot!(sandbox_lease_row(&fixture.pool, id).await?);

    Ok(())
}

async fn restore_rollback_requires_fresh_claim_and_clean_failure(
    fixture: &PostgresStore,
) -> TestResult {
    use super::super::execution::restore_failure_should_revert_to_suspended;
    use super::super::pod_ops::WakeDispatchStatus;

    let clean_err = SubstrateError::Conflict {
        message: "wake failed before live work landed".to_string(),
    };
    let timeout_err = SubstrateError::Timeout {
        message: "wake budget elapsed".to_string(),
        phase: None,
    };

    let fresh_clean_id = SandboxId::new();
    seed_sandbox(&fixture.pool, fresh_clean_id, SandboxLifecycle::Suspended).await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(fresh_clean_id, false)
        .await?;
    user_fresh_restore_token(claim);
    assert!(restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&clean_err),
        WakeDispatchStatus::NotDispatched,
    ));
    if restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&clean_err),
        WakeDispatchStatus::NotDispatched,
    ) {
        fixture
            .store
            .revert_restore_claim_to_suspended(
                fresh_clean_id,
                None,
                None,
                crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
            )
            .await?;
    }
    let lifecycle: String = stored_lifecycle(&fixture.pool, fresh_clean_id).await?;
    assert_eq!(
        lifecycle, "suspended",
        "fresh suspended claim should revert on clean restore failure"
    );
    let lease_token: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(fresh_clean_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        lease_token, None,
        "fresh clean rollback should clear the restore lease"
    );

    let fresh_dispatched_id = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        fresh_dispatched_id,
        SandboxLifecycle::Suspended,
    )
    .await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(fresh_dispatched_id, false)
        .await?;
    user_fresh_restore_token(claim);
    assert!(
        !restore_failure_should_revert_to_suspended(
            Some(claim),
            Some(&clean_err),
            WakeDispatchStatus::MayHaveLanded,
        ),
        "post-dispatch publication/readiness failure must retain restoring"
    );
    let lifecycle: String = stored_lifecycle(&fixture.pool, fresh_dispatched_id).await?;
    assert_eq!(
        lifecycle, "restoring",
        "a dispatched Wake must stay visible to its retry and sweeper owners"
    );

    let redrove_clean_id = SandboxId::new();
    seed_sandbox(&fixture.pool, redrove_clean_id, SandboxLifecycle::Suspended).await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(redrove_clean_id, false)
        .await?;
    user_fresh_restore_token(claim);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(redrove_clean_id)
    .execute(&fixture.pool)
    .await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(redrove_clean_id, false)
        .await?;
    user_redrive_restore_token(claim);
    assert!(!restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&clean_err),
        WakeDispatchStatus::NotDispatched,
    ));
    if restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&clean_err),
        WakeDispatchStatus::NotDispatched,
    ) {
        fixture
            .store
            .revert_restore_claim_to_suspended(
                redrove_clean_id,
                None,
                None,
                crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
            )
            .await?;
    }
    let lifecycle: String = stored_lifecycle(&fixture.pool, redrove_clean_id).await?;
    assert_eq!(
        lifecycle, "restoring",
        "redriven restore should stay restoring after clean failure"
    );

    let fresh_timeout_id = SandboxId::new();
    seed_sandbox(&fixture.pool, fresh_timeout_id, SandboxLifecycle::Suspended).await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(fresh_timeout_id, false)
        .await?;
    user_fresh_restore_token(claim);
    assert!(!restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&timeout_err),
        WakeDispatchStatus::NotDispatched,
    ));
    if restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&timeout_err),
        WakeDispatchStatus::NotDispatched,
    ) {
        fixture
            .store
            .revert_restore_claim_to_suspended(
                fresh_timeout_id,
                None,
                None,
                crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
            )
            .await?;
    }
    let lifecycle: String = stored_lifecycle(&fixture.pool, fresh_timeout_id).await?;
    assert_eq!(
        lifecycle, "restoring",
        "timeout should not revert a fresh restore claim"
    );

    let redrove_timeout_id = SandboxId::new();
    seed_sandbox(
        &fixture.pool,
        redrove_timeout_id,
        SandboxLifecycle::Suspended,
    )
    .await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(redrove_timeout_id, false)
        .await?;
    user_fresh_restore_token(claim);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(redrove_timeout_id)
    .execute(&fixture.pool)
    .await?;
    let claim = fixture
        .store
        .begin_restore_lifecycle(redrove_timeout_id, false)
        .await?;
    user_redrive_restore_token(claim);
    assert!(!restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&timeout_err),
        WakeDispatchStatus::NotDispatched,
    ));
    if restore_failure_should_revert_to_suspended(
        Some(claim),
        Some(&timeout_err),
        WakeDispatchStatus::NotDispatched,
    ) {
        fixture
            .store
            .revert_restore_claim_to_suspended(
                redrove_timeout_id,
                None,
                None,
                crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
            )
            .await?;
    }
    let lifecycle: String = stored_lifecycle(&fixture.pool, redrove_timeout_id).await?;
    assert_eq!(
        lifecycle, "restoring",
        "timeout should not revert a redriven restore claim"
    );

    Ok(())
}

/// A wake/access that re-drives an already-`restoring` row through
/// `prepare_wake_sandbox` must preserve the lifecycle timestamp that bounds
/// the original restore source. The renewed restore lease, not a widened
/// source window, protects a markerless active re-drive from recovery.
async fn prepare_wake_preserves_restore_source_boundary(fixture: &PostgresStore) -> TestResult {
    let source_boundary = |id: SandboxId| async move {
        sqlx::query_scalar::<_, OffsetDateTime>(sql!(
            "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(&fixture.pool)
        .await
    };

    // Markerless restoring (a timed-out user restore being re-driven): the
    // wake/access redrive renews its lease without moving the source window.
    let markerless = SandboxId::new();
    seed_sandbox(&fixture.pool, markerless, SandboxLifecycle::Restoring).await?;
    age_lifecycle_changed_at(&fixture.pool, markerless).await?;
    let markerless_boundary = source_boundary(markerless).await?;
    let sandbox = fixture.store.require_sandbox(markerless).await?;
    let prepared = fixture
        .store
        .prepare_wake_sandbox(&sandbox, markerless, None)
        .await?;
    assert!(
        !prepared.restore_started,
        "an already-restoring row does not make a suspended-to-restoring claim"
    );
    let redrive_token = user_redrive_restore_token(
        prepared
            .restore_claim
            .expect("markerless restoring wake should claim the restore lease"),
    );
    assert_eq!(
        source_boundary(markerless).await?,
        markerless_boundary,
        "markerless restoring redrive must preserve the restore source boundary"
    );
    let lease_token: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(markerless)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(lease_token, Some(redrive_token));

    let active = SandboxId::new();
    let active_token = Uuid::now_v7();
    seed_sandbox(&fixture.pool, active, SandboxLifecycle::Restoring).await?;
    pplx_space_sandbox_store::restore_lease::claim_markerless_restoring_lease(
        &fixture.pool,
        active,
        60,
        active_token,
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
    )
    .await?
    .ok_or("the active restore lease claim matched nothing")?;
    let sandbox = fixture.store.require_sandbox(active).await?;
    let err = match fixture
        .store
        .prepare_wake_sandbox(&sandbox, active, None)
        .await
    {
        Ok(_) => panic!("wake redrive must wait for the active restore lease"),
        Err(err) => err,
    };
    assert!(matches!(err, SubstrateError::RestoreInFlight { .. }));

    // Marker-set restoring (an evacuation restore the drain owns) preserves
    // the same boundary without taking a user restore lease.
    let marked = SandboxId::new();
    seed_evacuated_suspended(fixture, marked).await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        &fixture.pool,
        marked,
        60,
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        None,
    )
    .await?
    .ok_or("the evacuation restore claim matched nothing")?;
    age_lifecycle_changed_at(&fixture.pool, marked).await?;
    let marked_boundary = source_boundary(marked).await?;
    let sandbox = fixture.store.require_sandbox(marked).await?;
    let prepared = fixture
        .store
        .prepare_wake_sandbox(&sandbox, marked, None)
        .await?;
    assert_eq!(prepared.restore_claim, None);
    assert_eq!(
        source_boundary(marked).await?,
        marked_boundary,
        "marker-set evacuation restoring boundary must be left alone"
    );

    // A stopped re-placement the drain claimed: a user wake has no plan to
    // follow and is told to retry, while the drain's own preclaimed wake of
    // the same row goes through.
    let re_placing = SandboxId::new();
    seed_stopped_re_placement(fixture, re_placing).await?;
    let sandbox = fixture.store.require_sandbox(re_placing).await?;
    let err = match fixture
        .store
        .prepare_wake_sandbox(&sandbox, re_placing, None)
        .await
    {
        Ok(prepared) => panic!(
            "a user wake must not drive a stopped re-placement, got claim {:?}",
            prepared.restore_claim
        ),
        Err(err) => err,
    };
    assert!(
        matches!(err, SubstrateError::Timeout { phase: None, .. }),
        "the refusal must be the retryable 503, got {err:?}"
    );
    // The drain's evacuation claim of an already-`restoring` row.
    let drain_redrive = RestoreClaim::RedroveRestoring {
        restore_lease_token: None,
    };
    let prepared = fixture
        .store
        .prepare_wake_sandbox(&sandbox, re_placing, Some(drain_redrive))
        .await?;
    assert_eq!(prepared.restore_claim, Some(drain_redrive));

    Ok(())
}

async fn prepare_wake_sandbox_restores_suspended_lifecycle(fixture: &PostgresStore) -> TestResult {
    let suspended_id = SandboxId::new();
    seed_sandbox(&fixture.pool, suspended_id, SandboxLifecycle::Suspended).await?;

    let suspended = fixture.store.require_sandbox(suspended_id).await?;
    let prepared = fixture
        .store
        .prepare_wake_sandbox(&suspended, suspended_id, None)
        .await?;

    assert!(prepared.restore_started);
    let restore_token = user_fresh_restore_token(
        prepared
            .restore_claim
            .expect("suspended wake should claim restore"),
    );
    assert_eq!(prepared.sandbox.lifecycle, "restoring");
    // The persisted row must carry exactly the claim's fresh lease token.
    insta::assert_yaml_snapshot!(
        sandbox_lease_row(&fixture.pool, suspended_id).await?,
        {
            ".restore_lease_token" => insta::dynamic_redaction(move |value, _path| {
                assert_eq!(
                    value.as_str(),
                    Some(restore_token.to_string().as_str()),
                    "suspended wake must persist the claim's fresh lease token"
                );
                "[lease_token]"
            }),
        }
    );

    let started_id = SandboxId::new();
    seed_sandbox(&fixture.pool, started_id, SandboxLifecycle::Started).await?;

    let started = fixture.store.require_sandbox(started_id).await?;
    let prepared = fixture
        .store
        .prepare_wake_sandbox(&started, started_id, None)
        .await?;

    assert!(!prepared.restore_started);
    assert_eq!(prepared.restore_claim, None);
    assert_eq!(prepared.sandbox.lifecycle, "started");
    let lifecycle: String = stored_lifecycle(&fixture.pool, started_id).await?;
    assert_eq!(lifecycle, "started");
    Ok(())
}

async fn restored_generation_accepts_late_pod_metadata(fixture: &PostgresStore) -> TestResult {
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;

    let first = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    finish_suspended_execution_for_test(fixture, sandbox_id).await?;
    fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let restored = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;

    assert_eq!(first.generation, 1);
    assert_eq!(restored.generation, 2);

    let before = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("restored execution should be active");
    assert_eq!(before.generation, restored.generation);
    assert_eq!(before.pod_name, restored.pod_name);
    assert_eq!(before.pod_ip, None);

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            restored.generation,
            Some("restore-pod-uid"),
            Some("100.64.101.240"),
            None,
        )
        .await?;

    let after = fixture
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("restored execution should remain active");
    assert_eq!(after.generation, restored.generation);
    assert_eq!(after.pod_ip.as_deref(), Some("100.64.101.240"));

    let active = stored_active_execution(&fixture.pool, sandbox_id).await?;
    assert_eq!(active.state, "running");
    assert_eq!(
        execution_by_generation_row(&fixture.pool, sandbox_id, restored.generation)
            .await?
            .pod_uid
            .as_deref(),
        Some("restore-pod-uid")
    );
    assert_eq!(active.pod_ip.as_deref(), Some("100.64.101.240"));

    Ok(())
}

/// Kube inventory callers pass typed roles; the DB stores the canonical label.
///
/// Every caller derives the node id from `(node name, role)`, so one
/// Kubernetes Node serving every role is one row per role, each carrying its
/// own role and the same Kubernetes name.
async fn persist_k8s_node_inventory_stores_canonical_role(fixture: &PostgresStore) -> TestResult {
    let node_name = format!("space-test-node-role-{}", Uuid::now_v7().simple());
    let roles = [NodeRole::Worker, NodeRole::Builder, NodeRole::Cluster];
    for role in roles {
        // Adding a role fails this match until `roles` lists it.
        match role {
            NodeRole::Worker | NodeRole::Builder | NodeRole::Cluster => {}
        }
        fixture
            .store
            .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                node_name: &node_name,
                node_uid: "uid-A",
                node_id: space_k8s_node_id(&node_name, role.as_str()),
                role,
                address: Some("10.0.0.12"),
                state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
                instance_id: None,
            })
            .await?;
    }

    // Every Kubernetes registration, deleted ones included, under the name.
    let rows = inventory::list_kubernetes_nodes(&fixture.pool, None, true, "", "")
        .await?
        .into_iter()
        .filter(|node| node.name.as_deref() == Some(node_name.as_str()))
        .map(|node| -> TestResult<(NodeId, String, String)> {
            Ok((
                NodeId::from_uuid(Uuid::parse_str(&node.id)?),
                node.role,
                node.name.unwrap_or_default(),
            ))
        })
        .collect::<TestResult<Vec<_>>>()?;
    let mut expected = roles
        .map(|role| {
            (
                space_k8s_node_id(&node_name, role.as_str()),
                role.as_str().to_string(),
                node_name.clone(),
            )
        })
        .to_vec();
    expected.sort_by(|left, right| left.1.cmp(&right.1));
    assert_eq!(rows, expected);

    Ok(())
}

/// Every `NodeDrainPhase`, plus no phase: `nodes_drain_phase_check` also
/// admits NULL, and an `:undrain` whose uncordon fails leaves a node with no
/// phase and only a `drain_last_error`.
fn every_drain_phase() -> [NodeDrainPhase; 3] {
    let all = [
        NodeDrainPhase::Draining,
        NodeDrainPhase::Drained,
        NodeDrainPhase::Terminating,
    ];
    for phase in all {
        // Adding a phase fails this match until `all` lists it.
        match phase {
            NodeDrainPhase::Draining | NodeDrainPhase::Drained | NodeDrainPhase::Terminating => {}
        }
    }
    all
}

/// The drain columns a same-name Kubernetes Node UID change clears.
#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
struct NodeDrainColumns {
    drain_phase: Option<String>,
    drain_mode: Option<String>,
    drain_started_at: Option<OffsetDateTime>,
    drain_last_error: Option<String>,
}

impl NodeDrainColumns {
    const CLEARED: Self = Self {
        drain_phase: None,
        drain_mode: None,
        drain_started_at: None,
        drain_last_error: None,
    };
}

/// Puts `node_id` in a drain state and returns what was stored: mid-drain in
/// `phase` with every drain column set, or, with no phase, only a
/// `drain_last_error`, the state an `:undrain` whose uncordon failed leaves.
async fn set_drain_state(
    pool: &PgPool,
    node_id: NodeId,
    phase: Option<NodeDrainPhase>,
) -> TestResult<NodeDrainColumns> {
    let Some(phase) = phase else {
        if !drain_write::set_drain_last_error(pool, node_id, "uncordon failed after undrain")
            .await?
        {
            return Err("the nodes row is missing".into());
        }
        let stored = node_drain_columns(pool, node_id).await?;
        assert_eq!(
            stored,
            NodeDrainColumns {
                drain_last_error: Some("uncordon failed after undrain".to_owned()),
                ..NodeDrainColumns::CLEARED
            },
            "only drain_last_error must be set before the upsert"
        );
        return Ok(stored);
    };
    let update = drain_write::DrainColumnsUpdate {
        phase: Some(phase.as_str()),
        set_started_at: true,
        clear_started_at: false,
        terminate_decrement_capacity: None,
        drain_mode: Some(pplx_space_node_model::NodeDrainMode::Gentle),
    };
    if !drain_write::update_drain_columns(pool, node_id, update).await?
        || !drain_write::set_drain_last_error(pool, node_id, "pre-existing operator note").await?
    {
        return Err("the nodes row is missing".into());
    }
    let drain_started_at = aged_clock()?;
    age_drain_started_at(pool, node_id, drain_started_at).await?;
    let stored = node_drain_columns(pool, node_id).await?;
    assert_eq!(
        (
            stored.drain_phase.as_deref(),
            stored.drain_mode.as_deref(),
            stored.drain_started_at,
            stored.drain_last_error.as_deref(),
        ),
        (
            Some(phase.as_str()),
            Some(NODE_DRAIN_MODE_GENTLE),
            Some(drain_started_at),
            Some("pre-existing operator note"),
        ),
        "every drain column must hold its seeded value before the upsert"
    );
    Ok(stored)
}

/// Age the node's `drain_started_at` to `at`, as it reads once the drain has
/// been running that long; the drain reconciler compares it with its
/// timeouts.
async fn age_drain_started_at(pool: &PgPool, node_id: NodeId, at: OffsetDateTime) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE nodes SET drain_started_at = $2 WHERE id = $1 AND drain_started_at IS NOT NULL"
    ))
    .bind(node_id)
    .bind(at)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the node has no drain in progress".into());
    }
    Ok(())
}

async fn node_drain_columns(pool: &PgPool, node_id: NodeId) -> TestResult<NodeDrainColumns> {
    let node = stored_node(pool, node_id).await?;
    Ok(NodeDrainColumns {
        drain_phase: node.drain_phase,
        drain_mode: node.drain_mode,
        drain_started_at: node.drain_started_at,
        drain_last_error: node.drain_last_error,
    })
}

async fn stored_k8s_node_uid(pool: &PgPool, node_id: NodeId) -> TestResult<Option<String>> {
    Ok(lookup::k8s_node_identity(pool, node_id)
        .await?
        .ok_or("the node_k8s row is missing")?
        .k8s_node_uid)
}

/// The node's `node_k8s.updated_at`, from the Kubernetes node inventory.
async fn node_k8s_updated_at(pool: &PgPool, node_id: NodeId) -> TestResult<OffsetDateTime> {
    let node_id = node_id.as_uuid().to_string();
    Ok(inventory::list_kubernetes_nodes(pool, None, true, "", "")
        .await?
        .into_iter()
        .find(|node| node.id == node_id)
        .ok_or("the node is missing from the Kubernetes node inventory")?
        .updated_at)
}

/// Age the node's `node_k8s.updated_at` to `at`, as it reads once time has
/// passed since its registration last changed.
async fn age_node_k8s_updated_at(pool: &PgPool, node_id: NodeId, at: OffsetDateTime) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE node_k8s SET updated_at = $2 WHERE node_id = $1"
    ))
    .bind(node_id)
    .bind(at)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the node_k8s row is missing".into());
    }
    Ok(())
}

/// When the inventory reflector observes a same-name kube Node with
/// a different UID, the existing `node_k8s` row's UID is
/// overwritten by the upsert. That UID was the only signal the
/// drain reconciler had to detect a replacement node — without
/// clearing `drain_phase` atomically, the reconciler would resolve
/// the providerID of the REPLACEMENT instance and call ASG
/// terminate on it while the operator's `:terminate` was issued
/// against the original. Solution B: the inventory upsert clears
/// drain state when the UID changes; in-progress drains are
/// abandoned (visible in tracing) and the operator can re-drain.
///
/// Swept over every drain phase and no phase. A control node in the same
/// drain state, whose UID does not change, keeps all of it, and its
/// `node_k8s.updated_at` does not move.
async fn upsert_clears_drain_state_when_k8s_node_uid_changes(
    fixture: &PostgresStore,
) -> TestResult {
    for phase in every_drain_phase().map(Some).into_iter().chain([None]) {
        let node_id = NodeId::new();
        let node_name = format!("space-test-node-{}", node_id.as_uuid().simple());
        let control_id = NodeId::new();
        let control_name = format!("space-test-control-{}", control_id.as_uuid().simple());
        for (id, name, uid) in [
            (node_id, node_name.as_str(), "uid-A"),
            (control_id, control_name.as_str(), "uid-control"),
        ] {
            fixture
                .store
                .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                    node_name: name,
                    node_uid: uid,
                    node_id: id,
                    role: NodeRole::Worker,
                    address: Some("10.0.0.1"),
                    state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
                    instance_id: None,
                })
                .await?;
        }
        set_drain_state(&fixture.pool, node_id, phase).await?;
        let control_drain = set_drain_state(&fixture.pool, control_id, phase).await?;
        // Time passes since both registrations last changed: absence
        // demotion compares this clock with its grace, so the replacement
        // must not refresh the control's however old it is.
        let registered_at = aged_clock()?;
        for id in [node_id, control_id] {
            age_node_k8s_updated_at(&fixture.pool, id, registered_at).await?;
        }

        // The replacement node arrives: same name, new UID. This call
        // is the inventory reflector's normal upsert path.
        let changed = fixture
            .store
            .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                node_name: &node_name,
                node_uid: "uid-B",
                node_id,
                role: NodeRole::Worker,
                address: Some("10.0.0.1"),
                state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
                instance_id: None,
            })
            .await?;
        assert!(changed, "{phase:?}: a UID replacement must report changed");

        let stored_uid = stored_k8s_node_uid(&fixture.pool, node_id).await?;
        assert_eq!(stored_uid.as_deref(), Some("uid-B"), "{phase:?}");

        // Drain state must be cleared atomically with the UID change — *all*
        // of it. A `drain_mode` outliving its phase makes the admin API and
        // CLI report a node as draining gently when it is not draining at all.
        assert_eq!(
            node_drain_columns(&fixture.pool, node_id).await?,
            NodeDrainColumns::CLEARED,
            "{phase:?}: every drain column must be NULL after same-name UID replacement"
        );
        assert_eq!(
            node_drain_columns(&fixture.pool, control_id).await?,
            control_drain,
            "{phase:?}: another node's drain state must survive"
        );

        let updated_at = |id: NodeId| node_k8s_updated_at(&fixture.pool, id);
        assert!(
            updated_at(node_id).await? > registered_at,
            "{phase:?}: the replaced node's node_k8s.updated_at must move"
        );
        assert_eq!(
            updated_at(control_id).await?,
            registered_at,
            "{phase:?}: the control's node_k8s.updated_at must not move"
        );
    }
    Ok(())
}

/// Idempotency sanity check: an inventory upsert that observes the
/// SAME UID (the steady-state case, fired many times per minute)
/// must NOT clear drain state, and reports no change. Without this
/// guarantee a drain would be reset by every reflector tick.
async fn upsert_preserves_drain_state_when_k8s_node_uid_unchanged(
    fixture: &PostgresStore,
) -> TestResult {
    for phase in every_drain_phase().map(Some).into_iter().chain([None]) {
        let node_id = NodeId::new();
        let node_name = format!("space-test-node-{}", node_id.as_uuid().simple());

        fixture
            .store
            .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                node_name: &node_name,
                node_uid: "uid-A",
                node_id,
                role: NodeRole::Worker,
                address: Some("10.0.0.2"),
                state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
                instance_id: None,
            })
            .await?;
        let drain = set_drain_state(&fixture.pool, node_id, phase).await?;

        // Re-observation with the same UID (every reflector tick).
        let changed = fixture
            .store
            .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                node_name: &node_name,
                node_uid: "uid-A",
                node_id,
                role: NodeRole::Worker,
                address: Some("10.0.0.2"),
                state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
                instance_id: None,
            })
            .await?;
        assert!(
            !changed,
            "{phase:?}: an unchanged re-observation reports no change"
        );
        assert_eq!(
            node_drain_columns(&fixture.pool, node_id).await?,
            drain,
            "{phase:?}: a same-UID upsert must not touch drain state"
        );
    }

    // Partial drain state: the sweep above sets every drain column, so a
    // terminating node with only its phase and start time set is seeded here.
    let node_id = NodeId::new();
    let node_name = format!("space-test-node-{}", node_id.as_uuid().simple());
    let register = || {
        fixture.store.persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-A",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.2"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
    };
    register().await?;
    let update = drain_write::DrainColumnsUpdate {
        phase: Some(NodeDrainPhase::Terminating.as_str()),
        set_started_at: true,
        clear_started_at: false,
        terminate_decrement_capacity: None,
        drain_mode: None,
    };
    if !drain_write::update_drain_columns(&fixture.pool, node_id, update).await? {
        return Err("the nodes row is missing".into());
    }
    let drain_started_at = aged_clock()?;
    age_drain_started_at(&fixture.pool, node_id, drain_started_at).await?;
    let seeded = node_drain_columns(&fixture.pool, node_id).await?;
    assert!(
        seeded.drain_phase.as_deref() == Some(NodeDrainPhase::Terminating.as_str())
            && seeded.drain_started_at == Some(drain_started_at)
            && seeded.drain_mode.is_none()
            && seeded.drain_last_error.is_none(),
        "only drain_phase and drain_started_at must be set before the upsert: {seeded:?}"
    );

    assert!(
        !register().await?,
        "partial drain state: an unchanged re-observation reports no change"
    );
    assert_eq!(
        node_drain_columns(&fixture.pool, node_id).await?,
        seeded,
        "partial drain state: a same-UID upsert must not touch drain state"
    );
    Ok(())
}

async fn persist_k8s_node_inventory_repairs_missing_and_stale_address(
    fixture: &PostgresStore,
) -> TestResult {
    let node_id = NodeId::new();
    let node_name = format!("space-test-address-repair-{}", node_id.as_uuid().simple());

    let changed = fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-A",
            node_id,
            role: NodeRole::Worker,
            address: None,
            state: NodeStateWrite::Manage(NodeLifecycleState::Registered),
            instance_id: None,
        })
        .await?;
    assert!(changed, "initial inventory insert must report changed");

    let address = stored_node(&fixture.pool, node_id)
        .await?
        .address
        .map(|address| address.to_string());
    assert_eq!(address, None);

    let changed = fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-A",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.33"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
        .await?;
    assert!(changed, "address and state backfill must report changed");

    let node = stored_node(&fixture.pool, node_id).await?;
    let (address, state) = (node.address.map(|address| address.to_string()), node.state);
    assert_eq!(address.as_deref(), Some("10.0.0.33"));
    assert_eq!(state.as_deref(), Some("ready"));

    // Time passes since the registration last changed: absence demotion
    // compares this clock with its grace, so an unchanged replay must not
    // refresh it however old it is.
    let stable_updated_at = aged_clock()?;
    age_node_k8s_updated_at(&fixture.pool, node_id, stable_updated_at).await?;

    let changed = fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-A",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.33"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
        .await?;
    assert!(
        !changed,
        "unchanged inventory tick must report no DB changes"
    );

    let updated_at = node_k8s_updated_at(&fixture.pool, node_id).await?;
    assert_eq!(
        updated_at, stable_updated_at,
        "unchanged inventory ticks must not churn node_k8s rows"
    );

    let changed = fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "uid-A",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.44"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
        .await?;
    assert!(changed, "stale address repair must report changed");

    let address = stored_node(&fixture.pool, node_id)
        .await?
        .address
        .map(|address| address.to_string());
    assert_eq!(address.as_deref(), Some("10.0.0.44"));
    Ok(())
}

/// AZRebalance variant of the admin-row reuse bug.
///
/// The SPACE node id is derived from `(k8s_node_name, role)`, so when
/// AZRebalance launches a fresh EC2 with a recycled private IP, the
/// resulting kube Node carries the same name but a new UID. The
/// inventory reflector calls `persist_k8s_node_inventory` against the
/// existing `nodes` row. Without the UID-change clearing in the
/// upsert, the fresh instance would inherit the previous instance's
/// drain state — `drain_phase` set, `drain_started_at` from the
/// already-terminated EC2 — so the operator sees a "draining" node
/// that has none of the original sandboxes and the drain reconciler
/// would try to converge it against the replacement EC2. This test
/// pins the partial-fix #1 contract: the reused row reflects the new
/// instance's identity and no longer carries the prior counter set.
async fn azrebalance_variant_uid_change_does_not_leak_stale_drain_state_or_drain_started_at(
    fixture: &PostgresStore,
) -> TestResult {
    let node_id = NodeId::new();
    let node_name = format!("space-test-azrebalance-{}", node_id.as_uuid().simple());

    fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "instance-A-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.20"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
        .await?;
    start_draining(&fixture.pool, node_id).await?;
    if !drain_write::set_drain_last_error(&fixture.pool, node_id, "pre-replacement note").await? {
        return Err("the nodes row is missing".into());
    }

    fixture
        .store
        .persist_k8s_node_inventory(K8sNodeRoleUpsert {
            node_name: &node_name,
            node_uid: "instance-B-uid",
            node_id,
            role: NodeRole::Worker,
            address: Some("10.0.0.20"),
            state: NodeStateWrite::Manage(NodeLifecycleState::Ready),
            instance_id: None,
        })
        .await?;

    let stored_uid = stored_k8s_node_uid(&fixture.pool, node_id).await?;
    assert_eq!(stored_uid.as_deref(), Some("instance-B-uid"));

    let node = stored_node(&fixture.pool, node_id).await?;
    let (phase, started_at, last_error) = (
        node.drain_phase,
        node.drain_started_at,
        node.drain_last_error,
    );
    assert!(
        phase.is_none(),
        "drain_phase must reset to NULL; got {phase:?}"
    );
    assert!(
        started_at.is_none(),
        "drain_started_at must reset to NULL; got {started_at:?}"
    );
    assert!(
        last_error.is_none(),
        "drain_last_error must reset to NULL; got {last_error:?}"
    );
    Ok(())
}

/// `kube_node_sync`, the admin inventory listing, and the late-pod-placement
/// path all reach the upsert and would otherwise re-create the row under the
/// same deterministic id.
/// Asserts that each refuses when a tombstone exists and writes nothing.
async fn node_registration_refuses_when_tombstoned(fixture: &PostgresStore) -> TestResult {
    for caller in RegistrationCaller::ALL {
        let node_id = NodeId::new();
        let node_name = format!(
            "space-test-refused-inventory-{}",
            node_id.as_uuid().simple()
        );
        let mut tx = fixture.pool.begin().await?;
        tombstone::record_admin_terminate_tombstone(
            &mut *tx,
            node_id,
            &node_name,
            NodeRole::Worker.as_str(),
        )
        .await?;
        tx.commit().await?;
        let sandbox_id = insert_placeable_sandbox(fixture).await?;

        let result = caller
            .register(&fixture.store, sandbox_id, &node_name, node_id)
            .await;
        assert!(
            matches!(result, Err(SubstrateError::NodeTombstoned { .. })),
            "{caller:?} must refuse a tombstoned node: {result:?}"
        );
        if let Err(err) = &result {
            assert!(
                err.to_string().contains("tombstoned"),
                "{caller:?}: the error must mention the tombstone: {err}"
            );
        }
        assert_eq!(
            registration_footprint(&fixture.pool, node_id, sandbox_id).await?,
            RegistrationFootprint::NONE,
            "{caller:?}: a tombstoned registration must write nothing"
        );
    }
    Ok(())
}

/// A store call whose `SELECT ... FOR UPDATE` guard loses the row lock must
/// tell the caller to retry, not that the operation failed.
///
/// A real `55P03` from a genuinely held row lock rather than an injected
/// SQLSTATE, so the whole path is under test: the pool's `lock_timeout`, the
/// `BEGIN`, the guard's own statement, and the mapping. An injected SQLSTATE
/// only ever exercises the last of those. The disposition asserted is the one
/// an operator sees — the `ControllerError` status and its attribution — not
/// the intermediate variant.
///
/// `claim_started_recovery` is the shape the whole file shares: `BEGIN`, lock
/// the `sandboxes` row, then mutate the execution rows. The production peer
/// that holds that row is another lifecycle transaction on the same sandbox —
/// a concurrent suspend, delete, or restore claim — which is why every guard
/// here takes the row before touching the execution rows at all.
#[tokio::test]
async fn a_contended_execution_guard_answers_retryable_not_failed() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&db.pool, sandbox_id, SandboxLifecycle::Started).await?;

    // A separate pool so `lock_timeout` is set at connect time and applies to
    // the store's statements only. Without a bound the guard below would block
    // until the blocker commits instead of aborting, which is the
    // pre-`lock_timeout` behavior this classification exists for.
    let store_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET lock_timeout = '150ms'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.database_url)
        .await?;
    let store = K8sStore::new(
        store_pool,
        "space".to_string(),
        crate::controllers::substrate::ActivationClientAttribution::Enabled,
    );
    let typed = sandbox_id;

    let mut blocker = db.pool.begin().await?;
    row_locks::lock_lifecycle(&mut *blocker, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;

    let error = store
        .claim_started_recovery(typed)
        .await
        .expect_err("the guard must abort rather than wait out the held row lock");
    assert!(
        matches!(error, SubstrateError::LockContention { .. }),
        "a held row lock must classify as contention, got {error:?}"
    );
    let surfaced: crate::controllers::ControllerError = error.into();
    assert_eq!(
        surfaced.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "a lost lock race must not be a 500"
    );
    assert!(
        surfaced.is_lock_contention(),
        "an unmarked 503 is re-labelled as a fleet condition by the surface translators"
    );

    // The identical call succeeds once the blocker releases, so the abort was
    // the bound firing rather than a missing precondition.
    blocker.rollback().await?;
    store
        .claim_started_recovery(typed)
        .await
        .expect("the same claim succeeds once the row lock is released");
    Ok(())
}

/// A contended post-wake update must NOT be retryable, even though every rule
/// in this PR says to classify a contended `UPDATE`.
///
/// It is the documented exception: by the time this statement runs the warm
/// slot is claimed, bound and prepared and the pod is running, and `create`
/// mints a fresh `SandboxId` per request with no idempotency key — so a 503
/// here has the caller claim a second slot and start a second sandbox while
/// the first stays `started` under an id they never see.
///
/// Asserted because nothing else protects it. The exception is carried by a
/// comment, and a comment is exactly what a later reader "fixes" when every
/// sibling statement around it is classified — this is the arm whose own
/// if/else twin was already documented and which got classified anyway.
#[tokio::test]
async fn a_contended_post_wake_update_is_not_retryable() -> TestResult {
    use crate::controllers::sandbox::update_and_fetch_post_wake_sandbox;

    let db = pg_test_db_with_max_connections(2).await?;
    let sandbox_id = SandboxId::new();
    // `paused`, the lifecycle the pooled claim inserts, so the update's guard
    // admits the row and the update waits on the held lock. A refused
    // lifecycle is skipped on its visible version without waiting, and the
    // update returns the CAS-miss 500 without ever reaching the lock.
    seed_sandbox(&db.pool, sandbox_id, SandboxLifecycle::Paused).await?;

    // A bounded pool so the held row lock aborts rather than blocking.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET lock_timeout = '150ms'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.database_url)
        .await?;

    let mut blocker = db.pool.begin().await?;
    row_locks::lock_lifecycle(&mut *blocker, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;

    let error = update_and_fetch_post_wake_sandbox(
        &pplx_space_postgres_pool::Db::from(bounded.clone()),
        sandbox_id,
        None,
    )
    .await
    .expect_err("the held row lock must abort the post-wake update");
    assert_eq!(
        error.status(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        "a retryable 503 here provisions a second sandbox: {error}"
    );
    assert!(
        !error.is_lock_contention(),
        "the contention marking would reach the surface as a retryable 503"
    );
    // The lock abort's own message, not the CAS miss's: the update reached
    // the held lock.
    assert!(
        error
            .to_string()
            .starts_with("pooled sandbox post-wake update failed"),
        "the update must reach the held row lock: {error}"
    );

    blocker.rollback().await?;
    Ok(())
}

/// A create and a wake that hit the identical lock race while recording where
/// their pod landed must get opposite answers.
///
/// The wake is told to retry: its retry re-drives the sandbox row it already
/// names, so it converges. The create is not: `create` mints a fresh
/// `SandboxId` and carries no idempotency key, so telling it to retry buys a
/// second sandbox and leaves this one's pod live under an id the caller never
/// learns. Same statement, same abort, opposite disposition — which is why the
/// disposition is the caller's parameter and not a property of the statement.
#[tokio::test]
async fn placement_retryability_follows_the_operation_not_the_statement() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&db.pool, sandbox_id, SandboxLifecycle::Started).await?;

    // A separate bounded pool, as in `a_contended_execution_guard_answers_
    // retryable_not_failed`: without `lock_timeout` the placement transaction
    // would wait out the blocker instead of aborting.
    let store_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET lock_timeout = '150ms'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.database_url)
        .await?;
    let store = K8sStore::new(
        store_pool,
        "space".to_string(),
        crate::controllers::substrate::ActivationClientAttribution::Enabled,
    );
    let node_id = NodeId::new();

    // Hold the row `lock_sandbox_for_execution_mutation_in` takes.
    let mut blocker = db.pool.begin().await?;
    row_locks::lock_lifecycle(&mut *blocker, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;

    let persist = |retry| {
        store.persist_pod_node_placement_after_pod_exists(
            PodNodePlacement {
                sandbox_id,
                node_name: "ip-10-0-0-1.ec2.internal",
                node_uid: "11111111-1111-1111-1111-111111111111",
                node_id,
                role: NodeRole::Worker,
                address: Some("10.0.0.1"),
                instance_id: None,
            },
            retry,
        )
    };

    let converging = persist(PlacementRetryDisposition::RetryConverges)
        .await
        .expect_err("the placement transaction must abort on the held row lock");
    assert!(
        matches!(converging, SubstrateError::LockContention { .. }),
        "a wake's placement write must stay classified as contention, got {converging:?}"
    );
    let surfaced: crate::controllers::ControllerError = converging.into();
    assert_eq!(
        surfaced.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "a wake retry converges on the same sandbox, so its lost lock race is a 503"
    );
    assert!(
        surfaced.is_lock_contention(),
        "without the marker the surface translators re-label this as a fleet condition"
    );

    let duplicating = persist(PlacementRetryDisposition::RetryDuplicatesExecution)
        .await
        .expect_err("the placement transaction must abort on the held row lock");
    assert!(
        matches!(duplicating, SubstrateError::Failed { .. }),
        "a create's placement write must be demoted, not reported retryable, got {duplicating:?}"
    );
    let surfaced: crate::controllers::ControllerError = duplicating.into();
    assert_eq!(
        surfaced.status(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        "a retryable answer here would buy a second sandbox"
    );
    assert!(
        !surfaced.is_lock_contention(),
        "the marker must be cleared too — the translators rebuild a retryable \
         answer from the kind alone, so leaving it set defeats the demotion"
    );

    // Both aborts were the bound firing, not a missing precondition: the same
    // call succeeds once the blocker releases.
    blocker.rollback().await?;
    persist(PlacementRetryDisposition::RetryConverges)
        .await
        .expect("the same placement write succeeds once the row lock is released");
    Ok(())
}

#[tokio::test]
async fn retired_pool_reserved_generation_moves_cold_create_past_the_pool_pod() -> TestResult {
    // A create that could not adopt its warm-pool slot builds cold under the
    // slot's reserved ID. The slot's pod used generation 1 of that ID, so the
    // cold execution, and every later restore or wake, must start past it.
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;

    fixture
        .store
        .retire_pool_reserved_generation(sandbox_id)
        .await?;
    // Idempotent for a retried create.
    fixture
        .store
        .retire_pool_reserved_generation(sandbox_id)
        .await?;

    let claim = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert!(claim.created);
    assert_eq!(claim.row.generation, 2);
    assert_eq!(
        claim.row.pod_name,
        pplx_space_sandbox_pod::sandbox_pod_name(sandbox_id, 2)
    );
    assert_ne!(
        claim.row.pod_name,
        pplx_space_sandbox_pod::sandbox_pod_name(sandbox_id, 1)
    );

    // Once the sandbox has executions, retiring is a no-op.
    fixture
        .store
        .retire_pool_reserved_generation(sandbox_id)
        .await?;
    let rows: Vec<(i64, bool, String)> = stored_executions(&fixture.pool, sandbox_id)
        .await?
        .into_iter()
        .map(|execution| (execution.generation, execution.active, execution.state))
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (1, false, "replaced".to_string()));
    assert_eq!(rows[1].0, 2);
    assert!(rows[1].1);

    // A later activation (restore, wake) continues from generation 2, once
    // the generation-2 claim is abandoned unmaterialized.
    if !fixture
        .store
        .abandon_unmaterialized_create_claim(sandbox_id, &claim)
        .await?
    {
        return Err("the generation-2 claim was not abandoned".into());
    }
    let next = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    assert_eq!(next.row.generation, 3);
    assert_eq!(
        next.row.pod_name,
        pplx_space_sandbox_pod::sandbox_pod_name(sandbox_id, 3)
    );
    Ok(())
}

/// The cancel-cleanup retirement probe reads only the execution that names the
/// pod at its generation, and only an inactive one counts as retired. An active
/// row (a newer activation attempt owns it), a different pod name, or a missing
/// generation all read as not retired, so the cleanup leaves those pods alone.
#[tokio::test]
async fn execution_generation_retired_reads_only_an_inactive_row_naming_the_pod() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Creating).await?;
    let pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    k8s_executions::claim::insert_creating_claim(&fixture.pool, sandbox_id, 1, &pod_name, "space")
        .await?
        .ok_or("the creating claim was not inserted")?;

    assert!(
        !fixture
            .store
            .execution_generation_retired(sandbox_id, 1, &pod_name)
            .await?,
        "an active execution is not retired"
    );

    // The control plane's activation-rollback receipt retires the row as
    // `replaced` without touching the pod.
    if !fixture
        .store
        .abandon_unmaterialized_create_claim_by_generation(sandbox_id, 1, None, None)
        .await?
    {
        return Err("the creating claim was not retired".into());
    }

    assert!(
        fixture
            .store
            .execution_generation_retired(sandbox_id, 1, &pod_name)
            .await?,
        "a retired execution naming the pod reads retired"
    );
    assert!(
        !fixture
            .store
            .execution_generation_retired(sandbox_id, 1, "some-other-pod")
            .await?,
        "a retired row that names a different pod does not vouch for this one"
    );
    assert!(
        !fixture
            .store
            .execution_generation_retired(sandbox_id, 2, &pod_name)
            .await?,
        "a generation with no execution row is not retired"
    );
    Ok(())
}

/// Reach `suspended` carrying the node drain's `'started'` evacuation marker
/// the way a forced drain does: a started sandbox whose pod runs on a node,
/// the drain's evacuation suspend claim, then the suspend's commit and
/// finalize.
async fn seed_evacuated_suspended(fixture: &PostgresStore, sandbox_id: SandboxId) -> TestResult {
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let generation = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?
        .generation;
    let node_id = NodeId::new();
    place_on_node(
        fixture,
        sandbox_id,
        node_id,
        &format!("space-test-node-{}", node_id.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;
    let pod_uid = format!("pod-uid-{}", sandbox_id.as_uuid().simple());
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some(&pod_uid),
            Some("10.90.1.2"),
            None,
        )
        .await?;
    force_drain(&fixture.pool, node_id).await?;
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        &fixture.pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the evacuation suspend claim matched nothing".into());
    }
    let generation = ExecutionGeneration::new(generation)?;
    let pod_uid = PodUid::parse(&pod_uid)?;
    let artifact = super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    fixture
        .store
        .persist_or_accept_suspend_commit(sandbox_id, generation, &pod_uid, artifact)
        .await?;
    fixture
        .store
        .finish_suspended_execution(sandbox_id, generation, &pod_uid, artifact)
        .await?;
    let ownership = pplx_space_sandbox_store::restore_lease::restore_ownership_snapshot(
        &fixture.pool,
        sandbox_id,
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
    )
    .await?
    .ok_or("the sandboxes row is missing")?;
    if ownership.lifecycle != SandboxLifecycle::Suspended.as_str()
        || ownership.evacuation_restore_target.as_deref() != Some("started")
    {
        return Err(format!(
            "the evacuation suspend left {} with marker {:?}",
            ownership.lifecycle, ownership.evacuation_restore_target
        )
        .into());
    }
    Ok(())
}

/// Reach `restoring` under a stopped evacuation's `'stopped'` marker the way
/// a forced drain re-places a stopped sandbox: stop it on its node, claim the
/// stopped evacuation, pin its published disk artifact, retire the stopped
/// execution, release the node, then the drain's evacuation restore claim.
async fn seed_stopped_re_placement(fixture: &PostgresStore, sandbox_id: SandboxId) -> TestResult {
    let pool = &fixture.pool;
    seed_sandbox(pool, sandbox_id, SandboxLifecycle::Started).await?;
    fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let node_id = NodeId::new();
    place_on_node(
        fixture,
        sandbox_id,
        node_id,
        &format!("space-test-node-{}", node_id.as_uuid().simple()),
        "10.0.0.10",
    )
    .await?;
    if !action_stamp::stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Stop).await? {
        return Err("the stop stamp was refused".into());
    }
    force_drain(pool, node_id).await?;
    let claim = pplx_space_sandbox_store::drain::claim_stopped_evacuation(
        pool, sandbox_id, node_id, true, None,
    )
    .await?;
    if claim != pplx_space_sandbox_store::drain::StoppedEvacuationClaim::Claimed {
        return Err(format!("the stopped evacuation claim answered {claim:?}").into());
    }
    let artifact_id = LocalArtifactId::new();
    register_snapshot(
        pool,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Disk,
        SnapshotState::Ready,
        "s3://space-test/stopped-evacuation-disk?region=us-east-1",
        None,
        Some((artifact_id, ArtifactKind::Disk, ArtifactOrigin::Stop)),
    )
    .await?;
    if !pplx_space_sandbox_store::drain::record_stopped_evacuation_artifact(
        pool,
        sandbox_id,
        node_id,
        artifact_id,
    )
    .await?
    {
        return Err("the stopped evacuation artifact pin matched nothing".into());
    }
    if !fixture
        .store
        .retire_executions_predating_current_stop(sandbox_id)
        .await?
    {
        return Err("the stopped execution retirement refused".into());
    }
    if !fixture
        .store
        .release_stopped_evacuation_placement(sandbox_id, node_id)
        .await?
    {
        return Err("the stopped evacuation release matched nothing".into());
    }
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        pool,
        sandbox_id,
        60,
        super::super::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS,
        Some(SandboxLifecycle::Stopped),
    )
    .await?
    .ok_or("the stopped evacuation restore claim matched nothing")?;
    Ok(())
}
