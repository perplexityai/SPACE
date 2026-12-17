use std::collections::BTreeMap;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage, AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
};
use pplx_space_auto_lifecycle_receipt::AutoLifecyclePolicyFingerprint;
use pplx_space_cluster_pool::ClaimedSlotBindSource;
use pplx_space_db_test_fixtures::{pg_test_db, try_pg_test_db};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor as _};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxLifecycle, SandboxQuarantineNextAction,
    SandboxQuarantineSource, SandboxTransitionTargetState,
};
use pplx_space_sandbox_quarantine_store::locks::lock_quarantine_state;
use pplx_space_sandbox_quarantine_store::orphan_quarantine::{OrphanQuarantine, upsert_state};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
use pplx_space_sandbox_store::delete::mark_deleting;
use pplx_space_sandbox_store::ingest::mark_published_failed;
use pplx_space_sandbox_store::k8s_executions::activation_fence::{
    claim_attempt_initializing_route, claim_attempt_with_published_route,
};
use pplx_space_sandbox_store::k8s_executions::claim::{insert_creating_claim, mint_generation};
use pplx_space_sandbox_store::k8s_executions::materialize::{
    record_node_name, record_pod_metadata,
};
use pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation;
use pplx_space_sandbox_store::k8s_executions::quarantine_recovery::lock_executions;
use pplx_space_sandbox_store::k8s_executions::quarantine_rollback::retire_rolled_back_execution;
use pplx_space_sandbox_store::k8s_executions::retire::finish_active;
use pplx_space_sandbox_store::orphan::{OrphanGuard, mark_orphan_lost, quarantine_orphan};
use pplx_space_sandbox_store::pod_tracking::{
    unplace_after_pod_teardown, unplace_after_pod_teardown_preserving_placement_clock,
};
use pplx_space_sandbox_store::quarantine::converge_activation_rollback;
use pplx_space_sandbox_store::row_locks::lock_exists;
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_sandbox_store::wake::record_pod_node_placement;
use pplx_space_sandbox_store::{
    SandboxCreate, debug_reads, insert_pooled, set_auto_lifecycle_policy,
};
use pplx_space_sandbox_test_fixtures::{aged, matrix, other_release};
use pplx_space_snapshot_model::{SnapshotId, SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::NewSnapshot;
use pplx_space_sql_locator::sql;

use super::*;

use pplx_space_test_env::TestResult;

const SEED_USER: uuid::Uuid = uuid::Uuid::from_u128(0x10);
const SEED_ORG: uuid::Uuid = uuid::Uuid::from_u128(0x01);

fn k8s_node_name(node_id: NodeId) -> String {
    format!("node-{node_id}")
}

async fn insert_node(pool: &sqlx::PgPool, node_id: NodeId) -> TestResult {
    insert_ready_worker_node(pool, node_id).await?;
    let mut conn = pool.acquire().await?;
    register_k8s_node(
        &mut *conn,
        K8sNodeRegistration {
            node_id,
            name: &k8s_node_name(node_id),
            uid: &format!("uid-{node_id}"),
            role: NodeRole::Worker,
            address: None,
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    Ok(())
}

/// The generation a warm-pool claim gives the sandbox it creates, the one
/// [`seed_active_sandbox`] seeds.
const FIRST_GENERATION: i64 = 1;

/// Seed a pooled sandbox on `node_id` and resume it to `started`, with no
/// execution yet: the row a warm-pool claim inserts before it binds the
/// slot's pod.
async fn seed_started_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    insert_node(pool, node_id).await?;
    let policy = delete_policy();
    let mut conn = pool.acquire().await?;
    insert_pooled(
        &mut *conn,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER),
            org_id: OrgId::from_uuid(SEED_ORG),
            managed_by: "k8s",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &policy,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        Some(node_id),
    )
    .await?;
    stamp_action_lifecycle(&mut *conn, sandbox_id, ActionStamp::Resume)
        .await?
        .then_some(())
        .ok_or("the pooled row resumes to started")?;
    Ok(())
}

/// Seed a started sandbox on `node_id` whose active execution is the
/// claimed warm-pool pod, [`FIRST_GENERATION`], running on the node's
/// Kubernetes node. Returns the execution's route activation.
async fn seed_active_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult<SandboxActivationAttemptId> {
    seed_started_sandbox(pool, sandbox_id, node_id).await?;
    let route_activation_id = SandboxActivationAttemptId::new();
    insert_first_generation(
        &mut *pool.acquire().await?,
        sandbox_id,
        &ClaimedSlotBindSource {
            pod_name: execution_pod_name(sandbox_id, FIRST_GENERATION),
            pod_namespace: "space".to_string(),
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: Some(k8s_node_name(node_id)),
        },
        route_activation_id.as_uuid(),
    )
    .await?;
    Ok(route_activation_id)
}

/// Mint `sandbox_id`'s next generation under its row lock and insert the
/// active `creating` claim for it, which has no route until an activation
/// attempt publishes one. Returns the generation.
async fn claim_creating_generation(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    sandbox_id: SandboxId,
) -> TestResult<i64> {
    lock_exists(&mut **tx, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the sandbox row locks")?;
    let generation = mint_generation(&mut **tx, sandbox_id).await?;
    insert_creating_claim(
        &mut **tx,
        sandbox_id,
        generation,
        &execution_pod_name(sandbox_id, generation),
        "space",
    )
    .await?
    .ok_or("the next generation is claimed")?;
    Ok(generation)
}

fn execution_pod_name(sandbox_id: SandboxId, generation: i64) -> String {
    format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple())
}

/// Claim the next generation of `sandbox_id`, whose previous execution has
/// retired, the way a Kubernetes start does: mint it under the sandbox row
/// lock, insert the `creating` claim, publish its first route with the
/// claiming attempt, then record the pod running on `node_id`'s Kubernetes
/// node. Returns the generation and its route activation.
async fn claim_next_generation(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult<(i64, SandboxActivationAttemptId)> {
    let mut tx = pool.begin().await?;
    let generation = claim_creating_generation(&mut tx, sandbox_id).await?;
    let route_activation_id = SandboxActivationAttemptId::new();
    claim_attempt_initializing_route(
        &mut *tx,
        sandbox_id,
        generation,
        route_activation_id,
        "started",
        60,
    )
    .await?
    .ok_or("the claim publishes its first route")?;
    tx.commit().await?;
    record_node_name(pool, sandbox_id, &k8s_node_name(node_id))
        .await?
        .then_some(())
        .ok_or("the execution records its Kubernetes node")?;
    record_pod_metadata(
        pool,
        sandbox_id,
        generation,
        Some(&format!("uid-{sandbox_id}-g{generation}")),
        Some("10.0.0.7"),
    )
    .await?
    .then_some(())
    .ok_or("the execution records its running pod")?;
    Ok((generation, route_activation_id))
}

/// Quarantine the started sandbox `seed_active_sandbox` seeded at
/// `generation` the way the cluster controller's orphan sweep does: the row
/// goes to `quarantined` with its active execution retired, and an episode
/// opened by `source` names `last_observed_node_id`.
async fn seed_orphan_quarantine(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    source: SandboxQuarantineSource,
    last_observed_node_id: Option<NodeId>,
) -> TestResult {
    let mut conn = pool.acquire().await?;
    let pod_name = execution_pod_name(sandbox_id, generation);
    quarantine_orphan(
        &mut *conn,
        sandbox_id,
        &[],
        &OrphanGuard::PodName {
            name: &pod_name,
            uid: None,
            live_pod_required_lifecycles: &["started"],
            pending_pod_lifecycles: &[],
            create_age_threshold_secs: 0,
            lost_idle_secs: 604_800,
        },
    )
    .await?
    .ok_or("the started orphan is quarantined")?;
    upsert_state(
        &mut *conn,
        &OrphanQuarantine {
            sandbox_id,
            quarantine_id: uuid::Uuid::now_v7(),
            source,
            reason_code: SandboxQuarantineReasonCode::OrphanedExecutionMissingArtifact,
            reason_message: "orphaned execution missing artifact",
            next_action: SandboxQuarantineNextAction::RequiresOperatorAttention,
            evidence: &serde_json::json!({}),
        },
        SandboxLifecycle::Started,
        last_observed_node_id,
    )
    .await?;
    Ok(())
}

/// Give up the started sandbox `seed_active_sandbox` seeded at `generation`
/// as lost the way the cluster controller's orphan sweep does, once the row
/// and its execution have been still for longer than the idle period: the
/// row goes to `failed` with no active node, and its active execution
/// retires `forgotten`.
async fn seed_orphan_lost(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult {
    const LOST_IDLE: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);
    const STILL_FOR: std::time::Duration = std::time::Duration::from_secs(8 * 24 * 60 * 60);
    aged::lifecycle_changed_ago(pool, sandbox_id, STILL_FOR).await?;
    aged::active_execution_idle_for(pool, sandbox_id, STILL_FOR).await?;
    let pod_name = execution_pod_name(sandbox_id, generation);
    let mut tx = pool.begin().await?;
    mark_orphan_lost(
        &mut *tx,
        sandbox_id,
        &[],
        &OrphanGuard::PodName {
            name: &pod_name,
            uid: None,
            live_pod_required_lifecycles: &["started"],
            pending_pod_lifecycles: &[],
            create_age_threshold_secs: 0,
            lost_idle_secs: i64::try_from(LOST_IDLE.as_secs())?,
        },
    )
    .await?
    .ok_or("the idle started orphan is given up as lost")?;
    tx.commit().await?;
    Ok(())
}

fn delete_policy() -> AutoLifecyclePolicy {
    AutoLifecyclePolicy {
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
    }
}

fn matching_policy_fingerprint() -> AutoLifecyclePolicyFingerprint {
    AutoLifecyclePolicyFingerprint::for_policy(&delete_policy())
}

fn completion(
    receipt_id: AutoLifecycleDeleteReceiptId,
    sandbox_id: SandboxId,
    generation: i64,
    route_activation_id: SandboxActivationAttemptId,
    policy_fingerprint: AutoLifecyclePolicyFingerprint,
) -> AutoLifecycleDeleteCompletion {
    AutoLifecycleDeleteCompletion {
        receipt_id: receipt_id.to_string(),
        sandbox_id: sandbox_id.to_string(),
        execution_generation: generation,
        route_activation_id: route_activation_id.to_string(),
        auto_lifecycle_policy_fingerprint: policy_fingerprint.to_string(),
    }
}

async fn sandbox_exists(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(debug_reads::record(pool, sandbox_id).await?.is_some())
}

#[tokio::test(flavor = "current_thread")]
async fn matching_generation_and_node_deletes_and_acknowledges() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert_eq!(consumption.deleted_sandboxes.len(), 1);
    assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn dormant_sandbox_uses_exact_execution_node_as_ownership_evidence() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let mut conn = db.pool.acquire().await?;
    stamp_action_lifecycle(&mut *conn, sandbox_id, ActionStamp::Suspend)
        .await?
        .then_some(())
        .ok_or("the started row suspends")?;
    unplace_after_pod_teardown_preserving_placement_clock(&mut *conn, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the suspended row unplaces")?;
    drop(conn);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert_eq!(consumption.deleted_sandboxes.len(), 1);
    assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn policy_without_delete_is_acknowledged_without_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let disabled = AutoLifecyclePolicy::disabled();
    set_auto_lifecycle_policy(&db.pool, sandbox_id, &disabled)
        .await?
        .then_some(())
        .ok_or("the sandbox stores the disabled policy")?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            AutoLifecyclePolicyFingerprint::for_policy(&disabled),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(consumption.deleted_sandboxes.is_empty());
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_receipt_does_not_poison_valid_receipts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let malformed_receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let valid_receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let mut malformed = completion(
        malformed_receipt_id,
        SandboxId::new(),
        7,
        SandboxActivationAttemptId::new(),
        matching_policy_fingerprint(),
    );
    malformed.sandbox_id = "not-a-sandbox-id".to_string();
    let valid = completion(
        valid_receipt_id,
        SandboxId::new(),
        7,
        SandboxActivationAttemptId::new(),
        matching_policy_fingerprint(),
    );

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &[malformed, valid])
            .await?;
    tx.commit().await?;

    assert_eq!(
        consumption
            .acknowledged_receipt_ids
            .into_iter()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([malformed_receipt_id, valid_receipt_id])
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unparseable_receipt_id_is_not_reported_as_acknowledged() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut malformed = completion(
        AutoLifecycleDeleteReceiptId::generate(),
        SandboxId::new(),
        7,
        SandboxActivationAttemptId::new(),
        matching_policy_fingerprint(),
    );
    malformed.receipt_id = "not-a-receipt-id".to_string();

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &[malformed]).await?;
    tx.commit().await?;

    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::Unacknowledgeable,
            AutoLifecycleDeleteCompletionReason::MalformedReceipt,
        )]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_receipts_do_not_consume_the_valid_receipt_budget() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut completions = (0..AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE)
        .map(|index| {
            let mut malformed = completion(
                AutoLifecycleDeleteReceiptId::generate(),
                SandboxId::new(),
                7,
                SandboxActivationAttemptId::new(),
                matching_policy_fingerprint(),
            );
            malformed.receipt_id = format!("malformed-{index}");
            malformed
        })
        .collect::<Vec<_>>();
    let valid_receipt_id = AutoLifecycleDeleteReceiptId::generate();
    completions.push(completion(
        valid_receipt_id,
        SandboxId::new(),
        7,
        SandboxActivationAttemptId::new(),
        matching_policy_fingerprint(),
    ));

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &completions).await?;
    tx.commit().await?;

    assert!(
        consumption
            .acknowledged_receipt_ids
            .contains(&valid_receipt_id),
        "malformed receipts must not prevent a valid sibling from being evaluated"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn forward_incompatible_policy_defers_without_aborting_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    other_release::auto_lifecycle_action_from_a_newer_release(&db.pool, sandbox_id).await?;
    let receipt = completion(
        AutoLifecycleDeleteReceiptId::generate(),
        sandbox_id,
        FIRST_GENERATION,
        route_activation_id,
        matching_policy_fingerprint(),
    );

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, node_id, &[receipt]).await?;
    tx.commit().await?;

    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::Deferred,
            AutoLifecycleDeleteCompletionReason::PolicyUnreadable,
        )],
        "one forward-incompatible policy must defer only its receipt"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn quarantined_matching_generation_and_source_node_is_deleted() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    seed_orphan_quarantine(
        &db.pool,
        sandbox_id,
        FIRST_GENERATION,
        SandboxQuarantineSource::ClusterController,
        Some(node_id),
    )
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn orphan_given_up_as_lost_is_still_deleted_by_its_node_receipt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    seed_orphan_lost(&db.pool, sandbox_id, FIRST_GENERATION).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(
        !sandbox_exists(&db.pool, sandbox_id).await?,
        "{consumption:?}"
    );
    assert_eq!(
        consumption
            .deleted_sandboxes
            .iter()
            .map(|deleted| deleted.sandbox_id)
            .collect::<Vec<_>>(),
        vec![sandbox_id]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn quarantined_null_source_node_is_held_without_poisoning_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    seed_orphan_quarantine(
        &db.pool,
        sandbox_id,
        FIRST_GENERATION,
        SandboxQuarantineSource::ClusterController,
        None,
    )
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::AcknowledgedNoop,
            AutoLifecycleDeleteCompletionReason::QuarantineHold,
        )]
    );
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_receipt_does_not_acknowledge_current_same_sandbox_receipt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let stale_receipt_id = AutoLifecycleDeleteReceiptId::from_uuid(uuid::Uuid::from_u128(1));
    let current_receipt_id = AutoLifecycleDeleteReceiptId::from_uuid(uuid::Uuid::from_u128(2));
    seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    finish_active(&db.pool, sandbox_id, "replaced")
        .await?
        .then_some(())
        .ok_or("the first generation retires")?;
    let (generation, route_activation_id) =
        claim_next_generation(&db.pool, sandbox_id, node_id).await?;
    let stale = completion(
        stale_receipt_id,
        sandbox_id,
        generation - 1,
        SandboxActivationAttemptId::new(),
        matching_policy_fingerprint(),
    );
    let current = completion(
        current_receipt_id,
        sandbox_id,
        generation,
        route_activation_id,
        matching_policy_fingerprint(),
    );

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, node_id, &[stale, current.clone()])
            .await?;
    tx.commit().await?;

    assert_eq!(
        consumption.acknowledged_receipt_ids,
        vec![stale_receipt_id],
        "the unevaluated current receipt must remain in the node outbox"
    );
    assert!(consumption.completion_metrics.contains(&(
        AutoLifecycleDeleteCompletionDisposition::Deferred,
        AutoLifecycleDeleteCompletionReason::DuplicateSandboxReceipt,
    )));
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);

    let mut retry_tx = Db::from(db.pool.clone()).begin().await?;
    let retry = consume_auto_lifecycle_delete_completions(
        &mut retry_tx,
        node_id,
        std::slice::from_ref(&current),
    )
    .await?;
    retry_tx.commit().await?;

    assert_eq!(retry.acknowledged_receipt_ids, vec![current_receipt_id]);
    assert!(!sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn contended_sandbox_lock_defers_without_stalling_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let receipt = completion(
        receipt_id,
        sandbox_id,
        FIRST_GENERATION,
        route_activation_id,
        matching_policy_fingerprint(),
    );
    let mut blocker = db.pool.begin().await?;
    lock_exists(&mut *blocker, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the blocker locks the sandbox row")?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        consume_auto_lifecycle_delete_completions(&mut tx, node_id, &[receipt]),
    )
    .await
    .expect("receipt consumption must not wait for a contended sandbox row")?;
    tx.commit().await?;

    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::Deferred,
            AutoLifecycleDeleteCompletionReason::LockContended,
        )]
    );
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    blocker.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn contended_execution_lock_defers_without_stalling_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let receipt = completion(
        AutoLifecycleDeleteReceiptId::generate(),
        sandbox_id,
        FIRST_GENERATION,
        route_activation_id,
        matching_policy_fingerprint(),
    );
    let mut blocker = db.pool.begin().await?;
    lock_executions(&mut *blocker, sandbox_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        consume_auto_lifecycle_delete_completions(&mut tx, node_id, &[receipt]),
    )
    .await
    .expect("receipt consumption must not wait for contended execution evidence")?;
    tx.commit().await?;

    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::Deferred,
            AutoLifecycleDeleteCompletionReason::LockContended,
        )]
    );
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    blocker.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn contended_quarantine_lock_defers_without_stalling_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    seed_orphan_quarantine(
        &db.pool,
        sandbox_id,
        FIRST_GENERATION,
        SandboxQuarantineSource::ClusterController,
        Some(node_id),
    )
    .await?;
    let receipt = completion(
        AutoLifecycleDeleteReceiptId::generate(),
        sandbox_id,
        FIRST_GENERATION,
        route_activation_id,
        matching_policy_fingerprint(),
    );
    let mut blocker = db.pool.begin().await?;
    lock_quarantine_state(&mut *blocker, sandbox_id)
        .await?
        .ok_or("the blocker locks the quarantine episode")?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        consume_auto_lifecycle_delete_completions(&mut tx, node_id, &[receipt]),
    )
    .await
    .expect("receipt consumption must not wait for contended quarantine ownership")?;
    tx.commit().await?;

    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::Deferred,
            AutoLifecycleDeleteCompletionReason::LockContended,
        )]
    );
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    blocker.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn retryable_finalize_failure_defers_without_aborting_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let receipt = completion(
        AutoLifecycleDeleteReceiptId::generate(),
        sandbox_id,
        FIRST_GENERATION,
        route_activation_id,
        matching_policy_fingerprint(),
    );
    sqlx::query(sql!(
        "CREATE FUNCTION fail_auto_lifecycle_delete_finalize_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION USING
                 ERRCODE = '40P01',
                 MESSAGE = 'injected auto-lifecycle delete deadlock';
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_auto_lifecycle_delete_finalize_for_test
         BEFORE DELETE ON sandboxes
         FOR EACH ROW
         EXECUTE FUNCTION fail_auto_lifecycle_delete_finalize_for_test()"
    ))
    .execute(&db.pool)
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let result = consume_auto_lifecycle_delete_completions(&mut tx, node_id, &[receipt]).await;

    assert!(
        result.is_ok(),
        "a retryable finalize failure must defer only this receipt: {result:?}"
    );
    let consumption = result?;
    tx.commit().await?;
    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::Deferred,
            AutoLifecycleDeleteCompletionReason::FinalizeContended,
        )]
    );
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_generation_is_acknowledged_without_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    finish_active(&db.pool, sandbox_id, "running")
        .await?
        .then_some(())
        .ok_or("the first generation retires")?;
    claim_next_generation(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(consumption.deleted_sandboxes.is_empty());
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn same_generation_newer_route_incarnation_is_acknowledged_without_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            SandboxActivationAttemptId::new(),
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(consumption.deleted_sandboxes.is_empty());
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn changed_cluster_policy_is_acknowledged_without_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let stale_policy = AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: vec![AutoLifecycleWakeSource::Access],
        },
        ..AutoLifecyclePolicy::disabled()
    };

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            AutoLifecyclePolicyFingerprint::for_policy(&stale_policy),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(consumption.deleted_sandboxes.is_empty());
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn wrong_node_is_acknowledged_without_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let owner_node_id = NodeId::new();
    let publishing_node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, owner_node_id).await?;
    insert_node(&db.pool, publishing_node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        publishing_node_id,
        &[completion(
            AutoLifecycleDeleteReceiptId::generate(),
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids.len(), 1);
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ownership_and_route_absence_dispositions_are_explicit() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    let missing_route_sandbox = SandboxId::new();
    let missing_route_node = NodeId::new();
    // Its execution is claimed but no activation attempt has published a
    // route yet.
    seed_started_sandbox(&db.pool, missing_route_sandbox, missing_route_node).await?;
    let mut tx = db.pool.begin().await?;
    claim_creating_generation(&mut tx, missing_route_sandbox).await?;
    tx.commit().await?;
    let missing_route_activation = SandboxActivationAttemptId::new();

    let different_active_sandbox = SandboxId::new();
    let execution_node = NodeId::new();
    let different_active_node = NodeId::new();
    let different_active_route =
        seed_active_sandbox(&db.pool, different_active_sandbox, execution_node).await?;
    insert_node(&db.pool, different_active_node).await?;
    record_pod_node_placement(
        &mut *db.pool.acquire().await?,
        different_active_sandbox,
        different_active_node,
    )
    .await?;

    let awaiting_sandbox = SandboxId::new();
    let awaiting_node = NodeId::new();
    let awaiting_route = seed_active_sandbox(&db.pool, awaiting_sandbox, awaiting_node).await?;
    unplace_after_pod_teardown_preserving_placement_clock(
        &mut *db.pool.acquire().await?,
        awaiting_sandbox,
    )
    .await?
    .then_some(())
    .ok_or("the awaiting sandbox unplaces")?;

    let absent_sandbox = SandboxId::new();
    let absent_node = NodeId::new();
    let absent_route = seed_active_sandbox(&db.pool, absent_sandbox, absent_node).await?;
    // The node reports it failed, and its pod is torn down: failed out of
    // placement.
    if mark_published_failed(
        &db.pool,
        absent_node,
        serde_json::json!([{"sandbox_id": absent_sandbox, "published_lifecycle": "failed"}]),
    )
    .await?
    .is_empty()
    {
        return Err("the node's failed report fails the row".into());
    }
    finish_active(&db.pool, absent_sandbox, "failed")
        .await?
        .then_some(())
        .ok_or("the failed execution retires")?;
    unplace_after_pod_teardown(&mut *db.pool.acquire().await?, absent_sandbox)
        .await?
        .then_some(())
        .ok_or("the failed sandbox unplaces")?;

    let created_sandbox = SandboxId::new();
    let created_node = NodeId::new();
    let created_route = seed_active_sandbox(&db.pool, created_sandbox, created_node).await?;
    // The node rolls the activation back to `created`: its execution retires
    // with its route, and the row leaves the node.
    let attempt = SandboxActivationAttemptId::new();
    claim_attempt_with_published_route(
        &mut *db.pool.acquire().await?,
        created_sandbox,
        FIRST_GENERATION,
        attempt,
        "created",
        60,
    )
    .await?
    .ok_or("the routed execution takes the rollback's attempt")?;
    retire_rolled_back_execution(
        &db.pool,
        created_sandbox,
        FIRST_GENERATION,
        "replaced",
        attempt,
    )
    .await?
    .then_some(())
    .ok_or("the rolled-back execution retires")?;
    converge_activation_rollback(
        &mut *db.pool.acquire().await?,
        created_node,
        created_sandbox,
        SandboxTransitionTargetState::Created,
        false,
    )
    .await?
    .then_some(())
    .ok_or("the row converges to created")?;

    for (sandbox_id, node_id, route_activation_id, disposition, reason) in [
        (
            missing_route_sandbox,
            missing_route_node,
            missing_route_activation,
            AutoLifecycleDeleteCompletionDisposition::AcknowledgedNoop,
            AutoLifecycleDeleteCompletionReason::MissingRouteIdentity,
        ),
        (
            different_active_sandbox,
            execution_node,
            different_active_route,
            AutoLifecycleDeleteCompletionDisposition::AcknowledgedNoop,
            AutoLifecycleDeleteCompletionReason::DifferentActiveNode,
        ),
        (
            awaiting_sandbox,
            awaiting_node,
            awaiting_route,
            AutoLifecycleDeleteCompletionDisposition::Deferred,
            AutoLifecycleDeleteCompletionReason::AwaitingOwnershipEvidence,
        ),
        (
            absent_sandbox,
            absent_node,
            absent_route,
            AutoLifecycleDeleteCompletionDisposition::AcknowledgedNoop,
            AutoLifecycleDeleteCompletionReason::OwnershipAbsent,
        ),
        (
            created_sandbox,
            created_node,
            created_route,
            AutoLifecycleDeleteCompletionDisposition::AcknowledgedNoop,
            AutoLifecycleDeleteCompletionReason::OwnershipAbsent,
        ),
    ] {
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let consumption = consume_auto_lifecycle_delete_completions(
            &mut tx,
            node_id,
            &[completion(
                AutoLifecycleDeleteReceiptId::generate(),
                sandbox_id,
                FIRST_GENERATION,
                route_activation_id,
                matching_policy_fingerprint(),
            )],
        )
        .await?;
        tx.commit().await?;

        assert_eq!(
            consumption.completion_metrics,
            vec![(disposition, reason)],
            "sandbox_id={sandbox_id}"
        );
        assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn quarantine_from_other_source_is_acknowledged_without_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    seed_orphan_quarantine(
        &db.pool,
        sandbox_id,
        FIRST_GENERATION,
        SandboxQuarantineSource::SbxManager,
        Some(node_id),
    )
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

/// A matching delete completion deletes the row only out of a settled
/// lifecycle its publisher owns: with the row active on the publishing node,
/// out of `created`, `started`, `paused`, `suspended`, `stopped` and `failed`;
/// with no active node, out of the dormant `stopped` and `suspended`, and out
/// of `failed` only when its latest execution was retired `forgotten`. The
/// unplaced rows here keep the execution they were seeded with, so that last
/// case is not in this table: it is
/// `orphan_given_up_as_lost_is_still_deleted_by_its_node_receipt`.
/// Every other stored lifecycle keeps the row and its lifecycle. The read
/// parses the column through `StoredSandboxLifecycle`, which normalizes case
/// and padding, so a padded `suspended` is deleted like a canonical one and an
/// unknown value is acknowledged without a delete. Columns are the row's
/// placement; `A`: deleted; `.`: kept.
#[tokio::test(flavor = "current_thread")]
async fn delete_completion_applies_only_from_settled_owned_lifecycles() -> TestResult {
    const EXPECTED: &[&str] = &[
        //              on_node  unplaced
        "created            A        .",
        "creating           .        .",
        "starting           .        .",
        "started            A        .",
        "restoring          .        .",
        "pausing            .        .",
        "paused             A        .",
        "resuming           .        .",
        "suspending         .        .",
        "suspended          A        A",
        "stopping           .        .",
        "stopped            A        A",
        "deleting           .        .",
        "checkpointing      .        .",
        "quarantined        .        .",
        "failed             A        .",
        "deleted            .        .",
        "bogus              .        .",
        "_Suspended_        A        A",
    ];
    let db = pg_test_db().await?;

    let mut mismatches = Vec::new();
    for (stored, cells) in stored_lifecycle_matrix(["on_node", "unplaced"], EXPECTED) {
        for (placement, deletes) in cells {
            let deletes = deletes.applies();
            let sandbox_id = SandboxId::new();
            let node_id = NodeId::new();
            let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
            if placement == "unplaced" {
                unplace_after_pod_teardown_preserving_placement_clock(
                    &mut *db.pool.acquire().await?,
                    sandbox_id,
                )
                .await?
                .then_some(())
                .ok_or("the started row unplaces")?;
            }
            matrix::stored_lifecycle(&db.pool, sandbox_id, stored).await?;

            let mut tx = Db::from(db.pool.clone()).begin().await?;
            consume_auto_lifecycle_delete_completions(
                &mut tx,
                node_id,
                &[completion(
                    AutoLifecycleDeleteReceiptId::generate(),
                    sandbox_id,
                    FIRST_GENERATION,
                    route_activation_id,
                    matching_policy_fingerprint(),
                )],
            )
            .await?;
            tx.commit().await?;

            let lifecycle = debug_reads::record(&db.pool, sandbox_id)
                .await?
                .map(|row| row.lifecycle);
            let expected = (!deletes).then(|| stored.to_owned());
            if lifecycle != expected {
                mismatches.push(format!("{placement} {stored}: row now {lifecycle:?}"));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unknown_lifecycle_is_acknowledged_without_poisoning_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    other_release::unrecognized_lifecycle(&db.pool, sandbox_id, "future_lifecycle").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            receipt_id,
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(consumption.deleted_sandboxes.is_empty());
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn missing_or_ahead_lineage_is_acknowledged_without_deleting() -> TestResult {
    for delete_execution in [true, false] {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let sandbox_id = SandboxId::new();
        let node_id = NodeId::new();
        let receipt_id = AutoLifecycleDeleteReceiptId::generate();
        // Without an execution the row has no lineage, as before a pod is
        // ever claimed for it.
        let route_activation_id = if delete_execution {
            seed_started_sandbox(&db.pool, sandbox_id, node_id).await?;
            SandboxActivationAttemptId::new()
        } else {
            seed_active_sandbox(&db.pool, sandbox_id, node_id).await?
        };

        let receipt_generation = if delete_execution {
            FIRST_GENERATION
        } else {
            FIRST_GENERATION + 1
        };
        let mut tx = Db::from(db.pool.clone()).begin().await?;
        let consumption = consume_auto_lifecycle_delete_completions(
            &mut tx,
            node_id,
            &[completion(
                receipt_id,
                sandbox_id,
                receipt_generation,
                route_activation_id,
                matching_policy_fingerprint(),
            )],
        )
        .await?;
        tx.commit().await?;

        assert_eq!(
            consumption.acknowledged_receipt_ids,
            vec![receipt_id],
            "delete_execution={delete_execution}"
        );
        assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn central_lifecycle_transition_defers_acknowledgement_and_delete() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    // A delete owns the row: it is mid-transition centrally.
    mark_deleting(&mut *db.pool.acquire().await?, sandbox_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            AutoLifecycleDeleteReceiptId::generate(),
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn creating_snapshot_defers_acknowledgement_and_delete() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    pplx_space_snapshot_store::insert(
        &mut tx,
        &NewSnapshot::new(
            SnapshotId::new(),
            sandbox_id,
            SnapshotKind::Full,
            SnapshotState::Creating,
            OrgId::from_uuid(SEED_ORG),
            ExactStorageUri::parse("s3://bucket/snapshots/creating?region=us-east-1")?,
        )
        .with_source_node_id(Some(node_id)),
    )
    .await?;
    tx.commit().await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            AutoLifecycleDeleteReceiptId::generate(),
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn already_absent_sandbox_is_acknowledged_idempotently() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        NodeId::new(),
        &[completion(
            receipt_id,
            SandboxId::new(),
            7,
            SandboxActivationAttemptId::new(),
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(consumption.acknowledged_receipt_ids, vec![receipt_id]);
    assert!(consumption.deleted_sandboxes.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publication_processes_a_bounded_receipt_batch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let completions = (0..AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE + 1)
        .map(|_| {
            completion(
                AutoLifecycleDeleteReceiptId::generate(),
                SandboxId::new(),
                7,
                SandboxActivationAttemptId::new(),
                matching_policy_fingerprint(),
            )
        })
        .collect::<Vec<_>>();

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &completions).await?;
    tx.commit().await?;

    assert_eq!(
        consumption.acknowledged_receipt_ids.len(),
        AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE
    );
    assert_eq!(consumption.deferred_by_batch_limit, 1);
    assert!(consumption.deleted_sandboxes.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn publication_preserves_publisher_fairness_before_lock_ordering() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_ids = (1..=AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE + 1)
        .map(|value| SandboxId::from_uuid(uuid::Uuid::from_u128(value as u128)))
        .collect::<Vec<_>>();
    let publisher_first = *sandbox_ids.last().expect("non-empty sandbox ids");
    let deferred_by_limit = *sandbox_ids
        .get(AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE - 1)
        .expect("batch-limited sandbox id");
    let completions = std::iter::once(publisher_first)
        .chain(
            sandbox_ids
                .iter()
                .take(AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE)
                .copied(),
        )
        .map(|sandbox_id| {
            completion(
                AutoLifecycleDeleteReceiptId::generate(),
                sandbox_id,
                7,
                SandboxActivationAttemptId::new(),
                matching_policy_fingerprint(),
            )
        })
        .collect::<Vec<_>>();
    let publisher_first_receipt = AutoLifecycleDeleteReceiptId::from_str(
        &completions
            .first()
            .expect("publisher-first receipt")
            .receipt_id,
    )?;
    let deferred_receipt = AutoLifecycleDeleteReceiptId::from_str(
        &completions
            .iter()
            .find(|completion| completion.sandbox_id == deferred_by_limit.to_string())
            .expect("batch-limited receipt")
            .receipt_id,
    )?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &completions).await?;
    tx.commit().await?;

    assert!(
        consumption
            .acknowledged_receipt_ids
            .contains(&publisher_first_receipt),
        "the receiver must preserve the publisher's fair selection order"
    );
    assert!(
        !consumption
            .acknowledged_receipt_ids
            .contains(&deferred_receipt)
    );
    assert_eq!(consumption.deferred_by_batch_limit, 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unsupported_fingerprint_version_defers_instead_of_acknowledging() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let receipt_id = AutoLifecycleDeleteReceiptId::generate();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    let mut receipt = completion(
        receipt_id,
        sandbox_id,
        FIRST_GENERATION,
        route_activation_id,
        matching_policy_fingerprint(),
    );
    receipt.auto_lifecycle_policy_fingerprint = receipt
        .auto_lifecycle_policy_fingerprint
        .replace("v1:", "v2:");

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, node_id, &[receipt]).await?;
    tx.commit().await?;

    // Acknowledging would tell the publisher to prune a receipt this build
    // simply cannot read, losing the delete until orphan reconciliation.
    assert!(consumption.acknowledged_receipt_ids.is_empty());
    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::Deferred,
            AutoLifecycleDeleteCompletionReason::UnsupportedFingerprintVersion,
        )]
    );
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn oversized_request_is_truncated_before_the_tail_is_parsed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    const OVER_LIMIT: usize = 3;
    let mut completions = (0..AUTO_LIFECYCLE_DELETE_COMPLETION_REQUEST_LIMIT)
        .map(|_| {
            completion(
                AutoLifecycleDeleteReceiptId::generate(),
                SandboxId::new(),
                7,
                SandboxActivationAttemptId::new(),
                matching_policy_fingerprint(),
            )
        })
        .collect::<Vec<_>>();
    // Unparseable identities in the tail: reaching them at all would surface a
    // malformed-receipt metric.
    completions.extend((0..OVER_LIMIT).map(|_| AutoLifecycleDeleteCompletion {
        receipt_id: "not-a-receipt-id".to_string(),
        sandbox_id: "not-a-sandbox-id".to_string(),
        execution_generation: -1,
        route_activation_id: "not-an-activation-id".to_string(),
        auto_lifecycle_policy_fingerprint: "not-a-fingerprint".to_string(),
    }));

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &completions).await?;
    tx.commit().await?;

    assert_eq!(consumption.deferred_by_request_limit, OVER_LIMIT);
    assert!(
        !consumption.completion_metrics.iter().any(|(_, reason)| {
            *reason == AutoLifecycleDeleteCompletionReason::MalformedReceipt
        }),
        "receipts past the request cap must not be parsed"
    );
    assert_eq!(
        consumption.acknowledged_receipt_ids.len(),
        AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE
    );
    assert_eq!(
        consumption.deferred_by_batch_limit,
        AUTO_LIFECYCLE_DELETE_COMPLETION_REQUEST_LIMIT
            - AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ownership_evidence_deferral_expires_into_acknowledgement() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;
    // Started with no active node and a placement change older than the grace:
    // nothing repopulates active_node_id once the runtime is gone, so the
    // deferral has to terminate.
    unplace_after_pod_teardown(&mut *db.pool.acquire().await?, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the started row unplaces")?;
    aged::placement_changed_interval_ago(
        &db.pool,
        sandbox_id,
        AUTO_LIFECYCLE_DELETE_COMPLETION_OWNERSHIP_GRACE + std::time::Duration::from_secs(60),
    )
    .await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption = consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            AutoLifecycleDeleteReceiptId::generate(),
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    tx.commit().await?;

    assert_eq!(
        consumption.completion_metrics,
        vec![(
            AutoLifecycleDeleteCompletionDisposition::AcknowledgedNoop,
            AutoLifecycleDeleteCompletionReason::OwnershipEvidenceExpired,
        )]
    );
    assert_eq!(consumption.acknowledged_receipt_ids.len(), 1);
    // Weak evidence never authorizes the delete; the row is left for orphan
    // reconciliation.
    assert!(sandbox_exists(&db.pool, sandbox_id).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn receipt_consumption_bounds_lock_waits_for_the_publication() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let route_activation_id = seed_active_sandbox(&db.pool, sandbox_id, node_id).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    consume_auto_lifecycle_delete_completions(
        &mut tx,
        node_id,
        &[completion(
            AutoLifecycleDeleteReceiptId::generate(),
            sandbox_id,
            FIRST_GENERATION,
            route_activation_id,
            matching_policy_fingerprint(),
        )],
    )
    .await?;
    // pg_settings reports lock_timeout in milliseconds. The finalize path holds
    // the batch's row locks with plain UPDATE/DELETE statements, so an unbounded
    // wait there stalls the whole node publication.
    let lock_timeout =
        sqlx::query_scalar::<_, String>(sql!("SELECT setting FROM pg_settings WHERE name = $1"))
            .bind("lock_timeout")
            .fetch_one((&mut tx).into_sqlx())
            .await?;
    tx.commit().await?;

    assert_eq!(
        lock_timeout,
        AUTO_LIFECYCLE_DELETE_COMPLETION_LOCK_TIMEOUT
            .as_millis()
            .to_string()
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn duplicate_sandbox_receipts_do_not_consume_batch_budget() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_ids = (1..=AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE)
        .map(|value| SandboxId::from_uuid(uuid::Uuid::from_u128(value as u128)))
        .collect::<Vec<_>>();
    let completions = sandbox_ids
        .iter()
        .copied()
        .flat_map(|sandbox_id| {
            let count = if Some(&sandbox_id) == sandbox_ids.first() {
                2
            } else {
                1
            };
            std::iter::repeat_with(move || {
                completion(
                    AutoLifecycleDeleteReceiptId::generate(),
                    sandbox_id,
                    7,
                    SandboxActivationAttemptId::new(),
                    matching_policy_fingerprint(),
                )
            })
            .take(count)
        })
        .collect::<Vec<_>>();

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &completions).await?;
    tx.commit().await?;

    assert_eq!(
        consumption.acknowledged_receipt_ids.len(),
        AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE
    );
    assert_eq!(consumption.deferred_by_batch_limit, 0);
    assert!(consumption.completion_metrics.contains(&(
        AutoLifecycleDeleteCompletionDisposition::Deferred,
        AutoLifecycleDeleteCompletionReason::DuplicateSandboxReceipt,
    )));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_receipts_for_a_displaced_sandbox_count_against_the_budget() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let displaced_sandbox = SandboxId::new();
    let completions = (0..AUTO_LIFECYCLE_DELETE_COMPLETION_BATCH_SIZE)
        .map(|_| SandboxId::new())
        .chain([displaced_sandbox, displaced_sandbox])
        .map(|sandbox_id| {
            completion(
                AutoLifecycleDeleteReceiptId::generate(),
                sandbox_id,
                7,
                SandboxActivationAttemptId::new(),
                matching_policy_fingerprint(),
            )
        })
        .collect::<Vec<_>>();

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let consumption =
        consume_auto_lifecycle_delete_completions(&mut tx, NodeId::new(), &completions).await?;
    tx.commit().await?;

    // Neither receipt for the displaced sandbox was evaluated, so both belong to
    // the budget that turned them away rather than to each other.
    assert_eq!(consumption.deferred_by_batch_limit, 2);
    assert!(!consumption.completion_metrics.contains(&(
        AutoLifecycleDeleteCompletionDisposition::Deferred,
        AutoLifecycleDeleteCompletionReason::DuplicateSandboxReceipt,
    )));
    Ok(())
}
