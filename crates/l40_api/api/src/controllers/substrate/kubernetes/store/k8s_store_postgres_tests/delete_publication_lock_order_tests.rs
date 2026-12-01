use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxActivationAttemptId;

use super::node_registration_tests::insert_node_row;
use super::*;
use crate::controllers::substrate::{ObservedPod, RecordedExecution};
use pplx_space_internal_api_server::{proto::PublishedSandboxState, publish_sandbox_states};
use pplx_space_k8s_ids::PodName;

#[tokio::test]
async fn unfenced_teardown_and_activation_completion_do_not_deadlock() -> TestResult {
    let fixture = postgres_store_with_max_connections(4).await?;
    let pool = &fixture.pool;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let attempt = SandboxActivationAttemptId::new();
    insert_sandbox(pool, sandbox_id, "paused").await?;
    insert_node_row(
        pool,
        node_id,
        "10.0.0.99",
        SubstrateKind::Kubernetes,
        "ready",
    )
    .await?;
    let mut placement = pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *placement, sandbox_id, node_id)
        .await?;
    placement.commit().await?;
    // The activation's claim fences the execution and publishes its route; the
    // pod then reports its UID and IP, which makes the execution `running`.
    let generation = fixture
        .store
        .begin_activation_execution_row(sandbox_id, attempt, SandboxTransitionTargetState::Started)
        .await?
        .generation;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("pod-uid"),
            Some("10.0.0.123"),
            None,
        )
        .await?
        .ok_or("the pod metadata wrote the activated execution")?;

    // A BEFORE UPDATE row trigger runs after Postgres has locked the execution
    // tuple but before the publication can project the sandbox row.
    sqlx::raw_sql(
        "CREATE FUNCTION pause_activation_completion() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(14701);
             RETURN NEW;
         END $$;
         CREATE TRIGGER pause_activation_completion BEFORE UPDATE OF activation_attempt_id
         ON sandbox_k8s_executions FOR EACH ROW
         WHEN (OLD.activation_attempt_id IS NOT NULL AND NEW.activation_attempt_id IS NULL)
         EXECUTE FUNCTION pause_activation_completion();",
    )
    .execute(pool)
    .await?;
    let mut gate = pool.begin().await?;
    let gate_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(14701)"
    ))
    .fetch_one(&mut *gate)
    .await?;
    let mut publisher = pplx_space_postgres_pool::Db::from(pool.clone())
        .begin()
        .await?;
    let publisher_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(pplx_space_postgres_pool::Executor::into_sqlx(
            &mut publisher,
        ))
        .await?;
    let publish = tokio::spawn(async move {
        let report = PublishedSandboxState {
            sandbox_id: sandbox_id.to_string(),
            present: true,
            status: Some("started".to_owned()),
            transition_receipt: Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
                id: Uuid::now_v7().to_string(),
                kind: "activation_completed".to_owned(),
                target_state: "started".to_owned(),
                execution_generation: generation,
                activation_attempt_id: Some(attempt.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        publish_sandbox_states(&mut publisher, node_id, &[report]).await?;
        publisher.commit().await?;
        TestResult::Ok(())
    });
    wait_until_blocked_by(pool, gate_pid).await?;
    let teardown = async {
        // DELETE commits its intent before it can tear down the execution.
        // The publication's statement has already read the preceding state.
        let mut intent = pool.begin().await?;
        pplx_space_sandbox_store::delete::mark_deleting(&mut *intent, sandbox_id).await?;
        intent.commit().await?;
        fixture
            .store
            .forget_pod_tracking(sandbox_id, PlacementClock::Bump)
            .await?;
        TestResult::Ok(())
    };
    let release = async {
        wait_until_blocked_by(pool, publisher_pid).await?;
        gate.rollback().await?;
        TestResult::Ok(())
    };
    let (teardown_result, release_result) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(teardown, release)
    })
    .await?;
    release_result?;
    let publish_result = tokio::time::timeout(Duration::from_secs(10), publish).await??;
    assert!(
        teardown_result.is_ok() && publish_result.is_ok(),
        "teardown={teardown_result:?}, publish={publish_result:?}"
    );
    let row = execution_by_generation_row(pool, sandbox_id, generation).await?;
    assert!(!row.active, "teardown must finish the execution");
    assert_eq!(row.lifecycle, "deleting");
    Ok(())
}

/// With `ActivationClientAttribution::Disabled`, `backfill_missing_pod_uid` locks
/// only `sandbox_k8s_executions` while `forget_missing_pod_tracking_if_unchanged`
/// locks `sandboxes` then `sandbox_k8s_executions` (`lock_tracked_pod_in`).
/// Stale missing-pod cleanup must serialize on the execution row `FOR UPDATE`
/// lock and refuse retirement once `pod_uid` is backfilled.
#[tokio::test]
async fn missing_pod_cleanup_serializes_with_unattributed_pod_uid_backfill() -> TestResult {
    let fixture = postgres_store_with_max_connections(5).await?;
    let pool = &fixture.pool;
    let store = K8sStore::new(
        pool.clone(),
        "space".to_string(),
        crate::controllers::substrate::ActivationClientAttribution::Disabled,
    );
    let sandbox_id = SandboxId::new();
    let attempt = SandboxActivationAttemptId::new();
    insert_sandbox(pool, sandbox_id, "started").await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
            sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_ip,
            active, state, activation_attempt_id, activation_attempt_expires_at,
            activation_attempt_target_state, route_activation_id
         ) VALUES ($1, 1, 'sandbox-pod-g1', 'space', NULL, '10.0.0.42',
                   TRUE, 'running', $2, NOW() + INTERVAL '5 minutes', 'started', $2)"
    ))
    .bind(sandbox_id)
    .bind(attempt)
    .execute(pool)
    .await?;

    let observed_before_backfill = store.active_execution_status(sandbox_id).await?.unwrap();
    assert!(observed_before_backfill.pod_uid.is_none());

    sqlx::raw_sql(
        "CREATE FUNCTION pause_pod_uid_backfill() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock(14702); RETURN NEW; END $$;
         CREATE TRIGGER pause_pod_uid_backfill BEFORE UPDATE OF pod_uid
         ON sandbox_k8s_executions FOR EACH ROW
         WHEN (OLD.pod_uid IS NULL AND NEW.pod_uid IS NOT NULL)
         EXECUTE FUNCTION pause_pod_uid_backfill();",
    )
    .execute(pool)
    .await?;
    let mut gate = pool.begin().await?;
    let gate_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(14702)"
    ))
    .fetch_one(&mut *gate)
    .await?;

    let store_for_backfill = store.clone();
    let identity = ExecutionIdentity {
        pod_name: PodName::parse("sandbox-pod-g1")?,
        generation: Some(1),
        activation_attempt_id: Some(attempt),
        recorded: RecordedExecution::Read {
            pod_uid: None,
            route_activation_id: Some(attempt),
        },
        pod: ObservedPod::Unobserved,
    };
    let backfill = tokio::spawn(async move {
        store_for_backfill
            .backfill_missing_pod_uid(sandbox_id, &identity, "materialized-pod-uid", None)
            .await
    });
    wait_until_blocked_by(pool, gate_pid).await?;
    let backfill_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pid FROM pg_stat_activity
          WHERE datname = current_database() AND wait_event_type = 'Lock'
            AND $1 = ANY(pg_blocking_pids(pid))"
    ))
    .bind(gate_pid)
    .fetch_one(pool)
    .await?;

    let store_for_cleanup = store.clone();
    let cleanup = tokio::spawn(async move {
        store_for_cleanup
            .forget_missing_pod_tracking_if_unchanged(sandbox_id, &observed_before_backfill, None)
            .await
    });
    wait_until_blocked_by(pool, backfill_pid).await?;
    gate.rollback().await?;

    let filled = tokio::time::timeout(Duration::from_secs(10), backfill).await???;
    let outcome = tokio::time::timeout(Duration::from_secs(10), cleanup).await???;
    assert!(filled);
    assert_eq!(outcome, PodTrackingCleanup::ExecutionChanged);
    let row = execution_by_generation_row(pool, sandbox_id, 1).await?;
    assert!(row.active);
    assert_eq!(row.pod_uid.as_deref(), Some("materialized-pod-uid"));

    let mut idle = store.active_execution_status(sandbox_id).await?.unwrap();
    idle.activation_attempt_id = None;
    let mut stale_route = store.active_execution_status(sandbox_id).await?.unwrap();
    stale_route.route_activation_id = None;
    for stale in [&idle, &stale_route] {
        let uid = Some("materialized-pod-uid");
        let out = store
            .forget_missing_pod_tracking_if_unchanged(sandbox_id, stale, uid)
            .await?;
        assert_eq!(out, PodTrackingCleanup::ExecutionChanged);
    }

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = NULL, \
         activation_attempt_expires_at = NULL, activation_attempt_target_state = NULL \
         WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let running = store.active_execution_status(sandbox_id).await?.unwrap();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET state = 'recovery_failed' WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let uid = Some("materialized-pod-uid");
    let out = store
        .forget_missing_pod_tracking_if_unchanged(sandbox_id, &running, uid)
        .await?;
    assert_eq!(out, PodTrackingCleanup::ExecutionChanged);
    let recovered_row = execution_by_generation_row(pool, sandbox_id, 1).await?;
    assert!(recovered_row.active && recovered_row.state == "recovery_failed");
    Ok(())
}
