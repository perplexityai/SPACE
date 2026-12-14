//! Mutual exclusion between `pplx_space_sandbox_store::memory_drop::seal` (and
//! committed disk pins) and `K8sStore` execution claims across all three
//! real-Postgres interleavings: `seal -> claim`, `open claim -> seal`, and
//! `open seal -> claim`.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sandbox_store::memory_drop::{self, MemoryDropRefusal};
use uuid::Uuid;

use super::*;

async fn seed_droppable_suspended_sandbox(
    pool: &PgPool,
) -> TestResult<(SandboxId, LocalArtifactId)> {
    let sandbox_id = SandboxId::new();
    let artifact_id = LocalArtifactId::from_uuid(Uuid::now_v7());
    let target_node_id = NodeId::new();
    let snapshot_id = SnapshotId::from_uuid(Uuid::now_v7());

    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement,
             target_node_id, network_policy_generation,
             current_local_artifact_id, current_local_artifact_kind,
             current_local_artifact_origin)
         VALUES ($1, $2::UUID, $3::UUID, $4, 'suspended', 'unplaced',
                 $5, 1, $6, 'full', 'suspend')"
    ))
    .bind(sandbox_id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(target_node_id)
    .bind(artifact_id)
    .execute(pool)
    .await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name,
             state, active, terminated_at)
         VALUES ($1, 1, $2, 'space-sandboxes', $3, 'terminated', FALSE,
                 NOW() - INTERVAL '1 hour')"
    ))
    .bind(sandbox_id)
    .bind(format!("sbx-{sandbox_id}-g1"))
    .bind(format!("worker-gone-{sandbox_id}"))
    .execute(pool)
    .await?;

    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'full', 'ready', NOW() - INTERVAL '1 hour', $3,
                 'full', 'suspend', $4::UUID)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(artifact_id)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;

    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3::UUID)"
    ))
    .bind(snapshot_id)
    .bind(format!(
        "s3://space-test/{sandbox_id}/{snapshot_id}?region=us-east-1"
    ))
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;

    Ok((sandbox_id, artifact_id))
}

async fn active_execution_count(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<i64> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

fn assert_timeout_matches(actual: &SubstrateError, expected: &SubstrateError) {
    match (actual, expected) {
        (
            SubstrateError::Timeout {
                message: actual_msg,
                phase: actual_phase,
            },
            SubstrateError::Timeout {
                message: expected_msg,
                phase: expected_phase,
            },
        ) => {
            assert_eq!(actual_msg, expected_msg);
            assert_eq!(actual_phase, expected_phase);
        }
        _ => panic!("expected {expected:?}, got {actual:?}"),
    }
}

#[tokio::test]
async fn seal_then_claim_and_dropped_then_claim_refuse_without_inserting_execution() -> TestResult {
    let fixture = postgres_store_with_max_connections(4).await?;
    let pool = &fixture.pool;
    let (sandbox_id, _) = seed_droppable_suspended_sandbox(pool).await?;

    let token = Uuid::now_v7();
    let mut seal_tx = pool.begin().await?;
    let candidate = memory_drop::seal(&mut *seal_tx, sandbox_id, token, Duration::from_secs(60))
        .await?
        .expect("droppable suspended row must seal");
    seal_tx.commit().await?;

    // 1. Committed seal -> claim refuses with `memory_drop_in_progress()` and
    //    inserts no active execution row.
    let err = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Suspended,
            None,
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await
        .expect_err("sealed suspended row must refuse execution claim");
    assert_timeout_matches(
        &err,
        &crate::store::restore_lease::memory_drop_in_progress(),
    );
    assert_eq!(active_execution_count(pool, sandbox_id).await?, 0);

    // 2. Committed memory drop (`current_local_artifact_kind = 'disk'`) -> claim
    //    refuses on both `Suspended` and `Restoring`.
    let disk_artifact = LocalArtifactId::from_uuid(Uuid::now_v7());
    assert!(
        memory_drop::commit(pool, sandbox_id, token, &candidate, disk_artifact).await?,
        "sealed row must commit disk pin"
    );
    let dropped_err = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Suspended,
            None,
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await
        .expect_err("memory-dropped suspended row must refuse execution claim");
    assert_timeout_matches(
        &dropped_err,
        &crate::store::restore_lease::memory_dropped_restore_pending(),
    );
    assert_eq!(active_execution_count(pool, sandbox_id).await?, 0);

    let restore_token = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '60 seconds'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(restore_token)
    .execute(pool)
    .await?;
    let restoring_disk_err = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Restoring,
            Some(restore_token),
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await
        .expect_err("disk-pinned restoring row must refuse full-restore execution claim");
    assert_timeout_matches(
        &restoring_disk_err,
        &crate::store::restore_lease::memory_dropped_restore_pending(),
    );
    assert_eq!(active_execution_count(pool, sandbox_id).await?, 0);

    // Non-vacuity check: once pointed back at its full artifact on a clean
    // unsealed row, the exact same claim call succeeds and writes generation 2.
    let (control_id, _) = seed_droppable_suspended_sandbox(pool).await?;
    let claimed = fixture
        .store
        .ensure_active_execution_claim_for_lifecycle(
            control_id,
            SandboxLifecycle::Suspended,
            None,
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await?;
    assert_eq!(claimed.row.generation, 2);
    assert_eq!(active_execution_count(pool, control_id).await?, 1);
    Ok(())
}

#[tokio::test]
async fn open_claim_then_seal_blocks_on_row_lock_and_loses_after_claim_commits() -> TestResult {
    let fixture = postgres_store_with_max_connections(5).await?;
    let pool = &fixture.pool;
    let (sandbox_id, _) = seed_droppable_suspended_sandbox(pool).await?;

    // Pause `ensure_active_execution_claim_for_lifecycle` after it acquires
    // `FOR UPDATE` on `sandboxes` and right as it inserts the active
    // `sandbox_k8s_executions` row, before commit.
    sqlx::raw_sql(
        "CREATE FUNCTION pause_active_execution_insert() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(4242);
             RETURN NEW;
         END $$;
         CREATE TRIGGER pause_active_execution_insert
         BEFORE INSERT ON sandbox_k8s_executions FOR EACH ROW
         WHEN (NEW.active)
         EXECUTE FUNCTION pause_active_execution_insert();",
    )
    .execute(pool)
    .await?;

    let mut gate = pool.begin().await?;
    let gate_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(4242)"
    ))
    .fetch_one(&mut *gate)
    .await?;

    let store = fixture.store.clone();
    let claim_task = tokio::spawn(async move {
        store
            .ensure_active_execution_claim_for_lifecycle(
                sandbox_id,
                SandboxLifecycle::Suspended,
                None,
                Some((
                    SandboxActivationAttemptId::new(),
                    SandboxTransitionTargetState::Started,
                )),
                None,
                None,
            )
            .await
    });
    wait_until_blocked_by(pool, gate_pid).await?;

    let claim_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pid
           FROM pg_stat_activity
          WHERE datname = current_database()
            AND wait_event_type = 'Lock'
            AND $1 = ANY(pg_blocking_pids(pid))"
    ))
    .bind(gate_pid)
    .fetch_one(pool)
    .await?;

    let mut seal_tx = pool.begin().await?;
    let token = Uuid::now_v7();
    let seal_task = tokio::spawn(async move {
        let out =
            memory_drop::seal(&mut *seal_tx, sandbox_id, token, Duration::from_secs(60)).await?;
        seal_tx.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(out)
    });
    wait_until_blocked_by(pool, claim_pid).await?;

    gate.rollback().await?;
    let claimed = tokio::time::timeout(Duration::from_secs(5), claim_task).await???;
    assert_eq!(claimed.row.generation, 2);

    let seal_outcome = tokio::time::timeout(Duration::from_secs(5), seal_task).await???;
    assert_eq!(
        seal_outcome, None,
        "seal must lose once the open execution claim commits"
    );
    assert!(!memory_drop::sealed(pool, sandbox_id).await?);
    assert_eq!(
        memory_drop::refusal(pool, sandbox_id).await?,
        Some(MemoryDropRefusal::Placed)
    );
    assert_eq!(active_execution_count(pool, sandbox_id).await?, 1);
    Ok(())
}

#[tokio::test]
async fn open_seal_then_claim_blocks_on_row_lock_and_refuses_after_seal_commits() -> TestResult {
    let fixture = postgres_store_with_max_connections(4).await?;
    let pool = &fixture.pool;
    let (sandbox_id, _) = seed_droppable_suspended_sandbox(pool).await?;

    let mut seal_tx = pool.begin().await?;
    let seal_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *seal_tx)
        .await?;
    let token = Uuid::now_v7();
    memory_drop::seal(&mut *seal_tx, sandbox_id, token, Duration::from_secs(60))
        .await?
        .expect("droppable suspended row must seal");

    let store = fixture.store.clone();
    let claim_task = tokio::spawn(async move {
        store
            .ensure_active_execution_claim_for_lifecycle(
                sandbox_id,
                SandboxLifecycle::Suspended,
                None,
                Some((
                    SandboxActivationAttemptId::new(),
                    SandboxTransitionTargetState::Started,
                )),
                None,
                None,
            )
            .await
    });
    wait_until_blocked_by(pool, seal_pid).await?;

    seal_tx.commit().await?;
    let err = tokio::time::timeout(Duration::from_secs(5), claim_task)
        .await??
        .expect_err("claim blocked on open seal must refuse once seal commits");
    assert_timeout_matches(
        &err,
        &crate::store::restore_lease::memory_drop_in_progress(),
    );
    assert!(memory_drop::sealed(pool, sandbox_id).await?);
    assert_eq!(active_execution_count(pool, sandbox_id).await?, 0);
    Ok(())
}
