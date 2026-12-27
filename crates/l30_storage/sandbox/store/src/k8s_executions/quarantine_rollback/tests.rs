use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxId, SandboxTransitionReceiptKind,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::super::ownership_test_fixture::{
    SeededExecution, execution_key_share_blocked, execution_state, execution_version,
    insert_execution, insert_sandbox, sandbox_key_share_blocked,
};
use super::{
    ActivationRollbackCandidateRow, LOCK_ACTIVATION_ROLLBACK_CANDIDATES,
    lock_activation_rollback_candidates, retire_rolled_back_execution,
};
use crate::ingest::TRANSITION_RECEIPT_RECORD_COLUMNS;

/// The statement reads the receipts in the publish path's recordset shape:
/// its `jsonb_to_recordset` column list is ingest's, column for column.
#[test]
fn the_receipt_recordset_columns_are_ingests() {
    let (_, recordset) = LOCK_ACTIVATION_ROLLBACK_CANDIDATES
        .split_once("AS input(")
        .expect("the statement reads a recordset");
    let (column_list, _) = recordset.split_once(')').expect("the column list closes");
    let columns = |list: &str| {
        list.split(',')
            .map(|column| column.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        columns(column_list),
        columns(TRANSITION_RECEIPT_RECORD_COLUMNS)
    );
}

/// A registered worker node.
async fn insert_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    Ok(node_id)
}

/// A sandbox in `lifecycle` active on `node_id`, with an active execution at
/// generation 4 holding a fresh activation attempt.
async fn seed(
    pool: &PgPool,
    node_id: NodeId,
    lifecycle: &str,
) -> TestResult<(SandboxId, SeededExecution, SandboxActivationAttemptId)> {
    let sandbox_id = insert_sandbox(pool, lifecycle).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(pool)
    .await?;
    let execution = insert_execution(pool, sandbox_id, 4, "running", true, None).await?;
    let attempt = SandboxActivationAttemptId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = $2 WHERE id = $1"
    ))
    .bind(execution.id)
    .bind(attempt)
    .execute(pool)
    .await?;
    Ok((sandbox_id, execution, attempt))
}

fn receipt(
    sandbox_id: SandboxId,
    receipt_id: SandboxCleanupEpisodeId,
    generation: i64,
    attempt: SandboxActivationAttemptId,
) -> serde_json::Value {
    serde_json::json!({
        "sandbox_id": sandbox_id.as_uuid(),
        "published_lifecycle": "stopped",
        "transition_receipt_id": receipt_id.as_uuid(),
        "transition_receipt_kind": "activation_rollback",
        "transition_receipt_target_state": "stopped",
        "transition_receipt_execution_generation": generation,
        "transition_receipt_reason_code": "activation_failed",
        "transition_receipt_activation_attempt_id": attempt.as_uuid(),
        "failure_reason": "boot failed",
    })
}

#[tokio::test(flavor = "current_thread")]
async fn lock_activation_rollback_candidates_locks_the_sandbox_and_its_fenced_execution()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_node(pool).await?;
    let (fenced, fenced_execution, fenced_attempt) = seed(pool, node_id, " Starting").await?;
    let (stale, stale_execution, _) = seed(pool, node_id, "starting").await?;
    let (quarantined, quarantined_execution, quarantined_attempt) =
        seed(pool, node_id, "quarantined").await?;
    let (wrong_generation, wrong_generation_execution, wrong_generation_attempt) =
        seed(pool, node_id, "starting").await?;
    let (unpublished, unpublished_execution, unpublished_attempt) =
        seed(pool, node_id, "starting").await?;
    let (untargeted, untargeted_execution, untargeted_attempt) =
        seed(pool, node_id, "starting").await?;
    let (retired, retired_execution, retired_attempt) = seed(pool, node_id, "starting").await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET active = FALSE, state = 'replaced', terminated_at = NOW()
          WHERE id = $1"
    ))
    .bind(retired_execution.id)
    .execute(pool)
    .await?;
    let mut unpublished_receipt = receipt(
        unpublished,
        SandboxCleanupEpisodeId::new(),
        4,
        unpublished_attempt,
    );
    unpublished_receipt["published_lifecycle"] = "started".into();
    let mut untargeted_receipt = receipt(
        untargeted,
        SandboxCleanupEpisodeId::new(),
        4,
        untargeted_attempt,
    );
    untargeted_receipt["published_lifecycle"] = "started".into();
    untargeted_receipt["transition_receipt_target_state"] = "started".into();
    let receipt_id = SandboxCleanupEpisodeId::new();
    let rows = serde_json::Value::Array(vec![
        receipt(fenced, receipt_id, 4, fenced_attempt),
        // The losing cases: another activation attempt of the same
        // generation, and an excluded lifecycle. Neither is selected or
        // locked.
        receipt(
            stale,
            SandboxCleanupEpisodeId::new(),
            4,
            SandboxActivationAttemptId::new(),
        ),
        receipt(
            quarantined,
            SandboxCleanupEpisodeId::new(),
            4,
            quarantined_attempt,
        ),
        // Another generation, a published lifecycle that is not the target,
        // a target outside the converging states, and a retired execution.
        receipt(
            wrong_generation,
            SandboxCleanupEpisodeId::new(),
            3,
            wrong_generation_attempt,
        ),
        unpublished_receipt,
        untargeted_receipt,
        receipt(retired, SandboxCleanupEpisodeId::new(), 4, retired_attempt),
    ]);

    let mut tx = pool.begin().await?;
    let candidates = lock_activation_rollback_candidates(
        &mut *tx,
        node_id,
        rows.clone(),
        SandboxTransitionReceiptKind::ActivationRollback,
        "stopped",
    )
    .await?;
    assert_eq!(
        candidates,
        [ActivationRollbackCandidateRow {
            sandbox_id: fenced,
            receipt_id,
            execution_generation: 4,
            activation_attempt_id: fenced_attempt,
            target_state: "stopped".to_string(),
            reason_code: "activation_failed".to_string(),
            prior_lifecycle: "starting".to_string(),
            failure_message: Some("boot failed".to_string()),
            stay_stopped_upgrade: false,
            first_execution: true,
        }]
    );
    // `FOR UPDATE OF s, execution`: both rows, so that even a key-share lock
    // waits on each.
    assert!(sandbox_key_share_blocked(pool, fenced).await?);
    assert!(execution_key_share_blocked(pool, fenced_execution.id).await?);
    for (sandbox_id, execution) in [
        (stale, &stale_execution),
        (quarantined, &quarantined_execution),
        (wrong_generation, &wrong_generation_execution),
        (unpublished, &unpublished_execution),
        (untargeted, &untargeted_execution),
        (retired, &retired_execution),
    ] {
        assert!(!sandbox_key_share_blocked(pool, sandbox_id).await?);
        assert!(!execution_key_share_blocked(pool, execution.id).await?);
    }
    tx.commit().await?;
    assert!(!sandbox_key_share_blocked(pool, fenced).await?);
    assert!(!execution_key_share_blocked(pool, fenced_execution.id).await?);

    // Another receipt kind, or another node, selects nothing.
    let mut tx = pool.begin().await?;
    for (node, kind) in [
        (node_id, SandboxTransitionReceiptKind::QuarantineRecovery),
        (
            NodeId::new(),
            SandboxTransitionReceiptKind::ActivationRollback,
        ),
    ] {
        let candidates =
            lock_activation_rollback_candidates(&mut *tx, node, rows.clone(), kind, "stopped")
                .await?;
        assert!(candidates.is_empty());
    }
    tx.rollback().await?;
    Ok(())
}

/// A candidate is a stay-stopped upgrade's only when its execution records a
/// runtime upgrade and its claim targets the state the caller names: a
/// recorded upgrade under another target, or that target with nothing
/// recorded, isn't one.
#[tokio::test(flavor = "current_thread")]
async fn a_candidate_is_a_stay_stopped_upgrade_only_with_its_record_and_target() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_node(pool).await?;
    let mut rows = Vec::new();
    let mut expected = Vec::new();
    for (recorded, claim_target, stay_stopped) in [
        (true, "stopped", true),
        (true, "started", false),
        (false, "stopped", false),
    ] {
        let (sandbox_id, execution, attempt) = seed(pool, node_id, "stopped").await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET activation_attempt_target_state = $2,
                    runtime_upgrade_operation_id = CASE WHEN $3 THEN $4 END,
                    runtime_upgrade_target_environment_ref = CASE WHEN $3 THEN $5 END,
                    runtime_upgrade_authorization_id = CASE WHEN $3 THEN $6 END
              WHERE id = $1"
        ))
        .bind(execution.id)
        .bind(claim_target)
        .bind(recorded)
        .bind(Uuid::now_v7())
        .bind(format!("sha256:{}", "a".repeat(64)))
        .bind("runtime-environment-test:e1")
        .execute(pool)
        .await?;
        rows.push(receipt(
            sandbox_id,
            SandboxCleanupEpisodeId::new(),
            4,
            attempt,
        ));
        expected.push((sandbox_id, stay_stopped));
    }

    let mut tx = pool.begin().await?;
    let candidates = lock_activation_rollback_candidates(
        &mut *tx,
        node_id,
        serde_json::Value::Array(rows),
        SandboxTransitionReceiptKind::ActivationRollback,
        "stopped",
    )
    .await?;
    tx.rollback().await?;
    let mut flagged: Vec<_> = candidates
        .iter()
        .map(|candidate| (candidate.sandbox_id, candidate.stay_stopped_upgrade))
        .collect();
    flagged.sort_by_key(|(sandbox_id, _)| sandbox_id.as_uuid());
    expected.sort_by_key(|(sandbox_id, _)| sandbox_id.as_uuid());
    assert_eq!(flagged, expected);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn retire_rolled_back_execution_fences_on_the_generation_and_attempt() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_node(pool).await?;
    let (sandbox_id, execution, attempt) = seed(pool, node_id, "starting").await?;
    let before = execution_version(pool, execution.id).await?;

    // The losing cases: another generation, or another attempt of this one.
    assert!(!retire_rolled_back_execution(pool, sandbox_id, 3, "replaced", attempt).await?);
    assert!(
        !retire_rolled_back_execution(
            pool,
            sandbox_id,
            4,
            "replaced",
            SandboxActivationAttemptId::new(),
        )
        .await?
    );
    assert_eq!(execution_version(pool, execution.id).await?, before);

    assert!(retire_rolled_back_execution(pool, sandbox_id, 4, "replaced", attempt).await?);
    assert_eq!(
        execution_state(pool, execution.id).await?,
        (false, "replaced".to_string())
    );
    // Retired, it no longer matches `active`.
    let retired = execution_version(pool, execution.id).await?;
    assert!(!retire_rolled_back_execution(pool, sandbox_id, 4, "suspended", attempt).await?);
    assert_eq!(execution_version(pool, execution.id).await?, retired);
    Ok(())
}

/// Failing a rolled-back create moves only a row still on the reporting node
/// and outside the hold and delete lifecycles, and ends the create: its own
/// finalize, which matches a `creating` row with no node, can no longer
/// publish the sandbox as `started`.
#[tokio::test(flavor = "current_thread")]
async fn fail_rolled_back_create_moves_only_a_row_on_its_node_and_ends_the_create() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_node(pool).await?;
    let other_node = insert_node(pool).await?;
    let read = async |sandbox_id| -> TestResult<(String, Option<NodeId>, Option<NodeId>)> {
        let row = crate::get(pool, sandbox_id).await?.ok_or("no row")?;
        Ok((row.lifecycle, row.active_node_id, row.target_node_id))
    };
    for (lifecycle, reporting_node, fails) in [
        ("creating", node_id, true),
        ("created", node_id, true),
        ("creating", other_node, false),
        ("quarantined", node_id, false),
        ("deleting", node_id, false),
    ] {
        let (sandbox_id, _, attempt) = seed(pool, node_id, lifecycle).await?;
        assert!(retire_rolled_back_execution(pool, sandbox_id, 4, "replaced", attempt).await?);
        let before = read(sandbox_id).await?;
        let mut tx = pool.begin().await?;
        let failed =
            crate::quarantine::fail_rolled_back_create(&mut *tx, reporting_node, sandbox_id)
                .await?;
        tx.commit().await?;
        assert_eq!(failed, fails, "{lifecycle}");
        let expected = if fails {
            ("failed".to_owned(), None, Some(node_id))
        } else {
            before
        };
        assert_eq!(read(sandbox_id).await?, expected, "{lifecycle}");
        if fails {
            assert!(
                !crate::create::finalize_created(
                    pool,
                    sandbox_id,
                    "started",
                    "on_node",
                    Some(node_id),
                    false,
                    None,
                )
                .await?,
                "{lifecycle}"
            );
        }
    }
    Ok(())
}

/// An execution is the sandbox's first when it has no other, or only the
/// generation reserved for a warm-pool slot it never ran.
#[tokio::test(flavor = "current_thread")]
async fn a_candidate_is_the_first_execution_past_a_reserved_generation_only() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_node(pool).await?;
    let (only, _, only_attempt) = seed(pool, node_id, "started").await?;
    let (restarted, _, restarted_attempt) = seed(pool, node_id, "started").await?;
    insert_execution(pool, restarted, 1, "replaced", false, None).await?;

    let reserved = insert_sandbox(pool, "started").await?;
    assert!(
        crate::k8s_executions::claim::retire_pool_reserved_generation(
            pool,
            reserved,
            "sbx-reserved-g1",
            "space-sandboxes",
        )
        .await?
    );
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(reserved)
    .bind(node_id)
    .execute(pool)
    .await?;
    let execution = insert_execution(pool, reserved, 4, "running", true, None).await?;
    let reserved_attempt = SandboxActivationAttemptId::new();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = $2 WHERE id = $1"
    ))
    .bind(execution.id)
    .bind(reserved_attempt)
    .execute(pool)
    .await?;

    let rows = [
        (only, only_attempt),
        (restarted, restarted_attempt),
        (reserved, reserved_attempt),
    ]
    .map(|(id, attempt)| receipt(id, SandboxCleanupEpisodeId::new(), 4, attempt));
    let mut tx = pool.begin().await?;
    let candidates = lock_activation_rollback_candidates(
        &mut *tx,
        node_id,
        serde_json::Value::Array(rows.into()),
        SandboxTransitionReceiptKind::ActivationRollback,
        "stopped",
    )
    .await?;
    tx.rollback().await?;
    let first = |id| {
        candidates
            .iter()
            .find(|candidate| candidate.sandbox_id == id)
            .map(|candidate| candidate.first_execution)
    };
    assert_eq!(
        [first(only), first(restarted), first(reserved)],
        [Some(true), Some(false), Some(true)]
    );
    Ok(())
}
