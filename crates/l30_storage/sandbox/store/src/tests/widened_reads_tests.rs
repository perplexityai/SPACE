//! [`get`]'s restore attempt count, and the debug view's activation lease and
//! materialization stamp, read what their production writers store.

use pplx_space_durations::PositiveDuration;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxActivationAttemptId;

use super::*;
use crate::k8s_executions::{activation_fence, claim, materialize};
use crate::{debug_reads, drain, restore_dispatch_fence, row_locks};

/// Each failed evacuation restore the retry backoff records raises the count
/// `get` returns, from the zero every row starts at.
#[tokio::test(flavor = "current_thread")]
async fn get_reads_the_restore_attempt_count_the_backoff_records() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let id = insert_sandbox(&db.pool, None, "suspended").await?;
    let sandbox_id = SandboxId::from_uuid(id);
    let attempts = || async {
        TestResult::Ok(
            get(&db.pool, sandbox_id)
                .await?
                .ok_or("the row must exist")?
                .restore_attempt_count,
        )
    };
    assert_eq!(attempts().await?, 0);

    // The evacuation marker the backoff is guarded on, as an evacuation's
    // suspend leaves it.
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    let second =
        PositiveDuration::new(std::time::Duration::from_secs(1)).ok_or("a non-zero backoff")?;
    for expected in 1..=2 {
        assert_eq!(
            drain::schedule_restore_retry(&db.pool, sandbox_id, second, second).await?,
            Some(expected)
        );
        assert_eq!(attempts().await?, expected);
    }
    Ok(())
}

/// An activation's claim and a recorded pod each reach the debug view's
/// execution. The unclaimed read rules out `created_at` and `updated_at`,
/// which are never NULL, in place of the stamp or the lease expiry. The
/// test also fences the execution, so the fence expires with the lease,
/// and clears the fence as the Wake's dispatch does, so the last read
/// shows that the lease expiry isn't the fence's and that the stamp
/// survives the dispatch's own `updated_at` write.
#[tokio::test(flavor = "current_thread")]
async fn debug_executions_read_the_activation_lease_and_the_materialization_stamp() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::from_uuid(insert_sandbox(&db.pool, None, "restoring").await?);
    let handle = Db::from(db.pool.clone());
    let attempt = SandboxActivationAttemptId::new();
    let token = Uuid::now_v7();

    let mut tx = handle.begin().await?;
    row_locks::lock_id(&mut tx, sandbox_id)
        .await?
        .ok_or("the row must exist")?;
    let generation = claim::mint_generation(&mut tx, sandbox_id).await?;
    claim::insert_creating_claim(&mut tx, sandbox_id, generation, "pod-widened", "sandboxes")
        .await?
        .ok_or("the first claim must insert")?;
    let unclaimed = debug_reads::executions(&mut tx, sandbox_id).await?;
    assert_eq!(
        unclaimed
            .iter()
            .map(|row| (
                row.pod_materialized_at,
                row.activation_attempt_expires_at,
                row.activation_attempt_target_state.clone()
            ))
            .collect::<Vec<_>>(),
        [(None, None, None)]
    );
    activation_fence::claim_attempt_initializing_route(
        &mut tx, sandbox_id, generation, attempt, "started", 60,
    )
    .await?
    .ok_or("the claim must take the fence")?;
    assert!(
        restore_dispatch_fence::fence_unsent_user_restore(&mut tx, sandbox_id, token, 60).await?
    );
    tx.commit().await?;
    assert!(
        materialize::record_pod_metadata(&db.pool, sandbox_id, generation, Some("uid-w"), None)
            .await?
    );

    let [fenced] = <[_; 1]>::try_from(debug_reads::executions(&db.pool, sandbox_id).await?)
        .map_err(|rows| format!("one execution, got {rows:?}"))?;
    let stamped = fenced
        .pod_materialized_at
        .ok_or("the recorded pod stamps the execution")?;
    let expires_at = fenced
        .activation_attempt_expires_at
        .ok_or("the claim leases the attempt")?;
    assert!(expires_at > stamped, "a 60 s lease outlasts the stamp");
    assert_eq!(
        fenced.activation_attempt_target_state.as_deref(),
        Some("started")
    );

    let mut tx = handle.begin().await?;
    restore_dispatch_fence::clear_for_dispatch(&mut tx, sandbox_id).await?;
    tx.commit().await?;
    let [dispatched] = <[_; 1]>::try_from(debug_reads::executions(&db.pool, sandbox_id).await?)
        .map_err(|rows| format!("one execution, got {rows:?}"))?;
    assert_eq!(dispatched.pod_materialized_at, Some(stamped));
    assert_eq!(dispatched.activation_attempt_expires_at, Some(expires_at));
    Ok(())
}
