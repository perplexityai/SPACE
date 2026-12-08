//! [`get`]'s restore attempt count, and the debug view's activation lease and
//! materialization stamp, read what their production writers store.

use pplx_space_db_test_fixtures::insert_ready_worker_node;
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

#[tokio::test(flavor = "current_thread")]
async fn active_execution_status_and_fences_respect_null_lease_placement_and_live_ip() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, None, "creating").await?;
    let sandbox_id = SandboxId::from_uuid(id);
    let node_a = NodeId::new();
    let node_b = NodeId::new();
    insert_ready_worker_node(pool, node_a).await?;
    insert_ready_worker_node(pool, node_b).await?;
    let handle = Db::from(pool.clone());
    let mut tx = handle.begin().await?;
    row_locks::lock_id(&mut tx, sandbox_id)
        .await?
        .ok_or("sandbox row must exist")?;
    let generation = claim::mint_generation(&mut tx, sandbox_id).await?;
    claim::insert_creating_claim(&mut tx, sandbox_id, generation, "pod-status", "sandboxes")
        .await?
        .ok_or("claim must insert")?;
    tx.commit().await?;

    let status_flags = || async {
        let s = crate::k8s_executions::active_execution_status(pool, sandbox_id, 300)
            .await?
            .ok_or("active execution must exist")?;
        TestResult::Ok((s.pod_node_placed, s.activation_attempt_live))
    };
    assert_eq!(status_flags().await?, (false, false));

    // Target-pinned without active placement stays `pod_node_placed = false`;
    // matching `on_node` active placement reports `true`, and mismatched active
    // vs target or `unplaced` status reports `false`.
    for (placement, active, target, expected_placed) in [
        ("unplaced", None, Some(node_a), false),
        ("unplaced", Some(node_a), None, false),
        ("on_node", Some(node_a), None, true),
        ("on_node", Some(node_a), Some(node_a), true),
        ("on_node", Some(node_a), Some(node_b), false),
    ] {
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement = $2, active_node_id = $3, target_node_id = $4
              WHERE id = $1"
        ))
        .bind(id)
        .bind(placement)
        .bind(active)
        .bind(target)
        .execute(pool)
        .await?;
        assert_eq!(status_flags().await?.0, expected_placed);
    }

    // Non-space ASCII and Unicode whitespace in `pod_uid` decode as `None` in
    // `active_execution` / `active_execution_status` and stay compatible with
    // `claim_attempt_initializing_route` (leaving `\u{00a0}` stored for the
    // claim below).
    for blank_uid in ["\t\n", "\u{00a0}"] {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET pod_uid = $3 WHERE sandbox_id = $1 AND generation = $2"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .bind(blank_uid)
        .execute(pool)
        .await?;
        let active = crate::k8s_executions::active_execution(pool, sandbox_id, 300)
            .await?
            .ok_or("active execution must exist")?;
        assert!(!active.pod_materialized && active.pod_uid.is_none());
        assert_eq!(
            crate::k8s_executions::active_execution_status(pool, sandbox_id, 300)
                .await?
                .ok_or("active execution must exist")?
                .pod_uid,
            None
        );
    }

    // `activation_attempt_live` requires a non-NULL, unexpired DB-clock lease,
    // matching `lock_attempt_owner`.
    let attempt = SandboxActivationAttemptId::new();
    let mut tx = handle.begin().await?;
    activation_fence::claim_attempt_initializing_route(
        &mut tx, sandbox_id, generation, attempt, "started", 60,
    )
    .await?
    .ok_or("claim must take fence")?;
    tx.commit().await?;
    assert!(status_flags().await?.1);

    for clear_or_expire in [
        sql!(
            "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NULL WHERE sandbox_id = $1 AND generation = $2"
        ),
        sql!(
            "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1 AND generation = $2"
        ),
    ] {
        sqlx::query(clear_or_expire)
            .bind(sandbox_id)
            .bind(generation)
            .execute(pool)
            .await?;
        assert!(!status_flags().await?.1);
    }

    // A legacy IP-only `running` row refuses `finish_missing_pod_generation_pod_uid`
    // without a matching `(expected_pod_ip, expected_updated_at)` fence, and
    // retires once both match.
    assert!(
        materialize::record_pod_metadata(pool, sandbox_id, generation, None, Some("10.0.0.9"))
            .await?
    );
    let ip_only_ts = crate::k8s_executions::active_execution_status(pool, sandbox_id, 300)
        .await?
        .ok_or("IP-only execution must exist")?
        .updated_at;
    for (exp_ip, exp_ts) in [
        (None, None),
        (None, Some(ip_only_ts)),
        (Some("10.0.0.9"), None),
        (Some("10.0.0.8"), Some(ip_only_ts)),
        (
            Some("10.0.0.9"),
            Some(ip_only_ts - time::Duration::MICROSECOND),
        ),
    ] {
        assert!(
            !crate::k8s_executions::retire::finish_missing_pod_generation_pod_uid(
                pool,
                sandbox_id,
                generation,
                None,
                exp_ip,
                exp_ts,
                std::time::Duration::from_secs(300),
                "forgotten",
            )
            .await?
        );
    }
    assert!(
        crate::k8s_executions::retire::finish_missing_pod_generation_pod_uid(
            pool,
            sandbox_id,
            generation,
            None,
            Some("10.0.0.9"),
            Some(ip_only_ts),
            std::time::Duration::from_secs(300),
            "forgotten",
        )
        .await?
    );

    // Mint a fresh generation to verify `record_pod_metadata_on_node` fences
    // against stale/cleared `pod_ip` when `expected_updated_at = None` and
    // against mismatched `expected_pod_uid`.
    let mut tx = handle.begin().await?;
    row_locks::lock_id(&mut tx, sandbox_id)
        .await?
        .ok_or("sandbox row must exist")?;
    let g2 = claim::mint_generation(&mut tx, sandbox_id).await?;
    claim::insert_creating_claim(&mut tx, sandbox_id, g2, "pod-status-2", "sandboxes")
        .await?
        .ok_or("second claim must insert")?;
    tx.commit().await?;
    assert!(
        materialize::record_pod_metadata(pool, sandbox_id, g2, Some("uid-live"), Some("10.0.0.9"),)
            .await?
    );
    let live_ts = crate::k8s_executions::active_execution_status(pool, sandbox_id, 300)
        .await?
        .ok_or("second active execution must exist")?
        .updated_at;
    for (exp_uid, exp_ts, new_uid, new_ip) in [
        (Some("uid-live"), None, Some("uid-live"), None),
        (Some("uid-live"), None, Some("uid-live"), Some("10.0.0.8")),
        (Some("uid-live"), None, Some("uid-replacement"), None),
        (
            Some("uid-wrong"),
            Some(live_ts - time::Duration::MICROSECOND),
            Some("uid-live"),
            Some("10.0.0.9"),
        ),
    ] {
        assert!(
            !materialize::record_pod_metadata_on_node(
                pool,
                sandbox_id,
                g2,
                exp_uid,
                exp_ts,
                new_uid,
                new_ip,
                Some("node-stale"),
            )
            .await?
        );
    }
    let after = crate::k8s_executions::active_execution_status(pool, sandbox_id, 300)
        .await?
        .ok_or("active execution must survive refused writes")?;
    assert_eq!(after.state, "running");
    assert_eq!(after.pod_ip.as_deref(), Some("10.0.0.9"));
    Ok(())
}
