//! The materialization writes record a pod only on the sandbox's active
//! execution, and the pod metadata write only on the generation the caller
//! names.

use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{
    record_node_name, record_node_name_if_generation_compatible_pod_uid,
    record_node_name_if_generation_pod_uid, record_pod_metadata, record_pod_metadata_if_pod_uid,
};

async fn insert_sandbox(pool: &PgPool) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         VALUES ($1, $2, $3, 'k8s', 'started', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
    active: bool,
    k8s_node_name: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active,
             k8s_node_name)
         VALUES ($1, $2, $3, 'space-sandboxes', $4, $5, $6)"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(format!(
        "pod-{}-g{generation}",
        sandbox_id.as_uuid().simple()
    ))
    .bind(state)
    .bind(active)
    .bind(k8s_node_name)
    .execute(pool)
    .await?;
    Ok(())
}

/// Every execution row of the sandbox, oldest generation first: generation,
/// state, active, pod UID, pod IP, Kubernetes node and whether
/// `pod_materialized_at` is stamped.
type Row = (
    i64,
    String,
    bool,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
);

async fn rows(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Vec<Row>> {
    Ok(sqlx::query_as::<_, Row>(sql!(
        "SELECT generation, state, active, pod_uid, host(pod_ip), k8s_node_name,
                pod_materialized_at IS NOT NULL
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1
          ORDER BY generation"
    ))
    .bind(sandbox_id)
    .fetch_all(pool)
    .await?)
}

fn row(
    generation: i64,
    state: &str,
    active: bool,
    pod: (Option<&str>, Option<&str>),
    k8s_node_name: Option<&str>,
    materialized: bool,
) -> Row {
    (
        generation,
        state.to_string(),
        active,
        pod.0.map(str::to_string),
        pod.1.map(str::to_string),
        k8s_node_name.map(str::to_string),
        materialized,
    )
}

/// The execution's `updated_at`, as text.
async fn updated_at(pool: &PgPool, sandbox_id: SandboxId, generation: i64) -> TestResult<String> {
    Ok(sqlx::query_scalar::<_, String>(sql!(
        "SELECT updated_at::TEXT
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(pool)
    .await?)
}

async fn updated_at_ts(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<time::OffsetDateTime> {
    Ok(sqlx::query_scalar::<_, time::OffsetDateTime>(sql!(
        "SELECT updated_at
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(pool)
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn pod_metadata_is_recorded_only_on_the_active_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool).await?;
    insert_execution(pool, sandbox, 1, "replaced", false, None).await?;
    insert_execution(pool, sandbox, 2, "creating", true, None).await?;
    let before = rows(pool, sandbox).await?;

    // A retired generation and one the sandbox never had are left alone.
    for generation in [1, 3] {
        assert!(!record_pod_metadata(pool, sandbox, generation, Some("uid-2"), None).await?);
        assert_eq!(rows(pool, sandbox).await?, before);
    }

    assert!(record_pod_metadata(pool, sandbox, 2, Some("uid-2"), None).await?);
    let created = vec![
        before[0].clone(),
        row(2, "created", true, (Some("uid-2"), None), None, true),
    ];
    assert_eq!(rows(pool, sandbox).await?, created);
    // An execution already current is not written again.
    assert!(!record_pod_metadata(pool, sandbox, 2, Some("uid-2"), None).await?);
    assert_eq!(rows(pool, sandbox).await?, created);

    assert!(record_pod_metadata(pool, sandbox, 2, Some("uid-2"), Some("10.0.0.5")).await?);
    assert_eq!(
        rows(pool, sandbox).await?[1],
        row(
            2,
            "running",
            true,
            (Some("uid-2"), Some("10.0.0.5")),
            None,
            true
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_name_is_recorded_only_while_an_active_execution_exists() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool).await?;
    insert_execution(pool, sandbox, 1, "replaced", false, Some("node-a")).await?;
    let retired = rows(pool, sandbox).await?;

    assert!(!record_node_name(pool, sandbox, "node-b").await?);
    assert_eq!(rows(pool, sandbox).await?, retired);

    insert_execution(pool, sandbox, 2, "running", true, Some("node-a")).await?;
    assert!(record_node_name(pool, sandbox, "node-b").await?);
    let moved = vec![
        retired[0].clone(),
        row(2, "running", true, (None, None), Some("node-b"), false),
    ];
    assert_eq!(rows(pool, sandbox).await?, moved);
    // Unchanged, it still reports the active execution, and writes nothing:
    // a write would move the `running` row's `updated_at` to a later
    // transaction's `NOW()`.
    let last_updated = updated_at(pool, sandbox, 2).await?;
    assert!(record_node_name(pool, sandbox, "node-b").await?);
    assert_eq!(rows(pool, sandbox).await?, moved);
    assert_eq!(updated_at(pool, sandbox, 2).await?, last_updated);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_pod_metadata_if_pod_uid_guards_stored_uid_and_adopts_from_null() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool).await?;
    insert_execution(pool, sandbox, 1, "creating", true, None).await?;

    // First adoption from NULL succeeds when expected_pod_uid, expected_pod_ip,
    // and expected_updated_at match, and is rejected if a concurrent reset
    // cleared `pod_uid` back to `NULL` at a newer `updated_at`.
    let initial_ts: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert!(crate::k8s_executions::claim::reset_to_creating(pool, sandbox, 1, None).await?);
    let post_reset_ts: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert!(post_reset_ts > initial_ts);
    assert!(
        !record_pod_metadata_if_pod_uid(
            pool,
            sandbox,
            1,
            None,
            None,
            Some(initial_ts),
            Some("uid-stale-pre-reset"),
            None,
        )
        .await?
    );
    assert!(
        record_pod_metadata_if_pod_uid(
            pool,
            sandbox,
            1,
            None,
            None,
            Some(post_reset_ts),
            Some("uid-2"),
            None,
        )
        .await?
    );
    assert_eq!(
        rows(pool, sandbox).await?,
        vec![row(1, "created", true, (Some("uid-2"), None), None, true)]
    );

    // Matching stored UID + IP publishes IP and advances to running.
    assert!(
        record_pod_metadata_if_pod_uid(
            pool,
            sandbox,
            1,
            Some("uid-2"),
            None,
            None,
            Some("uid-2"),
            Some("10.0.0.9"),
        )
        .await?
    );
    let settled_successor = vec![row(
        1,
        "running",
        true,
        (Some("uid-2"), Some("10.0.0.9")),
        None,
        true,
    )];
    assert_eq!(rows(pool, sandbox).await?, settled_successor);

    // A lagging reader that observed `(Some("uid-2"), None)` before the IP
    // promotion must NOT match or touch `updated_at`, whether it writes `None`
    // or a stale non-null IP.
    let settled_updated_at = updated_at(pool, sandbox, 1).await?;
    for stale_ip in [None, Some("10.0.0.1")] {
        assert!(
            !record_pod_metadata_if_pod_uid(
                pool,
                sandbox,
                1,
                Some("uid-2"),
                None,
                None,
                Some("uid-2"),
                stale_ip,
            )
            .await?
        );
        assert_eq!(rows(pool, sandbox).await?, settled_successor);
        assert_eq!(updated_at(pool, sandbox, 1).await?, settled_updated_at);
    }

    async fn record_node_in_tx(
        pool: &PgPool,
        sandbox: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        node_name: &str,
    ) -> TestResult<bool> {
        let mut tx = pool.begin().await?;
        let matched = record_node_name_if_generation_pod_uid(
            &mut *tx,
            sandbox,
            generation,
            expected_pod_uid,
            node_name,
        )
        .await?;
        tx.commit().await?;
        Ok(matched)
    }

    // Stale caller that observed NULL or an older UID must not overwrite uid-2.
    for stale_expected in [None, Some("uid-1")] {
        assert!(
            !record_pod_metadata_if_pod_uid(
                pool,
                sandbox,
                1,
                stale_expected,
                Some("10.0.0.9"),
                None,
                Some("uid-1"),
                Some("10.0.0.1"),
            )
            .await?
        );
        assert_eq!(rows(pool, sandbox).await?, settled_successor);
        assert!(!record_node_in_tx(pool, sandbox, 1, stale_expected, "node-stale").await?);
        assert_eq!(rows(pool, sandbox).await?, settled_successor);
    }

    // Matching generation + UID records placement once and stays idempotent without touching updated_at.
    assert!(record_node_in_tx(pool, sandbox, 1, Some("uid-2"), "node-2").await?);
    let placed_successor = vec![row(
        1,
        "running",
        true,
        (Some("uid-2"), Some("10.0.0.9")),
        Some("node-2"),
        true,
    )];
    assert_eq!(rows(pool, sandbox).await?, placed_successor);
    let last_updated = updated_at(pool, sandbox, 1).await?;
    assert!(record_node_in_tx(pool, sandbox, 1, Some("uid-2"), "node-2").await?);
    assert_eq!(updated_at(pool, sandbox, 1).await?, last_updated);

    // Stale generation must not overwrite placement either.
    assert!(!record_node_in_tx(pool, sandbox, 2, Some("uid-2"), "node-stale").await?);
    assert_eq!(rows(pool, sandbox).await?, placed_successor);

    // Compatible placement fence accepts an unrecorded (`NULL`) stored `pod_uid`
    // only when `expected_unrecorded_updated_at` matches the pre-lookup row
    // version, while rejecting `None` or a post-reset `updated_at` against an
    // unrecorded UID, a conflicting recorded UID, `None` against a recorded
    // UID, and non-live states (`suspended`, `recovery_failed`).
    let unrecorded = insert_sandbox(pool).await?;
    insert_execution(pool, unrecorded, 1, "creating", true, None).await?;
    let initial_unrecorded_ts = updated_at_ts(pool, unrecorded, 1).await?;
    {
        let mut tx = pool.begin().await?;
        assert!(
            record_node_name_if_generation_compatible_pod_uid(
                &mut *tx,
                unrecorded,
                1,
                Some("uid-pre-meta"),
                None,
                "node-missing-ts",
            )
            .await?
            .is_none(),
            "unrecorded pod_uid placement must reject missing expected_unrecorded_updated_at"
        );
        let placed_ts = record_node_name_if_generation_compatible_pod_uid(
            &mut *tx,
            unrecorded,
            1,
            Some("uid-pre-meta"),
            Some(initial_unrecorded_ts),
            "node-pre-meta",
        )
        .await?
        .expect("matching unrecorded updated_at must record first placement");
        assert!(placed_ts > initial_unrecorded_ts);
        assert!(
            record_node_name_if_generation_compatible_pod_uid(
                &mut *tx,
                unrecorded,
                1,
                Some("uid-pre-meta"),
                Some(initial_unrecorded_ts),
                "node-stale-after-place",
            )
            .await?
            .is_none(),
            "stale pre-placement updated_at must be rejected while pod_uid remains NULL"
        );
        assert_eq!(
            record_node_name_if_generation_compatible_pod_uid(
                &mut *tx,
                unrecorded,
                1,
                Some("uid-pre-meta"),
                Some(placed_ts),
                "node-pre-meta",
            )
            .await?,
            Some(placed_ts),
            "idempotent unrecorded placement must preserve updated_at"
        );
        tx.commit().await?;
    }
    assert_eq!(
        rows(pool, unrecorded).await?,
        vec![row(
            1,
            "creating",
            true,
            (None, None),
            Some("node-pre-meta"),
            false,
        )]
    );
    assert!(record_pod_metadata(pool, unrecorded, 1, Some("uid-pre-meta"), None).await?);
    let pre_reset_ts = updated_at_ts(pool, unrecorded, 1).await?;
    {
        let mut reset_tx = pool.begin().await?;
        assert!(
            crate::k8s_executions::pod_placement::claim_pod_materialization(
                &mut *reset_tx,
                unrecorded,
                1,
                None,
            )
            .await?
        );
        reset_tx.commit().await?;
    }
    {
        let mut tx = pool.begin().await?;
        assert!(
            record_node_name_if_generation_compatible_pod_uid(
                &mut *tx,
                unrecorded,
                1,
                Some("uid-pre-meta"),
                Some(pre_reset_ts),
                "node-from-stale-pod-before-reset",
            )
            .await?
            .is_none(),
            "same-generation reset to NULL pod_uid must reject pre-reset expected_unrecorded_updated_at"
        );
        tx.commit().await?;
    }
    assert!(record_pod_metadata(pool, unrecorded, 1, Some("uid-pre-meta"), None).await?);
    for bad_expected in [None, Some("uid-other")] {
        let mut tx = pool.begin().await?;
        assert!(
            record_node_name_if_generation_compatible_pod_uid(
                &mut *tx,
                unrecorded,
                1,
                bad_expected,
                Some(pre_reset_ts),
                "node-stale",
            )
            .await?
            .is_none()
        );
        tx.commit().await?;
    }
    for terminal_like_state in ["suspended", "recovery_failed"] {
        let non_live = insert_sandbox(pool).await?;
        insert_execution(pool, non_live, 1, terminal_like_state, true, None).await?;
        let non_live_ts = updated_at_ts(pool, non_live, 1).await?;
        let mut tx = pool.begin().await?;
        assert!(
            !record_node_name_if_generation_pod_uid(&mut *tx, non_live, 1, None, "node-x").await?
        );
        assert!(
            record_node_name_if_generation_compatible_pod_uid(
                &mut *tx,
                non_live,
                1,
                Some("uid-x"),
                Some(non_live_ts),
                "node-x",
            )
            .await?
            .is_none()
        );
        tx.commit().await?;
    }

    // A placement fence blocked behind a concurrent pod-UID update must report
    // `false` once the row lock releases (both when changing `k8s_node_name`
    // and when `k8s_node_name` already matches).
    for (next_uid, candidate_node) in [("uid-3", "node-stale"), ("uid-4", "node-2")] {
        let current_uid = rows(pool, sandbox).await?[0]
            .3
            .clone()
            .expect("seeded pod_uid");
        let mut meta_tx = pool.begin().await?;
        let meta_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *meta_tx)
            .await?;
        let locked =
            crate::k8s_executions::runtime_attribution::lock_tracked_pod(&mut *meta_tx, sandbox, 1)
                .await?;
        assert_eq!(
            locked.and_then(|r| r.pod_uid).as_deref(),
            Some(current_uid.as_str())
        );
        assert!(
            record_pod_metadata(&mut *meta_tx, sandbox, 1, Some(next_uid), Some("10.0.0.9"),)
                .await?
        );

        let pool_for_place = pool.clone();
        let expected_uid = current_uid.clone();
        let place_task = tokio::spawn(async move {
            let mut place_tx = pool_for_place.begin().await?;
            let matched = record_node_name_if_generation_pod_uid(
                &mut *place_tx,
                sandbox,
                1,
                Some(&expected_uid),
                candidate_node,
            )
            .await?;
            place_tx.commit().await?;
            Ok::<bool, Box<dyn std::error::Error + Send + Sync>>(matched)
        });

        let wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let waiting: bool = sqlx::query_scalar(sql!(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                      WHERE datname = current_database()
                        AND $1 = ANY(pg_blocking_pids(pid))
                 )"
            ))
            .bind(meta_pid)
            .fetch_one(pool)
            .await?;
            if waiting {
                break;
            }
            assert!(
                !place_task.is_finished(),
                "placement fence never waited on execution row lock (candidate_node={candidate_node})"
            );
            assert!(
                std::time::Instant::now() < wait_deadline,
                "timed out waiting for placement fence to block on execution row lock"
            );
            tokio::task::yield_now().await;
        }

        meta_tx.commit().await?;
        let matched = place_task.await??;
        assert!(
            !matched,
            "placement fence for stale UID {current_uid} must return false after concurrent move to {next_uid} (candidate_node={candidate_node})"
        );
        assert_eq!(
            rows(pool, sandbox).await?,
            vec![row(
                1,
                "running",
                true,
                (Some(next_uid), Some("10.0.0.9")),
                Some("node-2"),
                true,
            )],
            "stale placement fence must leave k8s_node_name untouched"
        );
    }
    Ok(())
}
