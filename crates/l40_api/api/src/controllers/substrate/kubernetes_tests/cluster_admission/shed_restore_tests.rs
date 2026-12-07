//! A restore the cluster limiter sheds is refused before it writes a claim:
//! retries of a refused restore cost the bucket read and the claim's guards,
//! not a claim and its revert.

use pplx_space_sandbox_admission_store::ActivationBucket;

use super::*;
use crate::cluster_admission::{ClusterActivationClass, ClusterSandboxAdmissionConfig};
use crate::controllers::substrate::ActivationRejectionKind;

/// A cluster admission over one ready start node whose shared bucket, on
/// logical DB `redis_db` of the test Redis at `redis_url`, holds no token and
/// refills too slowly to grant one during a test.
async fn drained_bucket_admission(
    pool: &PgPool,
    redis_url: &str,
    redis_db: u8,
) -> Result<crate::cluster_admission::ClusterSandboxAdmission, BoxError> {
    // The bucket key is fixed, so each test takes its own logical DB of the
    // shared test Redis.
    let url = format!("{}/{redis_db}", redis_url.trim_end_matches('/'));
    let bucket = ActivationBucket::from_url(&url)?;
    bucket.clear().await?;
    let labels = pplx_space_sandbox_pod::SandboxPodConfigValues::default()
        .base_node_selector()
        .into_labels();
    let ready = node_with_network_slots("ready-node", labels, Some(8), None, true, false);
    let signals = crate::test_support::kubernetes::kubernetes(
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_inventory_caches_and_pool(
            Vec::new(),
            vec![(*ready).clone()],
            pool.clone(),
        ),
    );
    let admission = pplx_space_sandbox_admission::cluster_admission::test_support::admission(
        signals,
        ClusterSandboxAdmissionConfig {
            refill_rps: 0.001,
            burst: 1.0,
            ..crate::test_support::enabled_config()
        },
        Some(bucket),
    );
    // Spend the bucket's only token.
    admission
        .admit_activation(ClusterActivationClass::Restore)
        .await?;
    Ok(admission)
}

/// The row version and restore columns a claim and its revert would move.
async fn restore_row_state(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> Result<(String, String, Option<Uuid>, Option<String>), BoxError> {
    Ok(sqlx::query_as(pplx_space_sql_locator::sql!(
        "SELECT xmin::text, lifecycle, restore_lease_token, evacuation_restore_target
           FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn a_shed_restore_or_wake_of_a_suspended_sandbox_writes_nothing() -> Result<(), BoxError> {
    // Arrange: a suspended row a drain also marked for restore, and a limiter
    // whose bucket is empty.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let Some((_redis, redis_url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(());
    };
    let admission = drained_bucket_admission(&pool, &redis_url, 3).await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, SandboxLifecycle::Suspended.as_str()).await?;
    sqlx::query(pplx_space_sql_locator::sql!(
        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    let before = restore_row_state(&pool, sandbox_id).await?;
    let request_count = Arc::new(AtomicUsize::new(0));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::clone(&request_count),
            Arc::new(Semaphore::new(0)),
            Arc::new(Semaphore::new(0)),
        ),
    ));
    let controller = SandboxController::with_cluster_admission(substrate, admission);

    for action in [SandboxAction::Restore, SandboxAction::Wake] {
        let sandbox = fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("inserted sandbox must be visible");

        // Act.
        let err = controller
            .action(
                &pplx_space_postgres_pool::Db::from(pool.clone()),
                sandbox_id,
                Some(&sandbox),
                SandboxApiMetricIdentity::ecw("connect"),
                action,
                None,
                crate::controllers::substrate::ActivationClient::Native,
            )
            .await
            .expect_err("an empty bucket must shed the restore");

        // Assert: the cluster's backpressure 429, and the row untouched, so
        // neither a claim nor its revert ran and the drain keeps its marker.
        assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS, "{action:?}");
        assert_eq!(
            err.activation_rejection(),
            Some(ActivationRejectionKind::RateLimited),
            "{action:?}"
        );
        assert!(err.retry_after_header().is_some(), "{action:?}");
        assert_eq!(
            restore_row_state(&pool, sandbox_id).await?,
            before,
            "a shed {action:?} must not write the sandbox row"
        );
    }
    assert_eq!(request_count.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_shed_wake_still_joins_a_restore_in_flight() -> Result<(), BoxError> {
    // Arrange: a leased restore whose owner completes out-of-band, and an
    // empty bucket. The follower would never pay a charge, so the limiter
    // must not refuse it either.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let Some((_redis, redis_url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(());
    };
    let admission = drained_bucket_admission(&pool, &redis_url, 4).await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, SandboxLifecycle::Suspended.as_str()).await?;
    let completer =
        seed_leased_restore_with_completer(&pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let request_count = Arc::new(AtomicUsize::new(0));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::clone(&request_count),
            Arc::new(Semaphore::new(0)),
            Arc::new(Semaphore::new(0)),
        ),
    ));
    let controller = SandboxController::with_cluster_admission(substrate, admission);

    // Act.
    let response = controller
        .action(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::ecw("connect"),
            SandboxAction::Wake,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await?;
    completer.await??;

    // Assert.
    assert_eq!(response["ok"], true);
    assert_eq!(active_execution_row(&pool, sandbox_id).await?.generation, 2);
    assert_eq!(request_count.load(Ordering::SeqCst), 0);
    Ok(())
}
