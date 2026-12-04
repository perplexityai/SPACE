//! Lost lock races on the activation path's store reads and writes: the route
//! publication and its check after a legacy resident's Wake was acknowledged,
//! the selected route's dial-address refresh before the Wake, and the
//! local-backup-pending read the selected-route resolution and the
//! started-recovery handoff run on a stopped pod.
//!
//! Each race is a real `55P03`: the store under test runs on its own
//! one-connection pool whose `lock_timeout` bounds every lock wait, while a
//! blocker transaction on the fixture's pool holds the lock the statement
//! needs, as a concurrent lifecycle transaction would.

use pplx_space_sandbox_model::SandboxActivationAttemptId;
use tokio::time::Instant;

use super::*;
use pplx_space_substrate::ControllerError;

const RESIDENT_POD_UID: &str = "legacy-resident-pod-uid";

/// Well past every bounded wait here, so only the tries bound a publication.
const FAR_DEADLINE: Duration = Duration::from_secs(30);

/// A [`K8sStore`] over its own one-connection pool on `fixture`'s database,
/// whose statements give up on a lock after the bound `set_lock_timeout`
/// sets, and that connection's backend pid.
async fn bounded_store(
    fixture: &PostgresStore,
    set_lock_timeout: &'static str,
) -> TestResult<(K8sStore, i32)> {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(move |conn, _| {
            Box::pin(async move {
                sqlx::query(set_lock_timeout).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&fixture._db.database_url)
        .await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&pool)
        .await?;
    let store = K8sStore::new(
        pool,
        "space".to_string(),
        pplx_space_substrate::ActivationClientAttribution::Enabled,
    );
    Ok((store, pid))
}

/// A `started` sandbox whose route-less resident an activation attempt has
/// adopted, as a legacy resident's Wake leaves it until the route is
/// published. Returns its generation and the adopting attempt.
async fn adopted_legacy_resident(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
) -> TestResult<(i64, SandboxActivationAttemptId)> {
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let generation = seed_route_less_resident(fixture, sandbox_id, RESIDENT_POD_UID)
        .await?
        .generation;
    let attempt = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            generation,
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Started,
        )
        .await?;
    if active_fence(fixture, sandbox_id).await? != (Some(attempt), None) {
        return Err("the attempt must adopt the resident without publishing a route".into());
    }
    Ok((generation, attempt))
}

/// Lock the active execution at `generation` `FOR UPDATE` until `blocker`
/// ends, as a concurrent activation claim holds it.
async fn hold_execution_row(
    blocker: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult {
    k8s_executions::activation_fence::lock_attempt_owner(&mut **blocker, sandbox_id, generation)
        .await?
        .ok_or("the execution is not active")?;
    Ok(())
}

/// The start of the statement `pid` is waiting on a lock in, once it waits in
/// one that did not start at `after`.
async fn wait_for_lock_wait(pool: &PgPool, pid: i32, after: Option<&str>) -> TestResult<String> {
    let started = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let started: Option<String> = sqlx::query_scalar(sql!(
                "SELECT query_start::text
                   FROM pg_stat_activity
                  WHERE pid = $1 AND wait_event_type = 'Lock'"
            ))
            .bind(pid)
            .fetch_optional(pool)
            .await?;
            if let Some(started) = started
                && Some(started.as_str()) != after
            {
                return Ok::<_, sqlx::Error>(started);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await??;
    Ok(started)
}

fn assert_retryable_contention(error: SubstrateError, what: &str) {
    assert!(
        matches!(error, SubstrateError::LockContention { .. }),
        "{what}: a lost lock race must classify as contention, got {error:?}"
    );
    let surfaced: ControllerError = error.into();
    assert_eq!(
        surfaced.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "{what}: a lost lock race must not be a 500"
    );
    assert!(
        surfaced.is_lock_contention(),
        "{what}: an unmarked 503 is re-labelled as a fleet condition"
    );
}

/// The node has already activated the sandbox when the route is published, so
/// a publication that loses a lock race tries again in place rather than
/// sending the client back to repeat the Wake. The first try waits out the
/// held row lock and fails; the second, which the test lets through, lands
/// the route.
#[tokio::test]
async fn acknowledged_route_publication_absorbs_a_lost_lock_race() -> TestResult {
    let fixture = postgres_store_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let (generation, attempt) = adopted_legacy_resident(&fixture, sandbox_id).await?;
    // Long enough that the second try is still waiting when the test, having
    // seen it wait, releases the lock.
    let (store, store_pid) = bounded_store(&fixture, "SET lock_timeout = '500ms'").await?;

    let mut blocker = fixture.pool.begin().await?;
    hold_execution_row(&mut blocker, sandbox_id, generation).await?;
    let publish = tokio::spawn(async move {
        store
            .publish_legacy_route_identity_after_ack(
                sandbox_id,
                generation,
                attempt,
                RESIDENT_POD_UID,
                Instant::now() + FAR_DEADLINE,
            )
            .await
    });
    let first_try = wait_for_lock_wait(&fixture.pool, store_pid, None).await?;
    // The first try gives up on the lock; the second waits on it again.
    wait_for_lock_wait(&fixture.pool, store_pid, Some(&first_try)).await?;
    blocker.rollback().await?;

    tokio::time::timeout(FAR_DEADLINE, publish).await???;
    assert_eq!(
        active_fence(&fixture, sandbox_id).await?,
        (Some(attempt), Some(attempt)),
        "the absorbed race must end with the acknowledged attempt published as the route"
    );
    Ok(())
}

/// Once its tries run out, a publication that keeps losing the race answers
/// with the retryable contention error, and it starts no try that its backoff
/// would start at or after the deadline it is given.
#[tokio::test]
async fn acknowledged_route_publication_answers_retryable_once_its_tries_run_out() -> TestResult {
    let fixture = postgres_store_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let (generation, attempt) = adopted_legacy_resident(&fixture, sandbox_id).await?;
    let lock_timeout = Duration::from_millis(100);
    let (store, _) = bounded_store(&fixture, "SET lock_timeout = '100ms'").await?;

    let mut blocker = fixture.pool.begin().await?;
    hold_execution_row(&mut blocker, sandbox_id, generation).await?;

    let started = Instant::now();
    let error = store
        .publish_legacy_route_identity_after_ack(
            sandbox_id,
            generation,
            attempt,
            RESIDENT_POD_UID,
            Instant::now() + FAR_DEADLINE,
        )
        .await
        .expect_err("a publication that never gets the lock must fail");
    assert_retryable_contention(error, "exhausted tries");
    // Each try waits out the bound before it fails.
    assert!(
        started.elapsed() >= lock_timeout * crate::ACKNOWLEDGED_ROUTE_PUBLISH_TRIES,
        "every try must have run: {:?}",
        started.elapsed()
    );

    let started = Instant::now();
    let error = store
        .publish_legacy_route_identity_after_ack(
            sandbox_id,
            generation,
            attempt,
            RESIDENT_POD_UID,
            Instant::now(),
        )
        .await
        .expect_err("a publication that never gets the lock must fail");
    assert_retryable_contention(error, "past the deadline");
    // A second try would wait out the bound again, after a backoff.
    assert!(
        started.elapsed() < lock_timeout * 2,
        "no try may start past the deadline: {:?}",
        started.elapsed()
    );
    // A deadline the first backoff would reach ends the publication
    // without the try that backoff would start at it.
    let started = Instant::now();
    let error = store
        .publish_legacy_route_identity_after_ack(
            sandbox_id,
            generation,
            attempt,
            RESIDENT_POD_UID,
            Instant::now() + lock_timeout + Duration::from_millis(40),
        )
        .await
        .expect_err("a publication that never gets the lock must fail");
    assert_retryable_contention(error, "deadline inside the backoff");
    assert!(
        started.elapsed() < lock_timeout * 2,
        "no try may start once its backoff reaches the deadline: {:?}",
        started.elapsed()
    );
    assert_eq!(
        active_fence(&fixture, sandbox_id).await?,
        (Some(attempt), None)
    );

    // The same publication lands once the lock is free, so the failure was
    // the bound firing rather than a missing precondition.
    blocker.rollback().await?;
    store
        .publish_legacy_route_identity_after_ack(
            sandbox_id,
            generation,
            attempt,
            RESIDENT_POD_UID,
            Instant::now() + FAR_DEADLINE,
        )
        .await?;
    assert_eq!(
        active_fence(&fixture, sandbox_id).await?,
        (Some(attempt), Some(attempt))
    );
    Ok(())
}

/// Publishing the acknowledged route again, as a client retry that joined the
/// attempt does after the node acknowledged its repeated Wake, succeeds and
/// leaves the route as it was: the publication matches no row, and the check
/// finds the route already published. The check itself answers a lost lock
/// race as retryable.
#[tokio::test]
async fn acknowledged_route_publication_is_idempotent_and_its_check_is_retryable() -> TestResult {
    let fixture = postgres_store_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let (generation, attempt) = adopted_legacy_resident(&fixture, sandbox_id).await?;
    for publication in ["first", "repeated"] {
        fixture
            .store
            .publish_legacy_route_identity_after_ack(
                sandbox_id,
                generation,
                attempt,
                RESIDENT_POD_UID,
                Instant::now() + FAR_DEADLINE,
            )
            .await
            .map_err(|error| format!("the {publication} publication failed: {error}"))?;
        assert_eq!(
            active_fence(&fixture, sandbox_id).await?,
            (Some(attempt), Some(attempt)),
            "after the {publication} publication"
        );
    }

    // A plain read takes no row lock, so it loses a race only to a lock on
    // the whole table, as DDL takes.
    let (store, _) = bounded_store(&fixture, "SET lock_timeout = '100ms'").await?;
    let table = pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?;
    let mut blocker = fixture.pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(sql!(format!(
        "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
    ))))
    .execute(&mut *blocker)
    .await?;
    let error = store
        .acknowledged_route_activation_id(sandbox_id, generation, RESIDENT_POD_UID)
        .await
        .expect_err("the check must not read past an exclusive table lock");
    assert_retryable_contention(error, "route check");
    blocker.rollback().await?;
    assert_eq!(
        store
            .acknowledged_route_activation_id(sandbox_id, generation, RESIDENT_POD_UID)
            .await?,
        Some(attempt.as_uuid())
    );
    Ok(())
}

/// The selected route's dial-address refresh, which runs before any Wake is
/// sent, answers a lost lock race as retryable.
#[tokio::test]
async fn selected_route_pod_ip_refresh_answers_a_lost_lock_race_as_retryable() -> TestResult {
    let fixture = postgres_store_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    let pod_uid = PodUid::parse("selected-pod-uid")?;
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Started).await?;
    let execution = fixture
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    let route = fixture
        .store
        .assign_activation_attempt(
            sandbox_id,
            execution.generation,
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Started,
        )
        .await?;
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            execution.generation,
            Some(pod_uid.as_str()),
            Some("10.90.0.7"),
            None,
        )
        .await?;
    let (store, _) = bounded_store(&fixture, "SET lock_timeout = '100ms'").await?;

    let mut blocker = fixture.pool.begin().await?;
    hold_execution_row(&mut blocker, sandbox_id, execution.generation).await?;
    let error = store
        .persist_selected_route_pod_ip(
            sandbox_id,
            execution.generation,
            &execution.pod_name,
            route,
            &pod_uid,
            PodIp::parse("10.90.0.8")?,
        )
        .await
        .expect_err("the refresh must not wait out the held row lock");
    assert_retryable_contention(error, "pod IP refresh");

    blocker.rollback().await?;
    assert!(
        store
            .persist_selected_route_pod_ip(
                sandbox_id,
                execution.generation,
                &execution.pod_name,
                route,
                &pod_uid,
                PodIp::parse("10.90.0.8")?,
            )
            .await?,
        "the same refresh lands once the lock is free"
    );
    Ok(())
}

/// The local-backup-pending read, which the selected-route resolution and
/// the started-recovery handoff run on a stopped pod, answers a lost lock
/// race as retryable. A plain read takes no row lock, so it loses a race
/// only to a lock on the whole table, as DDL takes; the lock blocks the read
/// whatever rows exist.
#[tokio::test]
async fn local_suspend_backup_read_answers_a_lost_lock_race_as_retryable() -> TestResult {
    let fixture = postgres_store_with_max_connections(3).await?;
    let (store, _) = bounded_store(&fixture, "SET lock_timeout = '100ms'").await?;
    let sandbox_id = SandboxId::new();
    let generation = ExecutionGeneration::new(1)?;
    let pod_uid = PodUid::parse("backup-race-pod-uid")?;

    let mut blocker = fixture.pool.begin().await?;
    sqlx::query(sql!(
        "LOCK TABLE node_facet_observed_status IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *blocker)
    .await?;
    let error = store
        .local_suspend_backup_pending(sandbox_id, generation, &pod_uid)
        .await
        .expect_err("the backup read must not read past an exclusive table lock");
    assert_retryable_contention(error, "local suspend backup read");

    blocker.rollback().await?;
    assert!(
        !store
            .local_suspend_backup_pending(sandbox_id, generation, &pod_uid)
            .await?,
        "the same read answers once the lock is free"
    );
    Ok(())
}
