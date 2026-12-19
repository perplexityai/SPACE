//! [`crate::started_stranded`]'s own contract, clause by clause. The session
//! route reads it only after `activation_observation` has ruled out a pending
//! activation, so a clause that reads the wrong row, the wrong tenant or the
//! wrong state is invisible there: each test here holds one of them to the
//! row, the operation or the execution it names.

use super::*;
use pplx_space_durations::PositiveDuration;
use std::time::Duration;

/// [`crate::started_stranded`]'s grace and recovery lease as the session
/// route passes them (`ROUTE_STRANDED_AFTER`, `NODE_RPC_TIMEOUT`).
const GRACE: Duration = Duration::from_secs(60);
const LEASE: Duration = Duration::from_secs(150);
const HOUR_SECS: i64 = 3600;

fn seed_org() -> OrgId {
    OrgId::from_uuid(SEED_ORG)
}

fn target_id(sandbox_id: SandboxId) -> String {
    format!("sbx_{sandbox_id}")
}

async fn stranded_in(pool: &PgPool, org_id: OrgId, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(crate::started_stranded(
        pool,
        org_id,
        sandbox_id,
        &target_id(sandbox_id),
        PositiveDuration::new_panic(GRACE),
        PositiveDuration::new_panic(LEASE),
    )
    .await?)
}

async fn stranded(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    stranded_in(pool, seed_org(), sandbox_id).await
}

/// A seed-org row in `lifecycle` on `node` (none: no node), whose placement
/// last changed `placed_secs_ago` (none: never), with an active `running`
/// execution at generation 1 that was just written.
async fn seed(
    pool: &PgPool,
    lifecycle: &str,
    node: Option<NodeId>,
    placed_secs_ago: Option<i64>,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::from_uuid(insert_sandbox(pool, None, lifecycle).await?);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET active_node_id = $2,
                placement_changed_at = NOW() - make_interval(secs => $3::BIGINT)
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(node)
    .bind(placed_secs_ago)
    .execute(pool)
    .await?;
    insert_execution(pool, sandbox_id, 1, "running", true).await?;
    Ok(sandbox_id)
}

/// A `started` row with no node whose pod was torn down an hour ago.
async fn seed_stranded(pool: &PgPool) -> TestResult<SandboxId> {
    seed(pool, "started", None, Some(HOUR_SECS)).await
}

async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
    active: bool,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         VALUES ($1, $2, $3, 'space-sandboxes', 'worker-stranded', $4, $5)"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(format!("sbx-{sandbox_id}-{generation}"))
    .bind(state)
    .bind(active)
    .execute(pool)
    .await?;
    Ok(())
}

/// Move the active execution to `state`, last written `idle_secs` ago.
async fn active_execution_is(
    pool: &PgPool,
    sandbox_id: SandboxId,
    state: &str,
    idle_secs: i64,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = $2,
                updated_at = NOW() - make_interval(secs => $3::BIGINT)
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(state)
    .bind(idle_secs)
    .execute(pool)
    .await?;
    Ok(())
}

async fn insert_operation(
    pool: &PgPool,
    sandbox_id: SandboxId,
    kind: &str,
    state: &str,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, kind, target_type, target_id, state)
         VALUES ($1, $2, $3, 'sandbox', $4, $5)"
    ))
    .bind(Uuid::now_v7())
    .bind(SEED_ORG)
    .bind(kind)
    .bind(target_id(sandbox_id))
    .bind(state)
    .execute(pool)
    .await?;
    Ok(())
}

/// Each answer is about its own row in its own org: one stranded sandbox
/// does not make a sibling on a node look stranded, and another sandbox's
/// wake or recovery does not hide it.
#[tokio::test]
async fn started_stranded_reads_only_its_own_row_in_its_own_org() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    let stranded_row = seed_stranded(pool).await?;
    let on_node = seed(pool, "started", Some(node_id), Some(HOUR_SECS)).await?;
    let wake_queued = seed_stranded(pool).await?;
    insert_operation(pool, wake_queued, "wake_sandbox", "queued").await?;
    let recovering = seed_stranded(pool).await?;
    active_execution_is(pool, recovering, "recovering", 0).await?;

    assert!(stranded(pool, stranded_row).await?);
    assert!(!stranded(pool, on_node).await?, "it has a node");
    assert!(!stranded(pool, wake_queued).await?, "its wake is queued");
    assert!(
        !stranded(pool, recovering).await?,
        "its recovery is running"
    );
    assert!(
        !stranded_in(pool, OrgId::from_uuid(Uuid::now_v7()), stranded_row).await?,
        "another org does not see it"
    );
    assert!(!stranded(pool, SandboxId::new()).await?, "no such sandbox");
    Ok(())
}

/// Only a start, resume, restore or wake that is still queued or running
/// will place the sandbox; a finished one or another kind will not.
#[tokio::test]
async fn started_stranded_waits_only_on_an_unfinished_activation_operation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for (kind, state, expected) in [
        ("start_sandbox", "queued", false),
        ("start_sandbox", "running", false),
        ("resume_sandbox", "queued", false),
        ("restore_sandbox", "running", false),
        ("wake_sandbox", "running", false),
        ("wake_sandbox", "succeeded", true),
        ("fork_sandbox", "queued", true),
    ] {
        let sandbox_id = seed_stranded(pool).await?;
        insert_operation(pool, sandbox_id, kind, state).await?;
        assert_eq!(
            stranded(pool, sandbox_id).await?,
            expected,
            "{kind} {state}"
        );
    }
    Ok(())
}

/// Only a `started` row is stranded: every other lifecycle with no node and
/// an hour-old placement has its own owner.
#[tokio::test]
async fn started_stranded_is_only_ever_started() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for lifecycle in [
        "suspending",
        "checkpointing",
        "stopping",
        "suspended",
        "restoring",
        "deleting",
        "deleted",
        "stopped",
        "paused",
        "starting",
        "resuming",
    ] {
        let sandbox_id = seed(pool, lifecycle, None, Some(HOUR_SECS)).await?;
        assert!(!stranded(pool, sandbox_id).await?, "{lifecycle}");
    }
    Ok(())
}

/// A recovering execution that is no longer active belongs to an earlier
/// generation and recovers nothing now.
#[tokio::test]
async fn an_inactive_recovering_execution_does_not_hold_off_started_recovery() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = seed_stranded(pool).await?;
    insert_execution(pool, sandbox_id, 0, "recovering", false).await?;
    assert!(stranded(pool, sandbox_id).await?);
    Ok(())
}

/// A live activation attempt will place the sandbox; one whose lease ran
/// out will not.
#[tokio::test]
async fn only_a_live_activation_attempt_holds_off_started_recovery() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for (expires_in_secs, expected) in [(300_i64, false), (-60, true)] {
        let sandbox_id = seed_stranded(pool).await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET activation_attempt_id = $2,
                    activation_attempt_target_state = 'started',
                    activation_attempt_expires_at = NOW() + make_interval(secs => $3::BIGINT)
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .bind(Uuid::now_v7())
        .bind(expires_in_secs)
        .execute(pool)
        .await?;
        assert_eq!(
            stranded(pool, sandbox_id).await?,
            expected,
            "attempt expiring in {expires_in_secs} s"
        );
    }
    Ok(())
}

/// The grace counts from the placement change: a teardown that happened
/// less than a minute ago may still be writing, and a row with no placement
/// clock is never stranded.
#[tokio::test]
async fn started_stranded_waits_out_its_grace() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for (placed_secs_ago, expected) in [(Some(59_i64), false), (Some(61), true), (None, false)] {
        let sandbox_id = seed(pool, "started", None, placed_secs_ago).await?;
        assert_eq!(
            stranded(pool, sandbox_id).await?,
            expected,
            "placed {placed_secs_ago:?} s ago"
        );
    }
    Ok(())
}

/// A recovery holds the sandbox for exactly as long as started recovery's
/// own claim would refuse to take it over.
#[tokio::test]
async fn started_stranded_honours_the_started_recovery_lease() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let lease_secs = i64::try_from(LEASE.as_secs())?;
    for (idle_secs, expected) in [(140_i64, false), (160, true)] {
        let sandbox_id = seed_stranded(pool).await?;
        active_execution_is(pool, sandbox_id, "recovering", idle_secs).await?;
        assert_eq!(
            stranded(pool, sandbox_id).await?,
            expected,
            "recovery idle {idle_secs} s"
        );
        let taken_over =
            crate::k8s_executions::started_recovery::claim(pool, sandbox_id, 1, false, lease_secs)
                .await?
                .is_some();
        assert_eq!(
            taken_over, expected,
            "recovery idle {idle_secs} s: a new recovery takes over exactly when the row is stranded"
        );
    }
    Ok(())
}
