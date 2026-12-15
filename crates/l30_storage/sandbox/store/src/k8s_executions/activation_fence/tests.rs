//! Each activation-fence write's losing case, where its guard matches no row
//! and nothing changes, beside the case it wins; and the mode and scope of
//! [`lock_attempt_owner`]'s lock.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;

macro_rules! step { [$($t:tt)*] => {{ $($t)* }}; }
macro_rules! exec_ts {
    ($p:expr, $s:expr) => {
        sqlx::query_scalar::<_, time::OffsetDateTime>(sql!(
            "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
        ))
        .bind($s)
        .fetch_one($p)
    };
}
const LEASE_TTL_SECS: i64 = 300;

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, $4, $5, 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

/// An execution's fence columns, as a test seeds and reads them back.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
struct Fence {
    state: String,
    pod_uid: Option<String>,
    activation_attempt_id: Option<Uuid>,
    activation_attempt_target_state: Option<String>,
    route_activation_id: Option<Uuid>,
    /// Whether the attempt's lease is still running by the database clock.
    lease_live: Option<bool>,
}

impl Fence {
    /// A `running` execution whose pod UID is recorded, held by `attempt`
    /// toward `started` with a live lease and route `route`.
    fn held(attempt: Option<Uuid>, route: Option<Uuid>) -> Self {
        Self {
            state: "running".to_owned(),
            pod_uid: Some("pod-uid-1".to_owned()),
            activation_attempt_id: attempt,
            activation_attempt_target_state: attempt.map(|_| "started".to_owned()),
            route_activation_id: route,
            lease_live: attempt.map(|_| true),
        }
    }
}

async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    active: bool,
    fence: &Fence,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active,
             pod_uid, activation_attempt_id, activation_attempt_target_state,
             route_activation_id, activation_attempt_expires_at)
         VALUES ($1, $2, $3, 'space-sandboxes', $4, $5, $6, $7, $8, $9,
                 CASE WHEN $10 THEN NOW() + INTERVAL '1 hour'
                      WHEN NOT $10 THEN NOW() - INTERVAL '1 hour' END)"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(format!("sbx-{}-{generation}", sandbox_id.as_uuid()))
    .bind(&fence.state)
    .bind(active)
    .bind(&fence.pod_uid)
    .bind(fence.activation_attempt_id)
    .bind(&fence.activation_attempt_target_state)
    .bind(fence.route_activation_id)
    .bind(fence.lease_live)
    .execute(pool)
    .await?;
    Ok(())
}

async fn read_fence(pool: &PgPool, sandbox_id: SandboxId, generation: i64) -> TestResult<Fence> {
    Ok(sqlx::query_as::<_, Fence>(sql!(
        "SELECT state, pod_uid, activation_attempt_id, activation_attempt_target_state,
                route_activation_id,
                activation_attempt_expires_at > NOW() AS lease_live
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(pool)
    .await?)
}

fn attempt() -> SandboxActivationAttemptId {
    SandboxActivationAttemptId::from_uuid(Uuid::now_v7())
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_a_legacy_route_loses_to_a_moved_execution() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let owner = attempt();
    let other = attempt();

    // Each guard on its own: another owner, a route already published,
    // another pod, another generation, a retired execution.
    for (fence, generation, active, pod_uid) in [
        (
            Fence::held(Some(other.as_uuid()), None),
            1,
            true,
            "pod-uid-1",
        ),
        (
            Fence::held(Some(owner.as_uuid()), Some(other.as_uuid())),
            1,
            true,
            "pod-uid-1",
        ),
        (
            Fence::held(Some(owner.as_uuid()), None),
            1,
            true,
            "pod-uid-2",
        ),
        (
            Fence::held(Some(owner.as_uuid()), None),
            2,
            true,
            "pod-uid-1",
        ),
        (
            Fence::held(Some(owner.as_uuid()), None),
            1,
            false,
            "pod-uid-1",
        ),
    ] {
        let sandbox = insert_sandbox(pool, "started").await?;
        insert_execution(pool, sandbox, generation, active, &fence).await?;
        assert_eq!(
            publish_acknowledged_legacy_route(pool, sandbox, 1, owner, pod_uid).await?,
            None
        );
        assert_eq!(read_fence(pool, sandbox, generation).await?, fence);
    }

    let sandbox = insert_sandbox(pool, "started").await?;
    let fence = Fence::held(Some(owner.as_uuid()), None);
    insert_execution(pool, sandbox, 1, true, &fence).await?;
    assert_eq!(
        publish_acknowledged_legacy_route(pool, sandbox, 1, owner, "pod-uid-1").await?,
        Some(owner.as_uuid())
    );
    assert_eq!(
        read_fence(pool, sandbox, 1).await?,
        Fence {
            route_activation_id: Some(owner.as_uuid()),
            ..fence
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn completing_an_attempt_loses_off_target_or_unpublished_or_to_another_owner() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let owner = attempt();
    let other = attempt();
    let route = Some(owner.as_uuid());

    // A sandbox in the attempt's target lifecycle that owns none of these
    // executions: the lifecycle guard reads the execution's own sandbox.
    insert_sandbox(pool, "started").await?;
    for (lifecycle, fence, generation, active) in [
        // The sandbox isn't in the attempt's target lifecycle.
        (
            "starting",
            Fence::held(Some(owner.as_uuid()), route),
            1,
            true,
        ),
        // No published route.
        ("started", Fence::held(Some(owner.as_uuid()), None), 1, true),
        // Another attempt holds the fence.
        (
            "started",
            Fence::held(Some(other.as_uuid()), route),
            1,
            true,
        ),
        // Another generation, or a retired execution.
        (
            "started",
            Fence::held(Some(owner.as_uuid()), route),
            2,
            true,
        ),
        (
            "started",
            Fence::held(Some(owner.as_uuid()), route),
            1,
            false,
        ),
    ] {
        let sandbox = insert_sandbox(pool, lifecycle).await?;
        insert_execution(pool, sandbox, generation, active, &fence).await?;
        assert_eq!(complete_attempt(pool, sandbox, 1, owner).await?, 0);
        assert_eq!(read_fence(pool, sandbox, generation).await?, fence);
    }

    // The target compares against the trimmed, lowercased lifecycle.
    let sandbox = insert_sandbox(pool, " Started ").await?;
    insert_execution(
        pool,
        sandbox,
        1,
        true,
        &Fence::held(Some(owner.as_uuid()), route),
    )
    .await?;
    assert_eq!(complete_attempt(pool, sandbox, 1, owner).await?, 1);
    assert_eq!(
        read_fence(pool, sandbox, 1).await?,
        Fence::held(None, route)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn releasing_or_giving_up_an_attempt_loses_to_another_owner() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let owner = attempt();
    let other = attempt();

    for give_up in [false, true] {
        for (fence, generation, active) in [
            (Fence::held(Some(other.as_uuid()), None), 1, true),
            (Fence::held(None, None), 1, true),
            (Fence::held(Some(owner.as_uuid()), None), 2, true),
            (Fence::held(Some(owner.as_uuid()), None), 1, false),
        ] {
            let sandbox = insert_sandbox(pool, "starting").await?;
            insert_execution(pool, sandbox, generation, active, &fence).await?;
            assert_eq!(disarm_attempt_completion(pool, sandbox, 1, owner).await?, 0);
            assert_eq!(read_fence(pool, sandbox, generation).await?, fence);
            let changed = if give_up {
                give_up_attempt(pool, sandbox, 1, owner).await?
            } else {
                release_finished_attempt(pool, sandbox, 1, owner).await?
            };
            assert_eq!(changed, 0, "give_up={give_up} {fence:?}");
            assert_eq!(read_fence(pool, sandbox, generation).await?, fence);
        }
    }

    // A finished release clears the lease unless delete owns the sandbox; a
    // give-up keeps it, cut to the transaction's start.
    for lc in ["deleting", "deleted"] {
        let sbx = insert_sandbox(pool, lc).await?;
        let held = Fence::held(Some(owner.as_uuid()), None);
        insert_execution(pool, sbx, 1, true, &held).await?;
        assert_eq!(release_finished_attempt(pool, sbx, 1, owner).await?, 0);
        assert_eq!(read_fence(pool, sbx, 1).await?, held);
    }
    let sandbox = insert_sandbox(pool, "starting").await?;
    insert_execution(
        pool,
        sandbox,
        1,
        true,
        &Fence::held(Some(owner.as_uuid()), None),
    )
    .await?;
    step![let (t0, n) = (exec_ts!(pool, sandbox).await?, release_finished_attempt(pool, sandbox, 1, owner).await?); assert!(n == 1 && exec_ts!(pool, sandbox).await? == t0 + time::Duration::MICROSECOND);];
    assert_eq!(read_fence(pool, sandbox, 1).await?, Fence::held(None, None));

    let sandbox = insert_sandbox(pool, "starting").await?;
    insert_execution(
        pool,
        sandbox,
        1,
        true,
        &Fence::held(Some(owner.as_uuid()), None),
    )
    .await?;
    assert_eq!(give_up_attempt(pool, sandbox, 1, owner).await?, 1);
    assert_eq!(
        read_fence(pool, sandbox, 1).await?,
        Fence {
            lease_live: Some(false),
            ..Fence::held(None, None)
        }
    );
    let ds = insert_sandbox(pool, "creating").await?;
    insert_execution(
        pool,
        ds,
        1,
        true,
        &Fence::held(Some(owner.as_uuid()), Some(owner.as_uuid())),
    )
    .await?;
    let mut dc = pool.acquire().await?;
    assert_eq!(disarm_attempt_completion(&mut *dc, ds, 1, owner).await?, 1);
    assert_eq!(
        claim_attempt_with_published_route(&mut *dc, ds, 1, other, "started", 60).await?,
        None
    );
    assert_eq!(
        read_fence(pool, ds, 1).await?,
        Fence {
            state: "created".to_owned(),
            activation_attempt_target_state: None,
            ..Fence::held(Some(owner.as_uuid()), Some(owner.as_uuid()))
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn abandoning_for_a_suspend_loses_outside_suspend_or_to_another_owner() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let owner = attempt();
    let other = attempt();

    // A suspended sandbox that owns none of these executions: the
    // lifecycle guard reads the execution's own sandbox.
    insert_sandbox(pool, "suspended").await?;
    for (lifecycle, fence, generation, active) in [
        ("started", Fence::held(Some(owner.as_uuid()), None), 1, true),
        (
            "suspending",
            Fence::held(Some(owner.as_uuid()), None),
            1,
            true,
        ),
        (
            "suspended",
            Fence::held(Some(other.as_uuid()), None),
            1,
            true,
        ),
        (
            "suspended",
            Fence::held(Some(owner.as_uuid()), None),
            2,
            true,
        ),
        (
            "restoring",
            Fence::held(Some(owner.as_uuid()), None),
            1,
            false,
        ),
    ] {
        let sandbox = insert_sandbox(pool, lifecycle).await?;
        insert_execution(pool, sandbox, generation, active, &fence).await?;
        assert_eq!(
            abandon_attempt_superseded_by_suspend(pool, sandbox, 1, owner).await?,
            0
        );
        assert_eq!(read_fence(pool, sandbox, generation).await?, fence);
    }

    for lifecycle in ["suspended", "restoring"] {
        let sandbox = insert_sandbox(pool, lifecycle).await?;
        insert_execution(
            pool,
            sandbox,
            1,
            true,
            &Fence::held(Some(owner.as_uuid()), None),
        )
        .await?;
        let t0 = exec_ts!(pool, sandbox).await?;
        assert_eq!(
            abandon_attempt_superseded_by_suspend(pool, sandbox, 1, owner).await?,
            1
        );
        assert_eq!(
            exec_ts!(pool, sandbox).await?,
            t0 + time::Duration::MICROSECOND
        );
        assert_eq!(read_fence(pool, sandbox, 1).await?, Fence::held(None, None));
    }
    step![let (sbx, tok, mut cf) = (insert_sandbox(pool, "restoring").await?, Uuid::now_v7(), Fence::held(Some(owner.as_uuid()), None)); (cf.state, cf.pod_uid) = ("creating".into(), None); insert_execution(pool, sbx, 1, true, &cf).await?; sqlx::query(sql!("UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '1m' WHERE id = $1")).bind(sbx).bind(tok).execute(pool).await?; sqlx::query(sql!("UPDATE sandbox_k8s_executions SET restore_dispatch_fence_token = $2, restore_dispatch_fence_expires_at = NOW() - INTERVAL '1s' WHERE sandbox_id = $1")).bind(sbx).bind(tok).execute(pool).await?; let (t0, mut tx) = (exec_ts!(pool, sbx).await?, pool.begin().await?); let taken = crate::restore_dispatch_fence::take_over_unsent_user_restore(&mut *tx, sbx, 60, Uuid::now_v7()).await?; tx.commit().await?; assert!(taken.is_some() && exec_ts!(pool, sbx).await? > t0);];
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn claims_lose_to_an_execution_their_route_publication_does_not_fit() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let claimant = attempt();
    let route = Some(attempt().as_uuid());
    let fresh = |state: &str| Fence {
        state: state.to_owned(),
        pod_uid: None,
        ..Fence::held(None, None)
    };
    let fresh_with_blank_uid = Fence {
        pod_uid: Some("  ".to_owned()),
        ..fresh("creating")
    };

    #[derive(Clone, Copy, Debug)]
    enum Claim {
        PublishedRoute,
        InitializeRoute,
        AdoptLegacy,
    }
    async fn claim(
        pool: &PgPool,
        kind: Claim,
        sandbox: SandboxId,
        attempt: SandboxActivationAttemptId,
    ) -> Result<Option<(Uuid, time::OffsetDateTime)>, sqlx::Error> {
        let mut conn = pool.acquire().await?;
        let conn = &mut *conn;
        match kind {
            Claim::PublishedRoute => claim_attempt_with_published_route(
                conn,
                sandbox,
                1,
                attempt,
                "started",
                LEASE_TTL_SECS,
            )
            .await
            .map_err(sqlx::Error::from),
            Claim::InitializeRoute => claim_attempt_initializing_route(
                conn,
                sandbox,
                1,
                attempt,
                "started",
                LEASE_TTL_SECS,
            )
            .await
            .map_err(sqlx::Error::from),
            Claim::AdoptLegacy => claim_attempt_adopting_legacy_route(
                conn,
                sandbox,
                1,
                attempt,
                "started",
                LEASE_TTL_SECS,
            )
            .await
            .map_err(sqlx::Error::from),
        }
    }

    for (kind, fence, generation, active) in [
        // No published route; another generation; a retired execution.
        (Claim::PublishedRoute, Fence::held(None, None), 1, true),
        (Claim::PublishedRoute, Fence::held(None, route), 2, true),
        (Claim::PublishedRoute, Fence::held(None, route), 1, false),
        // A recorded pod UID; a route already published; past `creating`
        // and `recovering`; another generation; a retired execution.
        (
            Claim::InitializeRoute,
            Fence {
                pod_uid: Some("pod-uid-1".to_owned()),
                ..fresh("creating")
            },
            1,
            true,
        ),
        (
            Claim::InitializeRoute,
            Fence {
                route_activation_id: route,
                ..fresh("creating")
            },
            1,
            true,
        ),
        (Claim::InitializeRoute, fresh("created"), 1, true),
        (Claim::InitializeRoute, fresh("creating"), 2, true),
        (Claim::InitializeRoute, fresh("creating"), 1, false),
        // A route already published; no pod UID, or a blank one; another
        // generation; a retired execution.
        (Claim::AdoptLegacy, Fence::held(None, route), 1, true),
        (Claim::AdoptLegacy, fresh("running"), 1, true),
        (Claim::AdoptLegacy, fresh_with_blank_uid.clone(), 1, true),
        (Claim::AdoptLegacy, Fence::held(None, None), 2, true),
        (Claim::AdoptLegacy, Fence::held(None, None), 1, false),
    ] {
        let sandbox = insert_sandbox(pool, "starting").await?;
        insert_execution(pool, sandbox, generation, active, &fence).await?;
        assert_eq!(
            claim(pool, kind, sandbox, claimant).await?,
            None,
            "{kind:?} {fence:?} generation {generation} active {active}"
        );
        assert_eq!(read_fence(pool, sandbox, generation).await?, fence);
    }

    // Each claim wins on the execution it fits. The claims check no owner,
    // so the published-route case's expired owner is simply replaced.
    let expired = Some(attempt().as_uuid());
    for (kind, fence, claimed) in [
        (
            Claim::PublishedRoute,
            Fence {
                lease_live: Some(false),
                ..Fence::held(expired, route)
            },
            Fence::held(Some(claimant.as_uuid()), route),
        ),
        (
            Claim::InitializeRoute,
            fresh("recovering"),
            Fence {
                state: "recovering".to_owned(),
                pod_uid: None,
                ..Fence::held(Some(claimant.as_uuid()), Some(claimant.as_uuid()))
            },
        ),
        (
            Claim::InitializeRoute,
            fresh_with_blank_uid,
            Fence {
                state: "creating".to_owned(),
                pod_uid: Some("  ".to_owned()),
                ..Fence::held(Some(claimant.as_uuid()), Some(claimant.as_uuid()))
            },
        ),
        (
            Claim::AdoptLegacy,
            Fence::held(None, None),
            Fence::held(Some(claimant.as_uuid()), None),
        ),
    ] {
        let sandbox = insert_sandbox(pool, "starting").await?;
        insert_execution(pool, sandbox, 1, true, &fence).await?;
        step![let (t0, (got_u, t1)) = (exec_ts!(pool, sandbox).await?, claim(pool, kind, sandbox, claimant).await?.unwrap()); assert!(got_u == claimant.as_uuid() && t1 > t0);];
        assert_eq!(read_fence(pool, sandbox, 1).await?, claimed, "{kind:?}");
    }
    Ok(())
}

/// Whether another transaction's `FOR KEY SHARE NOWAIT` on the execution
/// row fails with `lock_not_available`. Only `FOR UPDATE` refuses it, so
/// this pins the lock's mode.
async fn key_share_blocked(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<bool> {
    let mut probe = pool.begin().await?;
    let result = sqlx::query(sql!(
        "SELECT 1 FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2
          FOR KEY SHARE NOWAIT"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_optional(&mut *probe)
    .await;
    probe.rollback().await?;
    match result {
        Ok(_) => Ok(false),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => Ok(true),
        Err(error) => Err(error.into()),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn locking_the_attempt_owner_holds_the_active_generation_until_the_transaction_ends()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let owner = attempt();
    let route = attempt();
    let sandbox = insert_sandbox(pool, "starting").await?;
    insert_execution(pool, sandbox, 1, false, &Fence::held(None, None)).await?;
    insert_execution(
        pool,
        sandbox,
        2,
        true,
        &Fence::held(Some(owner.as_uuid()), Some(route.as_uuid())),
    )
    .await?;
    // Another sandbox's active execution at generation 1, where this
    // sandbox's execution is retired: the lock reads and locks only
    // `sandbox_id`'s rows.
    let neighbour = insert_sandbox(pool, "starting").await?;
    insert_execution(
        pool,
        neighbour,
        1,
        true,
        &Fence::held(Some(attempt().as_uuid()), None),
    )
    .await?;

    // A generation that isn't the active one reads nothing and locks
    // nothing.
    for generation in [1, 3] {
        let mut tx = pool.begin().await?;
        assert_eq!(
            lock_attempt_owner(&mut *tx, sandbox, generation).await?,
            None
        );
        assert!(!key_share_blocked(pool, sandbox, 1).await?);
        assert!(!key_share_blocked(pool, sandbox, 2).await?);
        assert!(!key_share_blocked(pool, neighbour, 1).await?);
        tx.rollback().await?;
    }

    for commit in [true, false] {
        let mut tx = pool.begin().await?;
        let locked = lock_attempt_owner(&mut *tx, sandbox, 2)
            .await?
            .expect("the active generation");
        assert_eq!(locked.activation_attempt_id, Some(owner.as_uuid()));
        assert_eq!(
            locked.activation_attempt_target_state.as_deref(),
            Some("started")
        );
        assert_eq!(locked.route_activation_id, Some(route.as_uuid()));
        assert!(locked.lease_remaining_secs > 0.0);
        assert!(key_share_blocked(pool, sandbox, 2).await?);
        assert!(!key_share_blocked(pool, sandbox, 1).await?);
        assert!(!key_share_blocked(pool, neighbour, 1).await?);
        if commit {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        assert!(!key_share_blocked(pool, sandbox, 2).await?);
    }

    // An expired lease reads as zero seconds left, never negative.
    let expired = insert_sandbox(pool, "starting").await?;
    insert_execution(
        pool,
        expired,
        1,
        true,
        &Fence {
            lease_live: Some(false),
            ..Fence::held(Some(owner.as_uuid()), None)
        },
    )
    .await?;
    let mut tx = pool.begin().await?;
    let locked = lock_attempt_owner(&mut *tx, expired, 1).await?;
    assert_eq!(locked.map(|owner| owner.lease_remaining_secs), Some(0.0));
    step![sqlx::query(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() + INTERVAL '15 milliseconds' WHERE sandbox_id = $1 AND generation = 1")).bind(expired).execute(&mut *tx).await?; let (wait_q, dl) = (sql!("SELECT NOW() < activation_attempt_expires_at, clock_timestamp() >= activation_attempt_expires_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"), std::time::Instant::now() + std::time::Duration::from_secs(2)); let live = loop { let (l, past): (bool, bool) = sqlx::query_as(wait_q).bind(expired).fetch_one(&mut *tx).await?; assert!(past || std::time::Instant::now() < dl); if past { break l; } tokio::time::sleep(std::time::Duration::from_millis(2)).await; }; let locked = lock_attempt_owner(&mut *tx, expired, 1).await?; tx.rollback().await?; assert!(live && locked.map(|o| o.lease_remaining_secs) == Some(0.0));];
    Ok(())
}

#[tokio::test]
async fn disarmed_attempt_fences_claims_and_metadata_writers_before_and_after_expiry() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let owner = SandboxActivationAttemptId::new();
    let contender = SandboxActivationAttemptId::new();
    let sandbox = insert_sandbox(pool, "creating").await?;
    insert_execution(
        pool,
        sandbox,
        1,
        true,
        &Fence {
            state: "running".into(),
            pod_uid: Some("pod-uid-disarm".into()),
            activation_attempt_id: Some(owner.as_uuid()),
            activation_attempt_target_state: Some("started".into()),
            route_activation_id: Some(owner.as_uuid()),
            lease_live: Some(true),
        },
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_ip = '10.0.0.7'::INET WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    let ts_before = exec_ts!(pool, sandbox).await?;

    // Disarming clears target_state + pod_ip, demotes running -> created, and preserves attempt_id + expiry + updated_at.
    assert_eq!(
        disarm_attempt_completion(pool, sandbox, 1, contender).await?,
        0
    );
    assert_eq!(disarm_attempt_completion(pool, sandbox, 1, owner).await?, 1);
    assert_eq!(exec_ts!(pool, sandbox).await?, ts_before);
    let (state, pod_ip, target): (String, Option<String>, Option<String>) = sqlx::query_as(sql!(
        "SELECT state, host(pod_ip), activation_attempt_target_state
           FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert_eq!((state.as_str(), pod_ip, target), ("created", None, None));

    // (a) Live lease: both unmodified base predicate (attempt_id.is_some() && lease_remaining_secs > 0.0)
    // and new writers observe a live lease on the disarmed row.
    {
        let mut tx = pool.begin().await?;
        let locked = lock_attempt_owner(&mut *tx, sandbox, 1)
            .await?
            .expect("disarmed active row");
        assert_eq!(locked.activation_attempt_id, Some(owner.as_uuid()));
        assert_eq!(locked.activation_attempt_target_state, None);
        assert!(locked.lease_remaining_secs > 0.0);
        tx.rollback().await?;
    }

    // (c) Materialization and pod_placement writers must not re-promote a disarmed row.
    let pod_name: String = sqlx::query_scalar(sql!(
        "SELECT pod_name FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert!(
        !crate::k8s_executions::materialize::record_pod_metadata(
            pool,
            sandbox,
            1,
            Some("pod-uid-disarm"),
            Some("10.0.0.8"),
        )
        .await?
    );
    assert!(
        !crate::k8s_executions::materialize::record_pod_metadata_if_pod_uid(
            pool,
            sandbox,
            1,
            Some("pod-uid-disarm"),
            None,
            None,
            Some("pod-uid-disarm"),
            Some("10.0.0.8"),
        )
        .await?
    );
    assert!(
        !crate::k8s_executions::pod_placement::refresh_selected_route_pod_ip(
            pool,
            sandbox,
            1,
            &pod_name,
            owner,
            "pod-uid-disarm",
            "10.0.0.8",
        )
        .await?
    );
    assert!(
        !crate::k8s_executions::pod_placement::record_confirmed_pod_ip(
            pool,
            sandbox,
            1,
            "pod-uid-disarm",
            "10.0.0.8",
        )
        .await?
    );
    {
        let mut tx = pool.begin().await?;
        assert!(
            !crate::k8s_executions::pod_placement::claim_pod_materialization(
                &mut *tx, sandbox, 1, None,
            )
            .await?
        );
        assert!(
            !crate::k8s_executions::pod_placement::claim_pod_materialization(
                &mut *tx,
                sandbox,
                1,
                Some(owner),
            )
            .await?
        );
        tx.rollback().await?;
    }
    let (state_after, ip_after): (String, Option<String>) = sqlx::query_as(sql!(
        "SELECT state, host(pod_ip) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert_eq!((state_after.as_str(), ip_after), ("created", None));

    // (b) Post-expiry: disarmed rows stay unclaimable across all three claim verbs, while a normal
    // expired attempt (target_state IS NOT NULL) remains claimable.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    {
        let mut tx = pool.begin().await?;
        let locked = lock_attempt_owner(&mut *tx, sandbox, 1)
            .await?
            .expect("expired disarmed row");
        assert_eq!(locked.lease_remaining_secs, 0.0);
        assert_eq!(locked.activation_attempt_target_state, None);
        assert_eq!(
            claim_attempt_with_published_route(
                &mut *tx,
                sandbox,
                1,
                contender,
                "started",
                LEASE_TTL_SECS
            )
            .await?,
            None
        );
        assert!(
            !crate::k8s_executions::pod_placement::claim_pod_materialization(
                &mut *tx, sandbox, 1, None,
            )
            .await?
        );
        assert!(
            !crate::k8s_executions::pod_placement::claim_pod_materialization(
                &mut *tx,
                sandbox,
                1,
                Some(owner),
            )
            .await?
        );
        tx.rollback().await?;
    }

    let legacy_disarmed = insert_sandbox(pool, "creating").await?;
    insert_execution(
        pool,
        legacy_disarmed,
        1,
        true,
        &Fence {
            state: "created".into(),
            pod_uid: Some("pod-uid-legacy".into()),
            activation_attempt_id: Some(owner.as_uuid()),
            activation_attempt_target_state: None,
            route_activation_id: None,
            lease_live: Some(false),
        },
    )
    .await?;
    {
        let mut tx = pool.begin().await?;
        assert_eq!(
            claim_attempt_adopting_legacy_route(
                &mut *tx,
                legacy_disarmed,
                1,
                contender,
                "started",
                LEASE_TTL_SECS
            )
            .await?,
            None
        );
        tx.rollback().await?;
    }

    let init_disarmed = insert_sandbox(pool, "creating").await?;
    insert_execution(
        pool,
        init_disarmed,
        1,
        true,
        &Fence {
            state: "creating".into(),
            pod_uid: None,
            activation_attempt_id: Some(owner.as_uuid()),
            activation_attempt_target_state: None,
            route_activation_id: None,
            lease_live: Some(false),
        },
    )
    .await?;
    {
        let mut tx = pool.begin().await?;
        assert_eq!(
            claim_attempt_initializing_route(
                &mut *tx,
                init_disarmed,
                1,
                contender,
                "started",
                LEASE_TTL_SECS
            )
            .await?,
            None
        );
        tx.rollback().await?;
    }

    // Normal expired attempt (target_state IS NOT NULL) is still claimable.
    let normal_expired = insert_sandbox(pool, "starting").await?;
    insert_execution(
        pool,
        normal_expired,
        1,
        true,
        &Fence {
            state: "created".into(),
            pod_uid: Some("pod-uid-normal".into()),
            activation_attempt_id: Some(owner.as_uuid()),
            activation_attempt_target_state: Some("started".into()),
            route_activation_id: Some(owner.as_uuid()),
            lease_live: Some(false),
        },
    )
    .await?;
    {
        let mut tx = pool.begin().await?;
        let claimed = claim_attempt_with_published_route(
            &mut *tx,
            normal_expired,
            1,
            contender,
            "started",
            LEASE_TTL_SECS,
        )
        .await?;
        assert_eq!(claimed.map(|(id, _)| id), Some(contender.as_uuid()));
        tx.rollback().await?;
    }

    Ok(())
}
