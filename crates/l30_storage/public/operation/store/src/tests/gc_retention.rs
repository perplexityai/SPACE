use std::collections::HashSet;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::{
    plan::{PLAN_CACHE_MODES, explain_prepared},
    try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_postgres_pool::Executor;
use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType, PublicSandboxId};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::PgPool;
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

use super::{SEED_USER, operations, seed_org};

const E0: &str = "sha256:00000000000000000000000000000000000000000000000000000000000000e0";
const E1: &str = "sha256:11111111111111111111111111111111111111111111111111111111111111e1";

#[derive(Clone, Copy)]
enum Op {
    Stop,
    StopDone,
    Kill,
    Delete,
    Roll(bool),
    Wake,
    WakeDone,
    Restore,
    Checkpoint,
}

impl Op {
    fn spec(self) -> (OperationKind, Value, Value) {
        let done = json!({ "controller_response": { "already_completed": true } });
        let e = || json!({});
        match self {
            Self::Stop => (OperationKind::StopSandbox, e(), e()),
            Self::StopDone => (OperationKind::StopSandbox, e(), done),
            Self::Kill => (OperationKind::KillSandbox, e(), e()),
            Self::Delete => (OperationKind::DeleteSandbox, e(), e()),
            Self::Roll(a) => (
                OperationKind::RollbackSandbox,
                json!({ "rollback": { "auto_restart": a } }),
                e(),
            ),
            Self::Wake => (OperationKind::WakeSandbox, e(), e()),
            Self::WakeDone => (OperationKind::WakeSandbox, e(), done),
            Self::Restore => (OperationKind::RestoreSandbox, e(), e()),
            Self::Checkpoint => (OperationKind::CheckpointSandbox, e(), e()),
        }
    }
}

struct Fx {
    org_id: OrgId,
    user_id: UserId,
    now: OffsetDateTime,
}

impl Fx {
    async fn init(pool: &PgPool) -> TestResult<Self> {
        let org_id = seed_org()?;
        let user_id = UserId::from_uuid(Uuid::parse_str(SEED_USER)?);
        let now: OffsetDateTime = sqlx::query_scalar(sql!("SELECT NOW()"))
            .fetch_one(pool)
            .await?;
        Ok(Self {
            org_id,
            user_id,
            now,
        })
    }

    async fn sbx(
        &self,
        exec: impl Executor<'_>,
        lc: SandboxLifecycle,
        changed_at: OffsetDateTime,
    ) -> TestResult<SandboxId> {
        let id = SandboxId::new();
        sqlx::query(sql!(
            "INSERT INTO sandboxes (
                 id, user_id, org_id, managed_by, lifecycle, placement,
                 lifecycle_changed_at, network_policy_generation
             )
             VALUES ($1, $2, $3, 'space', $4, 'on_node', $5, 1)"
        ))
        .bind(id)
        .bind(self.user_id)
        .bind(self.org_id)
        .bind(lc.as_str())
        .bind(changed_at)
        .execute(exec.into_sqlx())
        .await?;
        Ok(id)
    }

    async fn campaign(
        &self,
        exec: impl Executor<'_>,
        kind: &str,
        phase: &str,
        created_at: OffsetDateTime,
    ) -> TestResult<Uuid> {
        Ok(sqlx::query_scalar(sql!(
            "INSERT INTO runtime_upgrade_campaigns (
                 from_environment_ref, to_environment_ref, kind, phase,
                 max_in_flight_per_node, max_in_flight_per_cluster, failure_budget,
                 include_running, reason, created_at, finished_at
             )
             VALUES ($1, $2, $3, $4, 1, 4, 2, $5, 'gc test', $6,
                     CASE WHEN $4 IN ('completed', 'aborted') THEN NOW() END)
             RETURNING id"
        ))
        .bind(E0)
        .bind(E1)
        .bind(kind)
        .bind(phase)
        .bind(kind == "sandboxes")
        .bind(created_at)
        .fetch_one(exec.into_sqlx())
        .await?)
    }

    async fn item(
        &self,
        exec: impl Executor<'_>,
        cid: Uuid,
        sbx: SandboxId,
        phase: &str,
        attempts: i64,
        lease: Option<OffsetDateTime>,
    ) -> TestResult<()> {
        let in_flight = phase == "in_flight";
        sqlx::query(sql!(
            "INSERT INTO runtime_upgrade_items (
                 campaign_id, subject_kind, subject_id, phase, attempts,
                 lease_token, lease_expires_at
             )
             VALUES ($1, 'sandbox', $2, $3, $4, $5, $6)"
        ))
        .bind(cid)
        .bind(sbx)
        .bind(phase)
        .bind(attempts)
        .bind(in_flight.then(Uuid::now_v7))
        .bind(in_flight.then(|| lease.unwrap_or_else(|| self.now + Duration::minutes(5))))
        .execute(exec.into_sqlx())
        .await?;
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    async fn op_raw(
        &self,
        exec: impl Executor<'_>,
        target_type: Option<&OperationTargetType>,
        target_id: Option<&str>,
        op: Op,
        state: &str,
        requested_at: OffsetDateTime,
        completed_at: Option<OffsetDateTime>,
    ) -> TestResult<Uuid> {
        let (kind, payload_json, result_json) = op.spec();
        Ok(sqlx::query_scalar(sql!(
            "INSERT INTO public_operations (
                 operation_id, org_id, actor_user_id, api_product, kind,
                 target_type, target_id, state, payload_json, result_json,
                 requested_at, completed_at, gc_after
             )
             VALUES ($1, $2, $3, 'native', $4, $5, $6, $7, $8, $9, $10, $11, $12)
             RETURNING operation_id"
        ))
        .bind(OperationId::new().as_uuid())
        .bind(self.org_id)
        .bind(self.user_id)
        .bind(kind.as_str())
        .bind(target_type.map(OperationTargetType::as_str))
        .bind(target_id)
        .bind(state)
        .bind(payload_json)
        .bind(result_json)
        .bind(requested_at)
        .bind(completed_at)
        .bind(self.now - Duration::minutes(5))
        .fetch_one(exec.into_sqlx())
        .await?)
    }

    async fn op(
        &self,
        exec: impl Executor<'_>,
        sbx: SandboxId,
        op: Op,
        ts: OffsetDateTime,
    ) -> TestResult<Uuid> {
        let target = PublicSandboxId::from(sbx).to_string();
        let tt = OperationTargetType::Sandbox;
        self.op_raw(
            exec,
            Some(&tt),
            Some(&target),
            op,
            "succeeded",
            ts - Duration::seconds(1),
            Some(ts),
        )
        .await
    }
}

async fn insert_idempotency(
    pool: &PgPool,
    org_id: OrgId,
    op_id: Uuid,
    with_response: bool,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO public_idempotency_records (
             id, org_id, api_product, method, path_template,
             idempotency_key, request_fingerprint, operation_id, response_json
         )
         VALUES ($1, $2, 'native', 'POST', '/v1/sandboxes/{id}/stop', $3, $4, $5, $6)"
    ))
    .bind(id)
    .bind(org_id)
    .bind(format!("key-{id}"))
    .bind("a".repeat(64))
    .bind(op_id)
    .bind(with_response.then(|| json!({ "status": "ok" })))
    .execute(pool)
    .await?;
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn delete_due_for_gc_retains_bounded_campaign_receipts_and_collects_superseded_ones()
-> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let fx = Fx::init(&db.pool).await?;
    let s = Duration::seconds;
    let c_at = fx.now - s(30);
    let t_old = fx.now - s(50);
    let t_lc = fx.now - s(40);
    let t_pre = fx.now - s(35);
    let t_post = fx.now - s(10);

    // 1. Enrolled active-item matrix (`pending`/`in_flight`/`failed` on resumable
    //    campaigns, plus unexpired `in_flight` on `aborted`).
    for (c_phase, i_phase, lease_delta, op, ts, keep) in [
        ("canary", "pending", None, Op::Stop, t_post, true),
        ("rolling", "in_flight", Some(s(60)), Op::Kill, t_post, true),
        ("paused", "failed", None, Op::Delete, t_post, true),
        ("paused", "pending", None, Op::Roll(false), t_pre, true),
        ("paused", "pending", None, Op::Roll(true), t_post, true),
        ("paused", "pending", None, Op::Wake, t_post, true),
        ("paused", "pending", None, Op::Restore, t_post, true),
        ("paused", "pending", None, Op::WakeDone, t_post, true),
        ("paused", "pending", None, Op::StopDone, t_post, true),
        ("aborted", "in_flight", Some(s(60)), Op::Stop, t_post, true),
        ("paused", "pending", None, Op::Wake, t_pre, false),
        ("paused", "pending", None, Op::Roll(true), t_pre, false),
        ("paused", "pending", None, Op::StopDone, t_pre, false),
        ("paused", "pending", None, Op::Checkpoint, t_post, false),
        ("aborted", "in_flight", Some(s(-5)), Op::Stop, t_post, false),
        ("aborted", "pending", None, Op::Stop, t_post, false),
        (
            "completed",
            "in_flight",
            Some(s(60)),
            Op::Stop,
            t_post,
            false,
        ),
        ("canary", "done", None, Op::Stop, t_post, false),
    ] {
        let mut tx = db.pool.begin().await?;
        let cid = fx
            .campaign(&mut *tx, "sandbox_force_restarts", c_phase, c_at)
            .await?;
        let sbx = fx.sbx(&mut *tx, SandboxLifecycle::Stopped, t_lc).await?;
        fx.item(
            &mut *tx,
            cid,
            sbx,
            i_phase,
            1,
            lease_delta.map(|d| fx.now + d),
        )
        .await?;
        let op_id = fx.op(&mut *tx, sbx, op, ts).await?;
        let del = operations::delete_due_for_gc(&mut *tx, 50).await?;
        assert_eq!(
            !del.operations.contains(&op_id),
            keep,
            "({c_phase}, {i_phase})"
        );
        tx.rollback().await?;
    }

    // 2. Superseded post-campaign stops/wakes on a `failed` item are collected.
    {
        let mut tx = db.pool.begin().await?;
        let cid = fx
            .campaign(&mut *tx, "sandbox_force_restarts", "paused", c_at)
            .await?;
        let sbx = fx.sbx(&mut *tx, SandboxLifecycle::Started, t_lc).await?;
        fx.item(&mut *tx, cid, sbx, "failed", 2, None).await?;
        let old_stop = fx.op(&mut *tx, sbx, Op::Stop, c_at + s(2)).await?;
        let old_wake = fx.op(&mut *tx, sbx, Op::Wake, c_at + s(4)).await?;
        let new_stop = fx.op(&mut *tx, sbx, Op::Stop, c_at + s(6)).await?;
        let new_wake = fx.op(&mut *tx, sbx, Op::Wake, c_at + s(8)).await?;
        let gone: HashSet<Uuid> = operations::delete_due_for_gc(&mut *tx, 50)
            .await?
            .operations
            .into_iter()
            .collect();
        assert!(gone.contains(&old_stop) && gone.contains(&old_wake));
        assert!(!gone.contains(&new_stop) && !gone.contains(&new_wake));
        tx.rollback().await?;
    }

    // 3. Active vs non-active `SandboxLifecycle` sweep (both before any campaign
    //    exists and during a `paused` campaign): retain unshielded stops `>= t_lc`
    //    only on the 10 scanned lifecycles, and collect standalone `wake` receipts.
    for with_campaign in [false, true] {
        for &lc in SandboxLifecycle::all() {
            let expect_retained = match lc {
                SandboxLifecycle::Started
                | SandboxLifecycle::Paused
                | SandboxLifecycle::Creating
                | SandboxLifecycle::Starting
                | SandboxLifecycle::Stopping
                | SandboxLifecycle::Pausing
                | SandboxLifecycle::Resuming
                | SandboxLifecycle::Suspending
                | SandboxLifecycle::Restoring
                | SandboxLifecycle::Checkpointing => true,
                SandboxLifecycle::Created
                | SandboxLifecycle::Suspended
                | SandboxLifecycle::Stopped
                | SandboxLifecycle::Deleting
                | SandboxLifecycle::Quarantined
                | SandboxLifecycle::Failed => false,
            };
            let mut tx = db.pool.begin().await?;
            if with_campaign {
                fx.campaign(&mut *tx, "sandbox_force_restarts", "paused", c_at)
                    .await?;
            }
            let sbx = fx.sbx(&mut *tx, lc, t_lc).await?;
            let stop_id = fx.op(&mut *tx, sbx, Op::Stop, t_pre).await?;
            let wake_sbx = fx.sbx(&mut *tx, lc, t_lc).await?;
            let wake_id = fx.op(&mut *tx, wake_sbx, Op::Wake, t_post).await?;
            let del = operations::delete_due_for_gc(&mut *tx, 50).await?;
            assert_eq!(
                !del.operations.contains(&stop_id),
                expect_retained,
                "{lc:?}"
            );
            assert!(del.operations.contains(&wake_id), "{lc:?} wake");
            tx.rollback().await?;
        }
    }

    // 4. Implicit-wake floor (`< lifecycle_changed_at`), `skipped` items across
    //    active vs stopped lifecycles, `requested_at` fallback, and invalid targets.
    {
        let mut tx = db.pool.begin().await?;
        fx.campaign(&mut *tx, "sandboxes", "canary", c_at).await?;
        let cid = fx
            .campaign(&mut *tx, "sandbox_force_restarts", "rolling", c_at)
            .await?;
        let sbx_t = OperationTargetType::Sandbox;
        let woke_sbx = fx.sbx(&mut *tx, SandboxLifecycle::Started, t_lc).await?;
        let skip_4 = fx.sbx(&mut *tx, SandboxLifecycle::Paused, t_lc).await?;
        let skip_5 = fx.sbx(&mut *tx, SandboxLifecycle::Paused, t_lc).await?;
        let skip_stopped = fx.sbx(&mut *tx, SandboxLifecycle::Stopped, t_lc).await?;
        fx.item(&mut *tx, cid, skip_4, "skipped", 4, None).await?;
        fx.item(&mut *tx, cid, skip_5, "skipped", 5, None).await?;
        fx.item(&mut *tx, cid, skip_stopped, "skipped", 1, None)
            .await?;

        let keep_skip_5 = fx.op(&mut *tx, skip_5, Op::Stop, t_pre).await?;
        let drop_woke = fx.op(&mut *tx, woke_sbx, Op::Stop, t_old).await?;
        let drop_skip_stopped = fx.op(&mut *tx, skip_stopped, Op::Stop, t_pre).await?;
        let skip_4_t = PublicSandboxId::from(skip_4).to_string();
        let woke_t = PublicSandboxId::from(woke_sbx).to_string();
        let upper_t = format!("sbx_{}", woke_sbx.as_uuid().to_string().to_uppercase());
        let st = Some(&sbx_t);
        let mut raw_ids = Vec::new();
        for (tt, tid, state, req, done) in [
            (st, Some(skip_4_t.as_str()), "succeeded", t_pre, None),
            (st, Some(woke_t.as_str()), "failed", t_post, Some(t_post)),
            (
                st,
                Some(upper_t.as_str()),
                "succeeded",
                t_post,
                Some(t_post),
            ),
            (
                st,
                Some("sbx_not-a-uuid"),
                "succeeded",
                t_post,
                Some(t_post),
            ),
            (
                None,
                Some(woke_t.as_str()),
                "succeeded",
                t_post,
                Some(t_post),
            ),
            (None, None, "succeeded", t_post, Some(t_post)),
        ] {
            raw_ids.push(
                fx.op_raw(&mut *tx, tt, tid, Op::Stop, state, req, done)
                    .await?,
            );
        }
        let [
            keep_skip_4,
            drop_failed,
            drop_upper,
            drop_bad,
            drop_null_type,
            drop_null,
        ] = raw_ids[..]
        else {
            unreachable!();
        };

        let gone: HashSet<Uuid> = operations::delete_due_for_gc(&mut *tx, 50)
            .await?
            .operations
            .into_iter()
            .collect();
        for id in [keep_skip_4, keep_skip_5] {
            assert!(!gone.contains(&id));
        }
        for id in [
            drop_woke,
            drop_skip_stopped,
            drop_failed,
            drop_upper,
            drop_bad,
            drop_null_type,
            drop_null,
        ] {
            assert!(gone.contains(&id));
        }
        tx.rollback().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_due_for_gc_orders_shielded_stops_cleans_idempotency_skips_locked_and_fences_campaigns()
-> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let mut conn = db.pool.acquire().await?;
    let fx = Fx::init(&db.pool).await?;
    let s = Duration::seconds;
    let c_at = fx.now - s(20);
    let t_lc = fx.now - s(60);
    let cid = fx
        .campaign(&mut *conn, "sandbox_force_restarts", "paused", c_at)
        .await?;

    let shielded_sbx = fx.sbx(&mut *conn, SandboxLifecycle::Started, t_lc).await?;
    let old_stop = fx
        .op(&mut *conn, shielded_sbx, Op::Stop, fx.now - s(40))
        .await?;
    let boot = fx
        .op(&mut *conn, shielded_sbx, Op::Roll(true), fx.now - s(30))
        .await?;

    let tied_sbx = fx.sbx(&mut *conn, SandboxLifecycle::Started, t_lc).await?;
    let t_tie = fx.now - s(35);
    let tie_a = fx.op(&mut *conn, tied_sbx, Op::Stop, t_tie).await?;
    let tie_b = fx.op(&mut *conn, tied_sbx, Op::Wake, t_tie).await?;
    let (low_stop, high_wake) = if tie_a < tie_b {
        (tie_a, tie_b)
    } else {
        sqlx::query(sql!(
            "UPDATE public_operations
             SET kind = CASE WHEN operation_id = $1 THEN $3 ELSE $4 END
             WHERE operation_id IN ($1, $2)"
        ))
        .bind(tie_a)
        .bind(tie_b)
        .bind(OperationKind::WakeSandbox.as_str())
        .bind(OperationKind::StopSandbox.as_str())
        .execute(&mut *conn)
        .await?;
        (tie_b, tie_a)
    };

    let kept_sbx = fx.sbx(&mut *conn, SandboxLifecycle::Stopped, t_lc).await?;
    fx.item(&mut *conn, cid, kept_sbx, "pending", 1, None)
        .await?;
    let kept_stop = fx
        .op(&mut *conn, kept_sbx, Op::Stop, fx.now - s(15))
        .await?;
    let locked_doomed = fx
        .op(&mut *conn, kept_sbx, Op::Checkpoint, fx.now - s(50))
        .await?;
    drop(conn);

    let null_resp_idem = insert_idempotency(&db.pool, fx.org_id, old_stop, false).await?;
    let json_resp_idem = insert_idempotency(&db.pool, fx.org_id, low_stop, true).await?;
    let kept_idem = insert_idempotency(&db.pool, fx.org_id, kept_stop, false).await?;

    sqlx::query(sql!(
        "UPDATE public_operations
         SET gc_after = CASE WHEN operation_id = $1 THEN $3 ELSE $4 END
         WHERE operation_id IN ($1, $2)"
    ))
    .bind(locked_doomed)
    .bind(old_stop)
    .bind(fx.now - Duration::minutes(15))
    .bind(fx.now - Duration::minutes(10))
    .execute(&db.pool)
    .await?;

    assert_eq!(
        operations::delete_due_for_gc(&db.pool, 0).await?,
        operations::DeletedOperations::default()
    );

    let mut lock_tx = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(locked_doomed)
    .execute(&mut *lock_tx)
    .await?;

    let first = operations::delete_due_for_gc(&db.pool, 1).await?;
    assert_eq!(first.operations, vec![old_stop]);
    assert_eq!(first.idempotency_records, vec![null_resp_idem]);
    assert!(first.next_cursor.is_some());

    let tick1 = operations::delete_due_for_gc(&db.pool, 50).await?;
    assert_eq!(
        HashSet::<Uuid>::from_iter(tick1.operations),
        HashSet::from([boot, low_stop])
    );
    assert_eq!(tick1.idempotency_records, vec![json_resp_idem]);
    lock_tx.rollback().await?;

    let tick2 = operations::delete_due_for_gc(&db.pool, 50).await?;
    assert_eq!(
        HashSet::<Uuid>::from_iter(tick2.operations),
        HashSet::from([high_wake, locked_doomed])
    );
    assert!(tick2.idempotency_records.is_empty());

    sqlx::query(sql!(
        "UPDATE runtime_upgrade_campaigns SET phase = 'completed', finished_at = NOW() WHERE id = $1"
    ))
    .bind(cid)
    .execute(&db.pool)
    .await?;
    let tick3 = operations::delete_due_for_gc(&db.pool, 50).await?;
    assert_eq!(tick3.operations, vec![kept_stop]);
    assert_eq!(tick3.idempotency_records, vec![kept_idem]);
    assert_eq!(tick3.next_cursor, None);

    // `share_lock_campaign_retention` shares with concurrent GC callers and
    // blocks exclusive `runtime_upgrade_campaigns/sandbox_force_restarts`.
    let mut gc_a = db.pool.begin().await?;
    let gc_a_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *gc_a)
        .await?;
    operations::share_lock_campaign_retention(&mut *gc_a).await?;
    let mut gc_b = db.pool.begin().await?;
    sqlx::query(sql!("SET LOCAL lock_timeout = '1s'"))
        .execute(&mut *gc_b)
        .await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        operations::share_lock_campaign_retention(&mut *gc_b),
    )
    .await
    .map_err(|_| "second shared retention lock timed out while gc_a held it")??;
    gc_b.commit().await?;

    let mut writer_tx = db.pool.begin().await?;
    let writer_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *writer_tx)
        .await?;
    let writer = tokio::spawn(async move {
        sqlx::query(sql!(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
        ))
        .bind("runtime_upgrade_campaigns/sandbox_force_restarts")
        .execute(&mut *writer_tx)
        .await?;
        writer_tx.commit().await
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let blockers: Vec<i32> = sqlx::query_scalar(sql!("SELECT unnest(pg_blocking_pids($1))"))
            .bind(writer_pid)
            .fetch_all(&db.pool)
            .await?;
        if blockers.contains(&gc_a_pid) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "saw {blockers:?}");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    gc_a.commit().await?;
    tokio::time::timeout(std::time::Duration::from_secs(5), writer).await???;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_due_for_gc_retains_lifecycle_stop_across_campaign_lock_orders() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let fx = Fx::init(&db.pool).await?;
    let t_lc = fx.now - Duration::days(12);
    let t_stop = fx.now - Duration::days(8);
    let expired_gc = fx.now - Duration::days(1);

    for steps in [[false, true], [true, false]] {
        let sbx = fx.sbx(&db.pool, SandboxLifecycle::Started, t_lc).await?;
        let stop_id = fx.op(&db.pool, sbx, Op::Stop, t_stop).await?;
        let normal_started = fx.sbx(&db.pool, SandboxLifecycle::Started, t_lc).await?;
        let normal_paused = fx.sbx(&db.pool, SandboxLifecycle::Paused, t_lc).await?;
        let ordinary_ops = [
            fx.op(&db.pool, normal_started, Op::Wake, t_stop).await?,
            fx.op(&db.pool, normal_started, Op::Checkpoint, t_stop)
                .await?,
            fx.op(&db.pool, normal_paused, Op::StopDone, t_stop).await?,
            fx.op(&db.pool, normal_paused, Op::Wake, t_stop).await?,
        ];
        let mut all_seeded = vec![stop_id];
        all_seeded.extend_from_slice(&ordinary_ops);
        sqlx::query(sql!(
            "UPDATE public_operations SET gc_after = $1 WHERE operation_id = ANY($2)"
        ))
        .bind(expired_gc)
        .bind(&all_seeded)
        .execute(&db.pool)
        .await?;

        let mut cid = None;
        for run_gc in steps {
            if run_gc {
                let mut gc_tx = db.pool.begin().await?;
                operations::share_lock_campaign_retention(&mut *gc_tx).await?;
                let del = operations::delete_due_for_gc(&mut *gc_tx, 50).await?;
                gc_tx.commit().await?;
                assert!(!del.operations.contains(&stop_id));
                for id in ordinary_ops {
                    assert!(del.operations.contains(&id));
                }
            } else {
                let mut camp_tx = db.pool.begin().await?;
                sqlx::query(sql!(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
                ))
                .bind("runtime_upgrade_campaigns/sandbox_force_restarts")
                .execute(&mut *camp_tx)
                .await?;
                cid = Some(
                    fx.campaign(&mut *camp_tx, "sandbox_force_restarts", "canary", fx.now)
                        .await?,
                );
                camp_tx.commit().await?;
            }
        }

        let target = PublicSandboxId::from(sbx).to_string();
        let fenced_state: Option<String> = sqlx::query_scalar(sql!(
            "SELECT p.state
             FROM public_operations p
             WHERE p.org_id = $1
               AND p.target_type = 'sandbox'
               AND p.target_id = $2
               AND p.operation_id = $3
               AND COALESCE(p.completed_at, p.requested_at) >= $4
               AND COALESCE(p.completed_at, p.requested_at) < $5"
        ))
        .bind(fx.org_id)
        .bind(&target)
        .bind(stop_id)
        .bind(t_lc)
        .bind(fx.now + Duration::seconds(1))
        .fetch_optional(&db.pool)
        .await?;
        assert_eq!(fenced_state.as_deref(), Some("succeeded"));

        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'stopped', lifecycle_changed_at = NOW() WHERE id = $1"
        ))
        .bind(sbx)
        .execute(&db.pool)
        .await?;
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_campaigns SET phase = 'completed', finished_at = NOW() WHERE id = $1"
        ))
        .bind(cid.expect("campaign created"))
        .execute(&db.pool)
        .await?;
        assert_eq!(
            operations::delete_due_for_gc(&db.pool, 50)
                .await?
                .operations,
            vec![stop_id]
        );
    }
    Ok(())
}

fn gc_due_prepare_and_args() -> (String, String) {
    (
        format!(
            "PREPARE gc_due (bigint, text, text[], text[], text[], text[], text[], text[], text[], text, text[], text, timestamptz, uuid) AS {}",
            operations::DELETE_DUE_FOR_GC
        ),
        format!(
            "'sandbox_force_restarts', \
             ARRAY['canary','rolling','paused'], ARRAY['pending','in_flight','failed'], \
             ARRAY['stop_sandbox','kill_sandbox','delete_sandbox','rollback_sandbox','start_sandbox','wake_sandbox','restore_sandbox'], \
             ARRAY['stop_sandbox','kill_sandbox','delete_sandbox','rollback_sandbox'], \
             ARRAY['start_sandbox','wake_sandbox','restore_sandbox','rollback_sandbox'], \
             ARRAY['stop_sandbox','kill_sandbox','delete_sandbox'], \
             ARRAY['start_sandbox','wake_sandbox','restore_sandbox'], \
             'rollback_sandbox', \
             ARRAY['started','paused','creating','starting','stopping','pausing','resuming','suspending','restoring','checkpointing'], \
             '{}'",
            PublicSandboxId::PREFIX
        ),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn delete_due_for_gc_plan_stays_bounded_with_retaining_campaign() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (batch, bound) = (10_i64, 320_i64);
    let s = Duration::seconds;
    let fx = Fx::init(&db.pool).await?;
    let (c_at, t_lc) = (fx.now - s(30), fx.now - Duration::days(12));
    let done_at = c_at - s(60);
    let cid = fx
        .campaign(&db.pool, "sandbox_force_restarts", "paused", c_at)
        .await?;
    let done_cid = fx
        .campaign(&db.pool, "sandbox_force_restarts", "completed", done_at)
        .await?;

    let mut conn = db.pool.acquire().await?;
    let item_sbx = fx.sbx(&mut *conn, SandboxLifecycle::Stopped, t_lc).await?;
    fx.item(&mut *conn, cid, item_sbx, "pending", 1, None)
        .await?;
    let shielded_sbx = fx.sbx(&mut *conn, SandboxLifecycle::Started, t_lc).await?;
    for (sbx, op, ts) in [
        (item_sbx, Op::Stop, c_at + s(2)),
        (item_sbx, Op::Wake, c_at + s(4)),
        (shielded_sbx, Op::Stop, c_at - s(22)),
        (shielded_sbx, Op::Wake, c_at - s(18)),
        (shielded_sbx, Op::Stop, c_at - s(14)),
    ] {
        let hist_id = fx.op(&mut *conn, sbx, op, ts).await?;
        sqlx::query(sql!("UPDATE public_operations SET gc_after = NOW() + interval '7 days' WHERE operation_id = $1"))
            .bind(hist_id)
            .execute(&mut *conn)
            .await?;
    }
    let kept_front = [
        fx.op(&mut *conn, item_sbx, Op::Stop, c_at + s(6)).await?,
        fx.op(&mut *conn, item_sbx, Op::Wake, c_at + s(8)).await?,
        fx.op(&mut *conn, shielded_sbx, Op::Wake, c_at - s(6))
            .await?,
    ];
    for (i, id) in kept_front.into_iter().enumerate() {
        sqlx::query(sql!(
            "UPDATE public_operations SET gc_after = NOW() - interval '95 minutes' + make_interval(secs => $2::int) WHERE operation_id = $1"
        ))
        .bind(id)
        .bind(i as i32)
        .execute(&mut *conn)
        .await?;
    }
    drop(conn);

    let mut doomed: Vec<Uuid> = sqlx::query_scalar(sql!(
        "WITH doomed_sandboxes AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, lifecycle_changed_at, network_policy_generation)
             SELECT ('70000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $2, $1, 'space', 'started', 'on_node', NOW() - interval '1 hour', 1
             FROM generate_series(1, $3) AS g
         ),
         doomed_ops AS (
             INSERT INTO public_operations (operation_id, org_id, actor_user_id, api_product, kind, state, target_type, target_id, payload_json, completed_at, gc_after)
             SELECT ('50000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $1, $2, 'native',
                    CASE WHEN g % 2 = 0 THEN $4 ELSE $5 END, 'succeeded', 'sandbox',
                    'sbx_70000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'),
                    '{}'::jsonb, NOW() - interval '15 seconds', NOW() - interval '10 minutes' + make_interval(secs => g::int)
             FROM generate_series(1, $3) AS g
             RETURNING operation_id
         ),
         doomed_idem AS (
             INSERT INTO public_idempotency_records (id, org_id, api_product, method, path_template, idempotency_key, request_fingerprint, operation_id)
             SELECT ('60000000-0000-7000-8000-' || lpad(to_hex(row_number() OVER ()), 12, '0'))::uuid,
                    $1, 'native', 'POST', '/v1/sandboxes', 'doomed-' || operation_id::text, repeat('c', 64), operation_id
             FROM doomed_ops
         )
         SELECT operation_id FROM doomed_ops"
    ))
    .bind(fx.org_id)
    .bind(fx.user_id)
    .bind(batch * 2)
    .bind(OperationKind::WakeSandbox.as_str())
    .bind(OperationKind::CheckpointSandbox.as_str())
    .fetch_all(&db.pool)
    .await?;

    let (prepare, args) = gc_due_prepare_and_args();

    let (mut retained_bulk, mut sweep_blocks, mut prev) =
        (Vec::with_capacity(2_048), Vec::new(), 0_i64);
    for scale in [512_i64, 2_048_i64] {
        let from = prev + 1;
        let added: Vec<Uuid> = sqlx::query_scalar(sql!(
            "WITH seeded_sandboxes AS (
                 INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, lifecycle_changed_at, network_policy_generation)
                 SELECT ('10000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $1, $2, 'space', 'started', 'on_node', $3, 1
                 FROM generate_series($4::bigint, $5::bigint) AS g
             ),
             seeded_done AS (
                 INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts)
                 SELECT $7, 'sandbox', ('10000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, 'done', 1
                 FROM generate_series($4::bigint, $5::bigint) AS g
             )
             INSERT INTO public_operations (operation_id, org_id, actor_user_id, api_product, kind, state, target_type, target_id, payload_json, requested_at, completed_at, gc_after)
             SELECT ('15000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $2, $1, 'native', $6, 'succeeded', 'sandbox',
                    'sbx_10000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'), '{}'::jsonb,
                    $3 + interval '4 days', $3 + interval '4 days' + interval '1 second',
                    NOW() - interval '90 minutes' + make_interval(secs => (g::double precision * 0.01))
             FROM generate_series($4::bigint, $5::bigint) AS g
             RETURNING operation_id"
        ))
        .bind(fx.user_id)
        .bind(fx.org_id)
        .bind(t_lc)
        .bind(from)
        .bind(scale)
        .bind(OperationKind::StopSandbox.as_str())
        .bind(done_cid)
        .fetch_all(&db.pool)
        .await?;
        retained_bulk.extend(added);

        sqlx::query(sql!(
            "WITH seeded_ops AS (
                 INSERT INTO public_operations (operation_id, org_id, actor_user_id, api_product, kind, state, target_type, target_id, payload_json, gc_after)
                 SELECT ('20000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $1, $2, 'native',
                        CASE WHEN g % 2 = 0 THEN $5 ELSE $6 END, CASE WHEN g % 5 = 0 THEN 'running' ELSE 'succeeded' END,
                        'sandbox', 'sbx_40000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'), '{}'::jsonb, NOW() + interval '7 days'
                 FROM generate_series($3::bigint, $4::bigint) AS g
                 RETURNING operation_id
             )
             INSERT INTO public_idempotency_records (id, org_id, api_product, method, path_template, idempotency_key, request_fingerprint, operation_id)
             SELECT ('30000000-0000-7000-8000-' || lpad(to_hex($7::bigint + row_number() OVER ()), 12, '0'))::uuid,
                    $1, 'native', 'POST', '/v1/sandboxes', 'idem-' || operation_id::text, repeat('b', 64), operation_id
             FROM (SELECT operation_id FROM seeded_ops LIMIT $8) AS sub"
        ))
        .bind(fx.org_id)
        .bind(fx.user_id)
        .bind(from * 2 - 1)
        .bind(scale * 2)
        .bind(OperationKind::WakeSandbox.as_str())
        .bind(OperationKind::CreateSandbox.as_str())
        .bind(prev)
        .bind(scale - prev)
        .execute(&db.pool)
        .await?;
        sqlx::query(sql!(
            "VACUUM (ANALYZE) public_operations, public_idempotency_records, runtime_upgrade_campaigns, runtime_upgrade_items, sandboxes"
        ))
        .execute(&db.pool)
        .await?;
        prev = scale;
        let mid_id = retained_bulk[retained_bulk.len() / 2];
        let mid_gc: String = sqlx::query_scalar(sql!(
            "SELECT gc_after::text FROM public_operations WHERE operation_id = $1"
        ))
        .bind(mid_id)
        .fetch_one(&db.pool)
        .await?;
        let mid_tail = format!("'{mid_gc}', '{mid_id}'");

        let mut blocks = [0.0_f64; 2];
        for (idx, mode) in PLAN_CACHE_MODES.into_iter().enumerate() {
            for (lim, tail, cap, measure) in [
                (1, "NULL, NULL", 96.0, false),
                (batch, "NULL, NULL", bound as f64, true),
                (batch, mid_tail.as_str(), bound as f64, true),
            ] {
                let exec = format!("EXECUTE gc_due ({lim}, {args}, {tail})");
                let plan = explain_prepared(&db.pool, &prepare, &exec, mode).await?;
                assert!(
                    plan.rows_handled() <= cap && plan.blocks_touched() <= cap,
                    "{mode} scale={scale} lim={lim} ({tail}): rows={} blocks={}:{}",
                    plan.rows_handled(),
                    plan.blocks_touched(),
                    plan.outline()
                );
                if measure {
                    blocks[idx] = blocks[idx].max(plan.blocks_touched());
                }
            }
        }
        sweep_blocks.push(blocks);
    }
    let [small_blocks, large_blocks] = sweep_blocks[..] else {
        unreachable!();
    };
    for (idx, mode) in PLAN_CACHE_MODES.into_iter().enumerate() {
        assert!(
            large_blocks[idx] <= small_blocks[idx] * 2.0,
            "{mode}: blocks touched grew from {} at 512 retained stops to {} at 2,048 retained stops",
            small_blocks[idx],
            large_blocks[idx],
        );
    }

    let mut cursor = None;
    let mut deleted_ops = Vec::new();
    let mut deleted_idem = 0usize;
    for _ in 0..16 {
        let step = operations::delete_due_for_gc_after(&db.pool, cursor, 512).await?;
        if let (Some(prev), Some(next)) = (cursor, step.next_cursor) {
            assert!((next.gc_after, next.operation_id) > (prev.gc_after, prev.operation_id));
        }
        deleted_ops.extend(step.operations);
        deleted_idem += step.idempotency_records.len();
        cursor = step.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(cursor, None);
    deleted_ops.sort_unstable();
    doomed.sort_unstable();
    assert_eq!(deleted_ops, doomed);
    assert_eq!(deleted_idem, doomed.len());

    let mut all_kept = retained_bulk;
    all_kept.extend_from_slice(&kept_front);
    let count_ops = sql!("SELECT COUNT(*) FROM public_operations WHERE operation_id = ANY($1)");
    let survivors: i64 = sqlx::query_scalar(count_ops)
        .bind(&all_kept)
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(survivors, all_kept.len() as i64);
    let doomed_left: i64 = sqlx::query_scalar(count_ops)
        .bind(&doomed)
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(doomed_left, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_due_for_gc_plan_bounds_same_sandbox_checkpoint_history_and_equal_deadlines()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let fx = Fx::init(&db.pool).await?;
    let t_lc = fx.now - Duration::days(12);
    let mut conn = db.pool.acquire().await?;
    let target_sbx = fx.sbx(&mut *conn, SandboxLifecycle::Started, t_lc).await?;
    let other_sbx = fx.sbx(&mut *conn, SandboxLifecycle::Started, t_lc).await?;
    let stop_at = t_lc + Duration::days(4);
    let stop_id = fx.op(&mut *conn, target_sbx, Op::Stop, stop_at).await?;
    sqlx::query(sql!(
        "UPDATE public_operations SET gc_after = NOW() - interval '2 hours' WHERE operation_id = $1"
    ))
    .bind(stop_id)
    .execute(&mut *conn)
    .await?;
    drop(conn);

    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, actor_user_id, api_product, kind, state, target_type, target_id, payload_json, requested_at, completed_at, gc_after)
         SELECT ('81000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $1, $2, 'native', $3, 'succeeded',
                'sandbox', $4, '{}'::jsonb, $5 + make_interval(secs => g::int), $5 + make_interval(secs => g::int + 1),
                NOW() + interval '7 days' + make_interval(secs => g::int)
         FROM generate_series(1, 8192) AS g"
    ))
    .bind(fx.org_id)
    .bind(fx.user_id)
    .bind(OperationKind::CheckpointSandbox.as_str())
    .bind(PublicSandboxId::from(other_sbx).to_string())
    .bind(stop_at)
    .execute(&db.pool)
    .await?;

    // Seed 2,048 1-operation sandboxes sharing one exact gc_after (-45m, after
    // stop_id's -2h) so fleet target cardinality is skewed and equal-deadline
    // cursor resumption exercises the same fixture.
    let tie_ids: Vec<Uuid> = sqlx::query_scalar(sql!(
        "WITH tie_sandboxes AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, lifecycle_changed_at, network_policy_generation)
             SELECT ('83000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $1, $2, 'space', 'started', 'on_node', $3, 1
             FROM generate_series(1, 2048) AS g
         )
         INSERT INTO public_operations (operation_id, org_id, actor_user_id, api_product, kind, state, target_type, target_id, payload_json, requested_at, completed_at, gc_after)
         SELECT ('84000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $2, $1, 'native', $4, 'succeeded', 'sandbox',
                'sbx_83000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'), '{}'::jsonb,
                $3 + interval '4 days', $3 + interval '4 days' + interval '1 second', $5
         FROM generate_series(1, 2048) AS g
         ORDER BY g ASC
         RETURNING operation_id"
    ))
    .bind(fx.user_id)
    .bind(fx.org_id)
    .bind(t_lc)
    .bind(OperationKind::StopSandbox.as_str())
    .bind(fx.now - Duration::minutes(45))
    .fetch_all(&db.pool)
    .await?;

    let (prepare, args) = gc_due_prepare_and_args();
    let target_id_str = PublicSandboxId::from(target_sbx).to_string();
    let (mut prev, mut ckpt_blocks) = (0_i64, Vec::with_capacity(2));
    for ckpts in [512_i64, 2_048_i64] {
        sqlx::query(sql!(
            "INSERT INTO public_operations (operation_id, org_id, actor_user_id, api_product, kind, state, target_type, target_id, payload_json, requested_at, completed_at, gc_after)
             SELECT ('82000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, $1, $2, 'native', $3, 'succeeded',
                    'sandbox', $4, '{}'::jsonb, $5 + make_interval(secs => g::int), $5 + make_interval(secs => g::int + 1),
                    NOW() + interval '7 days' + make_interval(secs => g::int)
             FROM generate_series($6::bigint, $7::bigint) AS g"
        ))
        .bind(fx.org_id)
        .bind(fx.user_id)
        .bind(OperationKind::CheckpointSandbox.as_str())
        .bind(&target_id_str)
        .bind(stop_at + Duration::seconds(10))
        .bind(prev + 1)
        .bind(ckpts)
        .execute(&db.pool)
        .await?;
        prev = ckpts;
        sqlx::query(sql!("VACUUM (ANALYZE) public_operations, sandboxes"))
            .execute(&db.pool)
            .await?;

        let mut blocks = [0.0_f64; 2];
        for (idx, mode) in PLAN_CACHE_MODES.into_iter().enumerate() {
            let exec = format!("EXECUTE gc_due (1, {args}, NULL, NULL)");
            let plan = explain_prepared(&db.pool, &prepare, &exec, mode).await?;
            assert!(
                plan.rows_handled() <= 48.0 && plan.blocks_touched() <= 64.0,
                "{mode} ckpts={ckpts}: rows={} blocks={}:{}",
                plan.rows_handled(),
                plan.blocks_touched(),
                plan.outline()
            );
            blocks[idx] = plan.blocks_touched();
        }
        ckpt_blocks.push(blocks);
    }
    for (idx, mode) in PLAN_CACHE_MODES.into_iter().enumerate() {
        assert!(
            ckpt_blocks[1][idx] <= ckpt_blocks[0][idx] * 1.5,
            "{mode}: blocks grew from {} at 512 checkpoints to {} at 2,048 checkpoints",
            ckpt_blocks[0][idx],
            ckpt_blocks[1][idx]
        );
    }
    let step = operations::delete_due_for_gc_after(&db.pool, None, 1).await?;
    assert!(step.operations.is_empty());
    assert_eq!(step.next_cursor.map(|c| c.operation_id), Some(stop_id));

    let resume_id = tie_ids[1_023];
    let (resume_ts, resume_gc): (OffsetDateTime, String) = sqlx::query_as(sql!(
        "SELECT gc_after, gc_after::text FROM public_operations WHERE operation_id = $1"
    ))
    .bind(resume_id)
    .fetch_one(&db.pool)
    .await?;
    for mode in PLAN_CACHE_MODES {
        let exec = format!("EXECUTE gc_due (1, {args}, '{resume_gc}', '{resume_id}')");
        let plan = explain_prepared(&db.pool, &prepare, &exec, mode).await?;
        assert!(
            plan.rows_handled() <= 48.0 && plan.blocks_touched() <= 64.0,
            "{mode} equal-gc_after tie cursor: rows={} blocks={}:{}",
            plan.rows_handled(),
            plan.blocks_touched(),
            plan.outline()
        );
    }
    let resumed = operations::delete_due_for_gc_after(
        &db.pool,
        Some(operations::GcCursor {
            gc_after: resume_ts,
            operation_id: resume_id,
        }),
        1,
    )
    .await?;
    assert!(resumed.operations.is_empty());
    assert_eq!(
        resumed.next_cursor.map(|c| c.operation_id),
        Some(tie_ids[1_024])
    );
    Ok(())
}
