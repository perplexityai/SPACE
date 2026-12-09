use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_durations::PositiveDuration;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;
use crate::k8s_executions::ownership_test_fixture::{execution_version, insert_sandbox};
use crate::row_locks::lock_id;

const LEASE_TTL: Duration = Duration::from_secs(300);
const TARGET: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const AUTH: &str = "runtime-environment-test:e1";

fn attempt() -> SandboxActivationAttemptId {
    SandboxActivationAttemptId::from_uuid(Uuid::now_v7())
}

async fn insert_node(
    pool: &PgPool,
    phase: Option<&str>,
    mode: &str,
    engine: Option<&str>,
) -> TestResult<NodeId> {
    let id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_mode, drain_engine, drain_status)
         VALUES ($1, '10.0.0.10'::INET, 'worker', 'k8s', 'registered', $2, $3, $4,
                 CASE WHEN $4::TEXT IS NULL THEN NULL ELSE '{\"generation\": 1, \"deadline_at\": 0}'::JSONB END)"
    ))
    .bind(id).bind(phase).bind(mode).bind(engine).execute(pool).await?;
    Ok(id)
}

async fn place_stopped(
    pool: &PgPool,
    id: SandboxId,
    node: NodeId,
    marker: Option<&str>,
    pin: Option<LocalArtifactId>,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET active_node_id = $2, evacuation_restore_target = $3, current_local_artifact_id = $4,
                current_local_artifact_kind = CASE WHEN $4::UUID IS NULL THEN NULL ELSE 'disk' END,
                current_local_artifact_origin = CASE WHEN $4::UUID IS NULL THEN NULL ELSE 'stop' END
          WHERE id = $1"
    ))
    .bind(id)
    .bind(node)
    .bind(marker)
    .bind(pin)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_exec(
    pool: &PgPool,
    sb: SandboxId,
    holder: SandboxActivationAttemptId,
    target: &str,
    live: bool,
    op: Option<Uuid>,
) -> TestResult<Uuid> {
    let exec_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (id, sandbox_id, generation, pod_name, pod_namespace, state, active,
             activation_attempt_id, activation_attempt_target_state, activation_attempt_expires_at,
             runtime_upgrade_operation_id, runtime_upgrade_target_environment_ref, runtime_upgrade_authorization_id)
         VALUES ($1, $2, 1, $3, 'space-sandboxes', 'creating', TRUE, $4, $5,
                 CASE WHEN $6 THEN NOW() + INTERVAL '1 hour' ELSE NOW() - INTERVAL '1 hour' END, $7, $8, $9)"
    ))
    .bind(exec_id).bind(sb).bind(format!("sbx-{}-1", sb.as_uuid()))
    .bind(holder).bind(target).bind(live).bind(op).bind(op.map(|_| TARGET)).bind(op.map(|_| AUTH))
    .execute(pool).await?;
    Ok(exec_id)
}

async fn run_reserve(
    pool: &PgPool,
    r: ExpiredUpgradeReservation,
) -> TestResult<ExpiredUpgradeReservationOutcome> {
    let mut tx = Db::from(pool.clone()).begin().await?;
    assert_eq!(lock_id(&mut tx, r.sandbox_id).await?, Some(r.sandbox_id));
    let out = reserve_expired_upgrade(&mut tx, r).await?;
    tx.commit().await?;
    Ok(out)
}

async fn run_refresh(pool: &PgPool, r: UpgradeReservationRefresh) -> TestResult<bool> {
    let mut tx = Db::from(pool.clone()).begin().await?;
    assert_eq!(lock_id(&mut tx, r.sandbox_id).await?, Some(r.sandbox_id));
    let out = refresh_upgrade_reservation(&mut tx, r).await?;
    tx.commit().await?;
    Ok(out)
}

#[tokio::test]
async fn reserve_and_refresh_expired_upgrade_enforce_drain_residency_and_claim_guards() -> TestResult
{
    use ExpiredUpgradeReservationOutcome::{ClaimMoved, GuardLost, Reserved};

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let v1_forced = insert_node(pool, Some("draining"), "forced", None).await?;
    let undrained = insert_node(pool, None, "forced", None).await?;
    let drained = insert_node(pool, Some("drained"), "forced", None).await?;
    let gentle = insert_node(pool, Some("draining"), "gentle", None).await?;
    let v2_forced = insert_node(pool, Some("draining"), "forced", Some("v2")).await?;
    let other = insert_node(pool, Some("draining"), "forced", None).await?;

    let open = StoppedEvacuationUpgradeGuard::BeforeClaim {
        allow_new_claims: true,
    };
    let closed = StoppedEvacuationUpgradeGuard::BeforeClaim {
        allow_new_claims: false,
    };
    let under = StoppedEvacuationUpgradeGuard::UnderClaim;
    let mk = Some("stopped");

    let lease_ttl = PositiveDuration::new_panic(LEASE_TTL);
    let make_req = |sandbox_id, source_node_id, guard, generation, expired, reserved| {
        ExpiredUpgradeReservation {
            sandbox_id,
            source_node_id,
            guard,
            generation,
            expired,
            reserved,
            lease_ttl,
        }
    };

    for (case, lc, n, marker, pinned, g) in [
        ("undrain before", "stopped", undrained, None, false, open),
        ("drained before", "stopped", drained, None, false, open),
        ("gentle before", "stopped", gentle, None, false, open),
        ("v2 before", "stopped", v2_forced, None, false, open),
        ("closed before", "stopped", v1_forced, None, false, closed),
        ("marked before", "stopped", v1_forced, mk, false, open),
        ("pinned before", "stopped", v1_forced, None, true, open),
        ("moved node", "stopped", other, None, false, open),
        ("moved lc", "started", v1_forced, None, false, open),
        ("unmarked under", "stopped", v1_forced, None, false, under),
        ("undrain under", "stopped", undrained, mk, false, under),
        ("drained under", "stopped", drained, mk, false, under),
        ("gentle under", "stopped", gentle, mk, false, under),
        ("v2 under", "stopped", v2_forced, mk, false, under),
    ] {
        let sb = insert_sandbox(pool, lc).await?;
        place_stopped(pool, sb, n, marker, pinned.then(LocalArtifactId::new)).await?;
        let exp = attempt();
        let exec_id = seed_exec(pool, sb, exp, "stopped", false, Some(Uuid::now_v7())).await?;
        let before = execution_version(pool, exec_id).await?;
        let ask = if case == "moved node" { v1_forced } else { n };
        assert_eq!(
            run_reserve(pool, make_req(sb, ask, g, 1, exp, attempt())).await?,
            GuardLost,
            "{case}"
        );
        assert_eq!(execution_version(pool, exec_id).await?, before, "{case}");
    }

    for (case, target, live, rec, gen_n, wrong) in [
        ("live lease", "stopped", true, true, 1, false),
        ("started target", "started", false, true, 1, false),
        ("no upgrade", "stopped", false, false, 1, false),
        ("wrong gen", "stopped", false, true, 2, false),
        ("holder moved", "stopped", false, true, 1, true),
    ] {
        let sb = insert_sandbox(pool, "stopped").await?;
        place_stopped(pool, sb, v1_forced, None, None).await?;
        let h = attempt();
        let exec_id = seed_exec(pool, sb, h, target, live, rec.then(Uuid::now_v7)).await?;
        let before = execution_version(pool, exec_id).await?;
        let asked = if wrong { attempt() } else { h };
        assert_eq!(
            run_reserve(pool, make_req(sb, v1_forced, open, gen_n, asked, attempt())).await?,
            ClaimMoved,
            "{case}"
        );
        assert_eq!(execution_version(pool, exec_id).await?, before, "{case}");
    }

    for (case, marker, guard) in [("before", None, open), ("under", mk, under)] {
        let sb = insert_sandbox(pool, "stopped").await?;
        place_stopped(pool, sb, v1_forced, marker, None).await?;
        let (exp, res, op) = (attempt(), attempt(), Uuid::now_v7());
        seed_exec(pool, sb, exp, "stopped", false, Some(op)).await?;
        assert_eq!(
            run_reserve(pool, make_req(sb, v1_forced, guard, 1, exp, res)).await?,
            Reserved,
            "{case}"
        );
        let mut r = UpgradeReservationRefresh {
            sandbox_id: sb,
            drain_guard: Some((v1_forced, guard)),
            generation: 1,
            reserved: res,
            operation_id: op,
            lease_ttl: LEASE_TTL,
        };
        assert!(run_refresh(pool, r).await?, "{case} refresh");
        r.reserved = attempt();
        assert!(!run_refresh(pool, r).await?, "{case} wrong holder");
        r.reserved = res;
        sqlx::query(sql!("UPDATE nodes SET drain_phase = NULL WHERE id = $1"))
            .bind(v1_forced)
            .execute(pool)
            .await?;
        assert!(!run_refresh(pool, r).await?, "{case} lost drain");
        sqlx::query(sql!(
            "UPDATE nodes SET drain_phase = 'draining' WHERE id = $1"
        ))
        .bind(v1_forced)
        .execute(pool)
        .await?;
        r.drain_guard = None;
        assert_eq!(
            run_refresh(pool, r).await?,
            marker.is_none(),
            "{case} non-drain"
        );
    }
    Ok(())
}
