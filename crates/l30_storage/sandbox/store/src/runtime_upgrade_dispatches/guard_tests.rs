//! Regression, producer-contract, EPQ concurrency, and EXPLAIN plan tests for
//! the R1a unsettled `sandbox_runtime_upgrade_dispatches` guard across restore
//! claims, evacuation eligibility/finalization, action stamps, Direct claims
//! and adoption, restore dispatch fences, wake completions, and pod cleanup.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID,
    plan::{PLAN_CACHE_MODES, PlanNode},
    try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind as Sub;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as Life};
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::Value;
use sqlx::{Connection as _, PgConnection, PgPool};
use uuid::Uuid;

use super::{
    NewRuntimeUpgradeDispatch as NewDispatch, RuntimeUpgradeAttemptId as AttemptId,
    RuntimeUpgradeDispatchTargetState as TargetState, SettlementFence::KeepEpochIfSandboxUnchanged,
    record_attempt_id, record_dispatch, settle,
};
use crate::{
    action_stamp::{self as stamp, ActionStamp, StartSubstrate},
    delete, direct, drain, evacuation_restores as er, pod_tracking, restore_dispatch_fence as rdf,
    restore_lease as rl, wake,
};

pub(super) const LOCK_WAIT: Duration = Duration::from_secs(5);
pub(super) const K8S: &str = "k8s";

#[derive(Clone, Copy, Debug)]
pub(super) enum Disp {
    Absent,
    Unsettled,
    Settled,
}

impl Disp {
    pub(super) const ALL: [Self; 3] = [Self::Absent, Self::Unsettled, Self::Settled];
    pub(super) fn allows(self) -> bool {
        !matches!(self, Self::Unsettled)
    }
}

#[derive(Clone, Copy)]
enum ProducerMode {
    /// Lock-only (`SELECT ... FOR UPDATE` + `record_dispatch`, no `sandboxes` write).
    /// Proves reader-side lock-then-recheck closes EPQ without relying on producer writes.
    BareLockOnly,
    /// Producer contract W1: `lifecycle = 'restoring'`, live `restore_lease_expires_at`,
    /// rotated `restore_lease_token`, plus `record_dispatch`.
    W1,
    /// Producer contract W1 + W2: W1 plus retiring active `sandbox_k8s_executions`.
    W1W2,
}

pub(super) fn env_ref(ch: char) -> EnvironmentReference {
    format!("sha256:{}", ch.to_string().repeat(64))
        .parse()
        .unwrap()
}

pub(super) fn new_disp(
    id: SandboxId,
    node: NodeId,
    gen_num: i64,
) -> (Uuid, AttemptId, NewDispatch) {
    let (op, pre) = (Uuid::now_v7(), AttemptId::pre_create(Uuid::now_v7()));
    let d = NewDispatch::pod(
        (id, op, pre.clone()),
        (node, Some(ExecutionGeneration::new(gen_num).unwrap())),
        (TargetState::Started, env_ref('a'), Some(SnapshotId::new())),
        0,
    );
    (op, pre, d)
}

pub(super) async fn apply_disp(p: &PgPool, id: SandboxId, node: NodeId, st: Disp) -> TestResult {
    if matches!(st, Disp::Absent) {
        return Ok(());
    }
    let (op, pre, d) = new_disp(id, node, 1);
    let aid = AttemptId::new(format!("att-{}", id.as_uuid()))?;
    assert!(record_dispatch(p, &d).await?.is_some());
    assert!(record_attempt_id(p, id, op, &pre, &aid).await?);
    if matches!(st, Disp::Settled) {
        let row = crate::get(p, id).await?.unwrap();
        let fence = KeepEpochIfSandboxUnchanged {
            attempt_id: &aid,
            lifecycle: row.lifecycle.parse()?,
            sandbox_updated_at: row.updated_at,
        };
        assert_eq!(settle(p, id, op, fence).await?, Some(0));
    }
    Ok(())
}

pub(super) async fn seed_sbx(
    p: &PgPool,
    sub: Sub,
    lc: &str,
    node: Option<NodeId>,
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let pl = if node.is_some() {
        "on_node"
    } else {
        "unplaced"
    };
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement,
         active_node_id, target_node_id, placement_changed_at, lifecycle_changed_at, network_policy_generation)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $7, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(sub)
    .bind(lc)
    .bind(pl)
    .bind(node)
    .execute(p)
    .await?;
    Ok(id)
}

async fn set_age(
    p: &PgPool,
    id: SandboxId,
    lc_age: i64,
    lease_off: Option<i64>,
    evac: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT),
         restore_lease_token = CASE WHEN $3::BIGINT IS NULL THEN NULL ELSE COALESCE(restore_lease_token, gen_random_uuid()) END,
         restore_lease_expires_at = CASE WHEN $3::BIGINT IS NULL THEN NULL ELSE NOW() + make_interval(secs => $3::BIGINT) END,
         evacuation_restore_target = $4 WHERE id = $1"
    ))
    .bind(id)
    .bind(lc_age)
    .bind(lease_off)
    .bind(evac)
    .execute(p)
    .await?;
    Ok(())
}

pub(super) async fn seed_k8s(
    p: &PgPool,
    lc: &str,
    node: Option<NodeId>,
    dnode: NodeId,
    st: Disp,
) -> TestResult<SandboxId> {
    let id = seed_sbx(p, Sub::Kubernetes, lc, node).await?;
    apply_disp(p, id, dnode, st).await?;
    Ok(id)
}

pub(super) async fn seed_snap(
    p: &PgPool,
    id: SandboxId,
    node: NodeId,
    kind: &str,
    origin: &str,
    age: i64,
) -> TestResult<(SnapshotId, LocalArtifactId)> {
    let (snap, art) = (SnapshotId::new(), LocalArtifactId::new());
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, timestamp, source_node_id,
         local_artifact_id, artifact_kind, artifact_origin, generation)
         VALUES ($1, $2, $3, $4, 'ready', NOW() - make_interval(secs => $7::BIGINT), $8, $5, $4, $6, 1)"
    ))
    .bind(snap)
    .bind(id)
    .bind(SEED_ORG_ID)
    .bind(kind)
    .bind(art)
    .bind(origin)
    .bind(age)
    .bind(node)
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) VALUES ($1, $2, $3)"
    ))
    .bind(snap)
    .bind(format!("s3://test-bucket/{}", snap.as_uuid()))
    .bind(SEED_ORG_ID)
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = $3,
         current_local_artifact_origin = $4 WHERE id = $1"
    ))
    .bind(id)
    .bind(art)
    .bind(kind)
    .bind(origin)
    .execute(p)
    .await?;
    Ok((snap, art))
}

async fn seed_exec(p: &PgPool, id: SandboxId, state: &str, ip: Option<&str>) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, pod_uid,
         active, state, pod_ip, updated_at)
         VALUES ($1, 1, $4, 'ns', 'uid-1', TRUE, $2, $3::inet, NOW() - INTERVAL '1 hour')"
    ))
    .bind(id)
    .bind(state)
    .bind(ip)
    .bind(format!("pod-{}", id.as_uuid()))
    .execute(p)
    .await?;
    Ok(())
}

async fn seed_fence(p: &PgPool, id: SandboxId, lease_tok: Option<Uuid>, mins: i32) -> TestResult {
    let f_tok = lease_tok.unwrap_or_else(Uuid::now_v7);
    if let Some(tok) = lease_tok {
        sqlx::query(sql!(
            "UPDATE sandboxes SET restore_lease_token = $2,
             restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $1"
        ))
        .bind(id)
        .bind(tok)
        .execute(p)
        .await?;
    }
    seed_exec(p, id, "creating", None).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET restore_dispatch_fence_token = $2,
         restore_dispatch_fence_expires_at = NOW() - make_interval(mins => $3::INT)
         WHERE sandbox_id = $1 AND active"
    ))
    .bind(id)
    .bind(f_tok)
    .bind(mins)
    .execute(p)
    .await?;
    Ok(())
}

pub(super) async fn seed_unrelated(p: &PgPool, node: NodeId, count: i32) -> TestResult {
    sqlx::query(sql!(
        "WITH ins AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
             target_node_id, network_policy_generation, lifecycle_changed_at, placement_changed_at)
             SELECT gen_random_uuid(), $1, $2, 'k8s', 'started', 'on_node',
                    $3, $3, 1, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours'
               FROM generate_series(1, $5) RETURNING id
         )
         INSERT INTO sandbox_runtime_upgrade_dispatches (
             sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state,
             target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at
         )
         SELECT id, gen_random_uuid(), 'att-' || id::text, $3, 1,
                'started', $4, gen_random_uuid(), FALSE, 0, clock_timestamp(), NULL FROM ins"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(node)
    .bind(env_ref('a').to_string())
    .bind(count)
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "VACUUM ANALYZE sandboxes, sandbox_runtime_upgrade_dispatches, sandbox_k8s_executions, snapshots, snapshot_storage_locations"
    ))
    .execute(p)
    .await?;
    Ok(())
}

async fn wait_blocked(p: &PgPool, pid: i32, frag: &str) -> TestResult {
    let deadline = tokio::time::Instant::now() + LOCK_WAIT;
    loop {
        let ok: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
              WHERE state = 'active' AND $1 = ANY(pg_blocking_pids(pid)) AND strpos(query, $2) > 0)"
        ))
        .bind(pid)
        .bind(frag)
        .fetch_one(p)
        .await?;
        if ok {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            let act: Vec<String> = sqlx::query_scalar(sql!(
                "SELECT format('%s %s %s %s %s', pid, state, wait_event,
                               pg_blocking_pids(pid), left(query, 120))
                   FROM pg_stat_activity WHERE datname = current_database()"
            ))
            .fetch_all(p)
            .await?;
            return Err(
                format!("timeout waiting on pid {pid} for {frag:?}; activity={act:?}").into(),
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Ordinary (absent), unsettled, and settled (flag-off / post-settle) coverage
/// for every R1a guarded statement.
#[tokio::test]
async fn r1a_claims_evacuation_stamps_direct_wake_and_fences_respect_unsettled_dispatch()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;

    for st in Disp::ALL {
        let allow = st.allows();
        for lc in ["suspended", "restoring"] {
            let id = seed_k8s(pool, lc, None, node, st).await?;
            set_age(pool, id, 600, Some(-120), None).await?;
            let got =
                rl::claim_user_restore_checked(pool, id, 60, Uuid::now_v7(), 30, None).await?;
            assert_eq!(got.is_some(), allow);
        }

        let p2 = seed_k8s(pool, "restoring", None, node, st).await?;
        set_age(pool, p2, 600, Some(-120), None).await?;
        let got = rl::claim_markerless_restoring_lease(pool, p2, 60, Uuid::now_v7(), 30).await?;
        assert_eq!(got.is_some(), allow);

        for (lc, kind, origin, tgt) in [
            ("suspended", "full", "suspend", Life::Started),
            ("stopped", "disk", "stop", Life::Stopped),
        ] {
            let ev = seed_k8s(pool, lc, None, node, st).await?;
            set_age(pool, ev, 600, None, Some(tgt.as_str())).await?;
            seed_snap(pool, ev, node, kind, origin, 900).await?;
            for honor in [true, false] {
                let pend = er::pending(pool, honor).await?;
                assert_eq!(pend.iter().any(|r| r.id == ev), allow);
            }
            assert_eq!(er::restore_eligible(pool, ev, tgt).await?, Some(allow));
            let cl = rl::claim_evacuation_restore_checked(pool, ev, 60, 30, Some(tgt)).await?;
            assert_eq!(cl.is_some(), allow);
        }

        let fin = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        assert_eq!(
            drain::finalize_evacuation_restore(pool, fin, Life::Started).await?,
            allow
        );

        let lk_none = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            rl::lock_restore_claim(&mut *tx, lk_none, None).await?,
            allow
        );
        tx.commit().await?;

        let lk_tok = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let tok = Uuid::now_v7();
        sqlx::query(sql!(
            "UPDATE sandboxes SET restore_lease_token = $2,
             restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $1"
        ))
        .bind(lk_tok)
        .bind(tok)
        .execute(pool)
        .await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            rl::lock_restore_claim(&mut *tx, lk_tok, Some(tok)).await?,
            allow
        );
        tx.commit().await?;

        // Both prelocked (Start/Stop) and 1-RTT single-statement (Resume/Pause/Suspend) stamps.
        for (init_lc, act) in [
            (
                "restoring",
                ActionStamp::Start(StartSubstrate::ClaimsRestoring),
            ),
            (
                "suspended",
                ActionStamp::Start(StartSubstrate::LeavesSuspended),
            ),
            ("restoring", ActionStamp::Stop),
            ("paused", ActionStamp::Resume),
            ("started", ActionStamp::Pause),
            ("started", ActionStamp::Suspend),
        ] {
            let s = seed_k8s(pool, init_lc, Some(node), node, st).await?;
            assert_eq!(stamp::stamp_action_lifecycle(pool, s, act).await?, allow);
        }
        let ss = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        assert_eq!(
            stamp::stamp_started_after_start(pool, ss, StartSubstrate::ClaimsRestoring).await?,
            allow
        );

        let dc = seed_sbx(pool, Sub::Space, "restoring", None).await?;
        set_age(pool, dc, 600, Some(-120), None).await?;
        apply_disp(pool, dc, node, st).await?;
        let got = direct::claim_restore_lease_checked(pool, dc, 60, Uuid::now_v7()).await?;
        assert_eq!(got.is_some(), allow);

        let da = seed_sbx(pool, Sub::Space, "restoring", None).await?;
        apply_disp(pool, da, node, st).await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            direct::adopt_live_execution(&mut *tx, da, node, Life::Restoring, true, true).await?,
            allow
        );
        tx.commit().await?;

        let f_un = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        seed_fence(pool, f_un, Some(Uuid::now_v7()), 5).await?;
        let mut tx = pool.begin().await?;
        let got = rdf::take_over_unsent_user_restore(&mut *tx, f_un, 60, Uuid::now_v7()).await?;
        assert_eq!(got.is_some(), allow);
        tx.commit().await?;

        let f_rev = seed_k8s(pool, "suspended", None, node, st).await?;
        set_age(pool, f_rev, 600, Some(-120), None).await?;
        seed_fence(pool, f_rev, None, 2).await?;
        let mut tx = pool.begin().await?;
        let got =
            rdf::take_over_reverted_user_restore(&mut *tx, f_rev, 60, Uuid::now_v7(), 60).await?;
        assert_eq!(got.is_some(), allow);
        tx.commit().await?;

        for fence in [true, false] {
            let wk = seed_k8s(pool, "restoring", Some(node), node, st).await?;
            assert_eq!(wake::complete_wake(pool, wk, fence).await?, allow);
        }
        let del = seed_k8s(pool, "deleting", Some(node), node, st).await?;
        assert_eq!(
            delete::restore_lifecycle_from_deleting(pool, del, Life::Restoring).await?,
            allow
        );
        let rw = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        seed_exec(pool, rw, "running", Some("10.0.0.14")).await?;
        assert_eq!(wake::complete_redriven_wake(pool, rw).await?, allow);

        let pod = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        set_age(pool, pod, 600, Some(-120), None).await?;
        seed_snap(pool, pod, node, "full", "suspend", 900).await?;
        let mut tx = pool.begin().await?;
        pod_tracking::recover_markerless_restoring_after_execution_cleanup(&mut *tx, pod).await?;
        tx.commit().await?;
        let lc: String = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(pod)
            .fetch_one(pool)
            .await?;
        assert_eq!(lc == "suspended", allow);
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct RaceSpec {
    mode: ProducerMode,
    commit: bool,
    gen_num: i64,
}

/// Run a 2-connection READ COMMITTED EPQ race: Tx1 locks `sandboxes FOR UPDATE`,
/// optionally applies producer contract W1 / W1+W2, records an unsettled dispatch,
/// waits until the concurrent reader blocks on Tx1's row lock, then commits or
/// rolls back Tx1.
async fn race_producer<F, Fut>(
    pool: &PgPool,
    node: NodeId,
    label: &str,
    id: SandboxId,
    spec: RaceSpec,
    reader: F,
) -> TestResult<bool>
where
    F: FnOnce(PgPool, SandboxId) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = TestResult<bool>> + Send,
{
    let mut t1 = pool.begin().await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *t1)
        .await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .fetch_one(&mut *t1)
        .await?;
    if matches!(spec.mode, ProducerMode::W1 | ProducerMode::W1W2) {
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle = 'restoring',
                    restore_lease_token = $2,
                    restore_lease_expires_at = NOW() + INTERVAL '300 seconds'
              WHERE id = $1"
        ))
        .bind(id)
        .bind(Uuid::now_v7())
        .execute(&mut *t1)
        .await?;
    }
    if matches!(spec.mode, ProducerMode::W1W2) {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET active = FALSE, state = 'deleted'
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(id)
        .execute(&mut *t1)
        .await?;
    }
    let (_, _, d) = new_disp(id, node, spec.gen_num);
    assert!(record_dispatch(&mut *t1, &d).await?.is_some());
    let p2 = pool.clone();
    let h = tokio::spawn(async move { reader(p2, id).await });
    wait_blocked(pool, pid, "pplx_space_sandbox_store")
        .await
        .map_err(|e| format!("{label}: {e}"))?;
    if spec.commit {
        t1.commit().await?;
    } else {
        t1.rollback().await?;
    }
    tokio::time::timeout(LOCK_WAIT, h).await??
}

/// 2-connection READ COMMITTED EPQ races covering:
/// 1. All 5 prelocked R1a writers under bare lock-only (no `sandboxes` write) AND W1.
/// 2. All 0-RTT R1a writers under executable W1 / W1+W2 producer contracts (including
///    `claim_evacuation_restore_checked` proving the R1 lease-predicate fix closes it).
/// 3. Ordering & rollback: W1 rollback lets the waiting reader proceed; `settle`
///    serialization (commit vs rollback); CAS preservation (no admission widening).
#[tokio::test]
async fn r1a_epq_races_w1_w2_producer_contract_and_ordering() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;

    macro_rules! assert_race {
        ($lbl:expr, $id:expr, $mode:expr, $commit:expr, $gen:expr, $expect:expr, |$p:ident, $sid:ident| $body:block) => {{
            let lbl = $lbl;
            let got = race_producer(
                pool,
                node,
                &lbl.to_string(),
                $id,
                RaceSpec {
                    mode: $mode,
                    commit: $commit,
                    gen_num: $gen,
                },
                move |$p, $sid| async move $body,
            )
            .await?;
            assert_eq!(got, $expect, "{lbl} returned {got}, expected {}", $expect);
        }};
    }

    // 1. All 5 kept prelocked R1a writers close EPQ even under BareLockOnly (no sandboxes write)
    //    and under W1.
    for (tag, mode) in [
        ("BareLockOnly", ProducerMode::BareLockOnly),
        ("W1", ProducerMode::W1),
    ] {
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_race!(
            format!("{tag}:complete_wake"),
            id,
            mode,
            true,
            1,
            false,
            |p, id| { Ok(wake::complete_wake(&p, id, true).await?) }
        );

        for act in [
            ActionStamp::Start(StartSubstrate::ClaimsRestoring),
            ActionStamp::Stop,
        ] {
            let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
            assert_race!(
                format!("{tag}:stamp_action_lifecycle({act:?})"),
                id,
                mode,
                true,
                1,
                false,
                |p, id| { Ok(stamp::stamp_action_lifecycle(&p, id, act).await?) }
            );
        }

        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_race!(
            format!("{tag}:stamp_started_after_start"),
            id,
            mode,
            true,
            1,
            false,
            |p, id| {
                Ok(
                    stamp::stamp_started_after_start(&p, id, StartSubstrate::ClaimsRestoring)
                        .await?,
                )
            }
        );

        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_race!(
            format!("{tag}:finalize_evacuation_restore"),
            id,
            mode,
            true,
            1,
            false,
            |p, id| { Ok(drain::finalize_evacuation_restore(&p, id, Life::Started).await?) }
        );

        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_race!(
            format!("{tag}:lock_restore_claim(None)"),
            id,
            mode,
            true,
            1,
            false,
            |p, id| {
                let mut tx = p.begin().await?;
                let ok = rl::lock_restore_claim(&mut *tx, id, None).await?;
                tx.rollback().await?;
                Ok(ok)
            }
        );
    }

    // 2. All 0-RTT R1a writers under executable W1 / W1+W2 producer contracts (including
    //    Absent -> Unsettled gen 1 and Settled -> Unsettled gen 2 reopen).
    for (st, g) in [(Disp::Absent, 1), (Disp::Settled, 2)] {
        let id = seed_k8s(pool, "restoring", None, node, st).await?;
        set_age(pool, id, 600, Some(-120), None).await?;
        assert_race!(
            "W1:claim_user_restore_checked",
            id,
            ProducerMode::W1,
            true,
            g,
            false,
            |p, id| {
                Ok(
                    rl::claim_user_restore_checked(&p, id, 60, Uuid::now_v7(), 30, None)
                        .await?
                        .is_some(),
                )
            }
        );
    }

    // Proves the R1 lease-predicate fix closes claim_evacuation_restore_checked under W1 alone
    // from both suspended (Started) and stopped (Stopped) rows.
    for (lc, tgt) in [("suspended", Life::Started), ("stopped", Life::Stopped)] {
        let id = seed_sbx(pool, Sub::Kubernetes, lc, None).await?;
        set_age(pool, id, 600, None, Some(tgt.as_str())).await?;
        assert_race!(
            format!("W1:claim_evacuation_restore_checked({lc})"),
            id,
            ProducerMode::W1,
            true,
            1,
            false,
            |p, id| {
                Ok(
                    rl::claim_evacuation_restore_checked(&p, id, 60, 300, Some(tgt))
                        .await?
                        .is_some(),
                )
            }
        );
    }

    let id = seed_sbx(pool, Sub::Kubernetes, "restoring", None).await?;
    assert_race!(
        "W1:claim_markerless_restoring_lease",
        id,
        ProducerMode::W1,
        true,
        1,
        false,
        |p, id| {
            Ok(
                rl::claim_markerless_restoring_lease(&p, id, 60, Uuid::now_v7(), 300)
                    .await?
                    .is_some(),
            )
        }
    );

    let id = seed_sbx(pool, Sub::Space, "suspended", None).await?;
    assert_race!(
        "W1:direct::claim_restore_lease_checked",
        id,
        ProducerMode::W1,
        true,
        1,
        false,
        |p, id| {
            Ok(
                direct::claim_restore_lease_checked(&p, id, 60, Uuid::now_v7())
                    .await?
                    .is_some(),
            )
        }
    );

    let id = seed_sbx(pool, Sub::Space, "restoring", None).await?;
    assert_race!(
        "W1:direct::adopt_live_execution",
        id,
        ProducerMode::W1,
        true,
        1,
        false,
        |p, id| {
            let mut tx = p.begin().await?;
            let ok = direct::adopt_live_execution(&mut *tx, id, node, Life::Restoring, true, true)
                .await?;
            tx.commit().await?;
            Ok(ok)
        }
    );

    let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    seed_exec(pool, id, "running", Some("10.0.0.41")).await?;
    assert_race!(
        "W1:wake::complete_redriven_wake",
        id,
        ProducerMode::W1,
        true,
        1,
        false,
        |p, id| { Ok(wake::complete_redriven_wake(&p, id).await?) }
    );

    let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    seed_exec(pool, id, "running", Some("10.0.0.42")).await?;
    assert_race!(
        "W1W2:wake::complete_redriven_wake",
        id,
        ProducerMode::W1W2,
        true,
        1,
        false,
        |p, id| { Ok(wake::complete_redriven_wake(&p, id).await?) }
    );

    let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    let old_tok = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $2,
         restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $1"
    ))
    .bind(id)
    .bind(old_tok)
    .execute(pool)
    .await?;
    assert_race!(
        "W1:lock_restore_claim(Some(old_tok))",
        id,
        ProducerMode::W1,
        true,
        1,
        false,
        |p, id| {
            let mut tx = p.begin().await?;
            let ok = rl::lock_restore_claim(&mut *tx, id, Some(old_tok)).await?;
            tx.rollback().await?;
            Ok(ok)
        }
    );

    for (init_lc, act) in [
        ("paused", ActionStamp::Resume),
        ("started", ActionStamp::Pause),
        ("started", ActionStamp::Suspend),
    ] {
        let id = seed_sbx(pool, Sub::Kubernetes, init_lc, Some(node)).await?;
        assert_race!(
            format!("W1:stamp_action_lifecycle({act:?})"),
            id,
            ProducerMode::W1,
            true,
            1,
            false,
            |p, id| { Ok(stamp::stamp_action_lifecycle(&p, id, act).await?) }
        );
    }

    // 3a. Producer rollback: when W1 + record_dispatch rolls back, waiting readers proceed.
    let rb_claim = seed_sbx(pool, Sub::Kubernetes, "suspended", None).await?;
    set_age(pool, rb_claim, 600, None, None).await?;
    assert_race!(
        "rollback:claim_user_restore_checked",
        rb_claim,
        ProducerMode::W1,
        false,
        1,
        true,
        |p, id| {
            Ok(
                rl::claim_user_restore_checked(&p, id, 60, Uuid::now_v7(), 30, None)
                    .await?
                    .is_some(),
            )
        }
    );
    let rb_wake = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    assert_race!(
        "rollback:complete_wake",
        rb_wake,
        ProducerMode::BareLockOnly,
        false,
        1,
        true,
        |p, id| { Ok(wake::complete_wake(&p, id, true).await?) }
    );

    // 3b. Settle serialization: while `settle(KeepEpochIfSandboxUnchanged)` holds
    //     its own `sandboxes FOR NO KEY UPDATE` lock uncommitted, a 1-statement
    //     claim returns `None` immediately without blocking (and succeeds only
    //     after `settle` commits, not after rollback), while a prelocked writer
    //     (`complete_wake`) blocks on `settle`'s row lock, defers on rollback,
    //     and succeeds on commit.
    for commit_settle in [false, true] {
        let sid = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        set_age(pool, sid, 600, Some(-120), None).await?;
        let (op, pre, d) = new_disp(sid, node, 1);
        assert!(record_dispatch(pool, &d).await?.is_some());
        let aid = AttemptId::new(format!("att-{}", sid.as_uuid()))?;
        assert!(record_attempt_id(pool, sid, op, &pre, &aid).await?);
        let row = crate::get(pool, sid).await?.unwrap();
        let mut t1 = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *t1)
            .await?;
        let fence = KeepEpochIfSandboxUnchanged {
            attempt_id: &aid,
            lifecycle: row.lifecycle.parse()?,
            sandbox_updated_at: row.updated_at,
        };
        assert_eq!(settle(&mut *t1, sid, op, fence).await?, Some(0));
        // 1-statement claim rejects immediately while settle is uncommitted.
        assert!(
            tokio::time::timeout(
                LOCK_WAIT,
                rl::claim_markerless_restoring_lease(pool, sid, 60, Uuid::now_v7(), 30)
            )
            .await??
            .is_none()
        );
        // Prelocked writer blocks on settle's own FOR NO KEY UPDATE lock.
        let p2 = pool.clone();
        let h = tokio::spawn(async move { wake::complete_wake(&p2, sid, true).await });
        wait_blocked(pool, pid, "pplx_space_sandbox_store").await?;
        if commit_settle {
            t1.commit().await?;
        } else {
            t1.rollback().await?;
        }
        assert_eq!(tokio::time::timeout(LOCK_WAIT, h).await???, commit_settle);
        // Fresh 1-statement claim after rollback still defers.
        if !commit_settle {
            assert!(
                rl::claim_markerless_restoring_lease(pool, sid, 60, Uuid::now_v7(), 30)
                    .await?
                    .is_none()
            );
        }
    }
    // Also verify a 1-statement claim succeeds immediately after `settle` commits.
    let settle_claim_id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, settle_claim_id, 600, Some(-120), None).await?;
    let (op, pre, d) = new_disp(settle_claim_id, node, 1);
    assert!(record_dispatch(pool, &d).await?.is_some());
    let aid = AttemptId::new(format!("att-{}", settle_claim_id.as_uuid()))?;
    assert!(record_attempt_id(pool, settle_claim_id, op, &pre, &aid).await?);
    let row = crate::get(pool, settle_claim_id).await?.unwrap();
    let fence = KeepEpochIfSandboxUnchanged {
        attempt_id: &aid,
        lifecycle: row.lifecycle.parse()?,
        sandbox_updated_at: row.updated_at,
    };
    assert_eq!(settle(pool, settle_claim_id, op, fence).await?, Some(0));
    assert!(
        rl::claim_markerless_restoring_lease(pool, settle_claim_id, 60, Uuid::now_v7(), 30)
            .await?
            .is_some(),
        "claim_markerless_restoring_lease must succeed after settle commits"
    );

    // 3c. Failed-delete ABA regression: a pre-W1 claim paused before `LockRows`
    //     must still reject even if an unconditional delete marks `deleting`
    //     (clearing the restore lease via trigger) and then tries to restore
    //     `restoring` on delete failure while the dispatch is still unsettled.
    for is_user_claim in [false, true] {
        let aba_id = seed_sbx(pool, Sub::Kubernetes, "restoring", None).await?;
        set_age(pool, aba_id, 600, Some(-120), None).await?;
        let mut hold = pool.begin().await?;
        let hold_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *hold)
            .await?;
        sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(aba_id)
            .fetch_one(&mut *hold)
            .await?;
        // Pause pre-W1 claim on `hold` so its READ COMMITTED snapshot predates W1.
        let p_claim = pool.clone();
        let claim_h = tokio::spawn(async move {
            if is_user_claim {
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                    rl::claim_user_restore_checked(&p_claim, aba_id, 60, Uuid::now_v7(), 30, None)
                        .await?
                        .is_some(),
                )
            } else {
                Ok(
                    rl::claim_markerless_restoring_lease(&p_claim, aba_id, 60, Uuid::now_v7(), 30)
                        .await?
                        .is_some(),
                )
            }
        });
        wait_blocked(pool, hold_pid, "pplx_space_sandbox_store").await?;
        // Commit W1 + unsettled dispatch in `hold`, then run mark_deleting + failed-delete restore.
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'restoring',
             restore_lease_token = $2,
             restore_lease_expires_at = NOW() + INTERVAL '300 seconds'
             WHERE id = $1"
        ))
        .bind(aba_id)
        .bind(Uuid::now_v7())
        .execute(&mut *hold)
        .await?;
        let (_, _, disp) = new_disp(aba_id, node, 1);
        assert!(record_dispatch(&mut *hold, &disp).await?.is_some());
        // Keep `hold` locked through `mark_deleting` so the paused claim stays on its pre-W1 snapshot.
        delete::mark_deleting(&mut *hold, aba_id).await?;
        // Compensating restore must refuse while the dispatch is unsettled!
        assert!(
            !delete::restore_lifecycle_from_deleting(&mut *hold, aba_id, Life::Restoring).await?,
            "restore_lifecycle_from_deleting must refuse while an unsettled dispatch exists"
        );
        hold.commit().await?;
        assert!(
            !tokio::time::timeout(LOCK_WAIT, claim_h).await???,
            "pre-W1 claim must reject after mark_deleting + refused restore_lifecycle_from_deleting"
        );
        assert_eq!(
            crate::get(pool, aba_id).await?.unwrap().lifecycle,
            "deleting"
        );
    }

    // 3d. Borrowed production `Db`/`Tx` ownership: prelocked writes on `&mut Tx`
    //     must not commit the caller's transaction and must roll back with it.
    let db_handle = Db::from(pool.clone());
    let tx_id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    let mut borrowed = db_handle.begin().await?;
    assert!(wake::complete_wake(&mut borrowed, tx_id, true).await?);
    borrowed.rollback().await?;
    assert_eq!(
        crate::get(pool, tx_id).await?.unwrap().lifecycle,
        "restoring",
        "complete_wake on borrowed &mut Tx must roll back with caller transaction"
    );

    // 3e. CAS preservation (no admission widening): an ineligible committed `suspended`
    //     row with an uncommitted concurrent `suspended -> restoring` claim must make
    //     stale prelocked writers return `false` immediately without blocking on or
    //     overwriting the newer claim.
    let cas_id = seed_sbx(pool, Sub::Kubernetes, "suspended", Some(node)).await?;
    let claim_tok = Uuid::now_v7();
    let mut t_claim = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'restoring',
         restore_lease_token = $2,
         restore_lease_expires_at = NOW() + INTERVAL '300 seconds'
         WHERE id = $1"
    ))
    .bind(cas_id)
    .bind(claim_tok)
    .execute(&mut *t_claim)
    .await?;
    assert!(
        !tokio::time::timeout(LOCK_WAIT, wake::complete_wake(pool, cas_id, true)).await??,
        "complete_wake(true) must not block on or admit committed suspended row"
    );
    assert!(
        !tokio::time::timeout(
            LOCK_WAIT,
            stamp::stamp_started_after_start(pool, cas_id, StartSubstrate::ClaimsRestoring),
        )
        .await??,
        "stamp_started_after_start must not block on or admit committed suspended row"
    );
    assert!(
        !tokio::time::timeout(
            LOCK_WAIT,
            stamp::stamp_action_lifecycle(pool, cas_id, ActionStamp::Stop),
        )
        .await??,
        "stamp_action_lifecycle(Stop) must not block on or admit committed suspended row"
    );
    assert!(
        !tokio::time::timeout(
            LOCK_WAIT,
            drain::finalize_evacuation_restore(pool, cas_id, Life::Started),
        )
        .await??,
        "finalize_evacuation_restore must not block on or admit committed suspended row"
    );
    t_claim.commit().await?;
    let (lc_after, tok_after): (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT lifecycle, restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(cas_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(lc_after, "restoring");
    assert_eq!(tok_after, Some(claim_tok));
    Ok(())
}

fn collect_scans<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
    if node.get("Relation Name").and_then(Value::as_str)
        == Some("sandbox_runtime_upgrade_dispatches")
    {
        out.push(node);
    }
    if let Some(plans) = node.get("Plans").and_then(Value::as_array) {
        plans.iter().for_each(|c| collect_scans(c, out));
    }
}

pub(super) async fn capture_guarded(
    conn: &mut PgConnection,
    label: &str,
) -> TestResult<Vec<(String, Vec<String>)>> {
    let rows: Vec<(String, Vec<String>)> = sqlx::query_as(sql!(
        "SELECT statement, parameter_types::text[] FROM pg_prepared_statements
          WHERE NOT from_sql AND strpos(statement, 'sandbox_runtime_upgrade_dispatches') > 0
            AND strpos(statement, 'pg_prepared_statements') = 0 ORDER BY prepare_time ASC"
    ))
    .persistent(false)
    .fetch_all(conn)
    .await?;
    if rows.is_empty() {
        return Err(format!("no guarded statement for {label}").into());
    }
    Ok(rows)
}

pub(super) async fn verify_pk_plan(
    pool: &PgPool,
    label: &str,
    stmt: &str,
    types: &[String],
    args: &str,
    max_loops: f64,
) -> TestResult<f64> {
    let prep = if types.is_empty() {
        format!("PREPARE q AS {stmt}")
    } else {
        format!("PREPARE q({}) AS {stmt}", types.join(", "))
    };
    let exec = if args.is_empty() {
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q".into()
    } else {
        format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q({args})")
    };
    let mut max_blocks = 0.0_f64;
    for mode in PLAN_CACHE_MODES {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET LOCAL plan_cache_mode = {mode}"
        )))
        .execute(&mut *tx)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(prep.as_str()))
            .execute(&mut *tx)
            .await?;
        let raw: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(exec.as_str()))
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query(sql!("DEALLOCATE q")).execute(&mut *tx).await?;
        tx.rollback().await?;

        let root = &raw[0]["Plan"];
        let plan_node: PlanNode = serde_json::from_value(root.clone())?;
        max_blocks = max_blocks.max(plan_node.blocks_touched());
        let mut scans = Vec::new();
        collect_scans(root, &mut scans);
        assert!(
            !scans.is_empty(),
            "{label} ({mode}): missing dispatch scan:{}",
            plan_node.outline()
        );
        for scan in scans {
            let (ntype, idx, cond) = (
                scan["Node Type"].as_str().unwrap_or(""),
                scan["Index Name"].as_str().unwrap_or(""),
                scan["Index Cond"].as_str().unwrap_or(""),
            );
            let loops = scan["Actual Loops"].as_f64().unwrap_or(0.0);
            let rows = scan["Actual Rows"].as_f64().unwrap_or(0.0)
                + scan["Rows Removed by Filter"].as_f64().unwrap_or(0.0);
            assert!(
                matches!(ntype, "Index Scan" | "Index Only Scan")
                    && idx == "sandbox_runtime_upgrade_dispatches_pkey"
                    && cond.contains("sandbox_id"),
                "{label} ({mode}): expected PK probe, got {ntype}/{idx} ({cond}):{}",
                plan_node.outline()
            );
            assert!(
                loops >= 1.0 && loops <= max_loops,
                "{label} ({mode}): expected 1..={max_loops} loops, got {loops}:{}",
                plan_node.outline()
            );
            assert!(
                rows <= 1.0,
                "{label} ({mode}): expected <=1 row/probe, got {rows}"
            );
        }
    }
    Ok(max_blocks)
}

#[tokio::test]
async fn r1a_explain_plans_use_pk_probe_per_candidate_in_both_cache_modes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;

    let p1 = seed_k8s(pool, "suspended", None, node, Disp::Settled).await?;
    set_age(pool, p1, 600, Some(-120), None).await?;
    let p2 = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, p2, 600, Some(-600), None).await?;
    seed_exec(pool, p2, "running", Some("10.0.0.50")).await?;
    let lk_tok_id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    let live_tok = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $2,
         restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $1"
    ))
    .bind(lk_tok_id)
    .bind(live_tok)
    .execute(pool)
    .await?;
    let paused_id = seed_sbx(pool, Sub::Kubernetes, "paused", Some(node)).await?;
    let evac = seed_sbx(pool, Sub::Kubernetes, "suspended", None).await?;
    set_age(pool, evac, 600, None, Some("started")).await?;
    seed_snap(pool, evac, node, "full", "suspend", 900).await?;
    let evac_d = seed_sbx(pool, Sub::Kubernetes, "stopped", None).await?;
    set_age(pool, evac_d, 600, None, Some("stopped")).await?;
    seed_snap(pool, evac_d, node, "disk", "stop", 900).await?;
    let dir = seed_sbx(pool, Sub::Space, "restoring", None).await?;
    set_age(pool, dir, 600, Some(-120), None).await?;
    let f_un = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    seed_fence(pool, f_un, Some(Uuid::now_v7()), 5).await?;
    let f_rev = seed_sbx(pool, Sub::Kubernetes, "suspended", None).await?;
    set_age(pool, f_rev, 600, Some(-120), None).await?;
    seed_fence(pool, f_rev, None, 2).await?;
    let pod = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, pod, 600, Some(-120), None).await?;
    seed_snap(pool, pod, node, "full", "suspend", 900).await?;

    let tok = Uuid::now_v7();
    let mut cap = pool.acquire().await?;

    // 4x fixture scaling check (400 -> 1,600 unrelated dispatches)
    seed_unrelated(pool, node, 400).await?;
    let (u_p1, u_p2, u_lk, u_pa, u_ev, u_ed, u_dir, u_fun, u_frev, u_pod, u_nd) = (
        p1.as_uuid(),
        p2.as_uuid(),
        lk_tok_id.as_uuid(),
        paused_id.as_uuid(),
        evac.as_uuid(),
        evac_d.as_uuid(),
        dir.as_uuid(),
        f_un.as_uuid(),
        f_rev.as_uuid(),
        pod.as_uuid(),
        node.as_uuid(),
    );
    let p1_args = format!("'{u_p1}', 60, '{tok}', 30, NULL");
    cap.clear_cached_statements().await?;
    let mut tx0 = cap.begin().await?;
    assert!(
        rl::claim_user_restore_checked(&mut tx0, p1, 60, tok, 30, None)
            .await?
            .is_some()
    );
    let (p1_stmt, p1_tys) = capture_guarded(&mut tx0, "p1_small").await?.pop().unwrap();
    tx0.rollback().await?;
    let p1_small = verify_pk_plan(pool, "p1_small", &p1_stmt, &p1_tys, &p1_args, 1.0).await?;
    seed_unrelated(pool, node, 1200).await?;
    let p1_large = verify_pk_plan(pool, "p1_large", &p1_stmt, &p1_tys, &p1_args, 1.0).await?;
    assert!(
        p1_large <= p1_small * 2.0 + 16.0,
        "buffer work grew: 400={p1_small}, 1600={p1_large}"
    );

    macro_rules! check {
        ($lbl:expr; $max:expr; $args:expr; $tx:ident => $ok:expr) => {{
            cap.clear_cached_statements().await?;
            let mut $tx = cap.begin().await?;
            assert!($ok, "{} returned no candidate", $lbl);
            let (s, t) = capture_guarded(&mut $tx, $lbl)
                .await?
                .into_iter()
                .last()
                .unwrap();
            $tx.rollback().await?;
            verify_pk_plan(pool, $lbl, &s, &t, $args, $max).await?;
        }};
    }

    check!("claim_user_restore_checked"; 1.0; &p1_args; tx => rl::claim_user_restore_checked(&mut tx, p1, 60, tok, 30, None).await?.is_some());
    check!("claim_markerless_restoring_lease"; 1.0; &format!("'{u_p2}', 60, '{tok}', 30"); tx => rl::claim_markerless_restoring_lease(&mut *tx, p2, 60, tok, 30).await?.is_some());
    check!("claim_evacuation_restore_checked"; 1.0; &format!("'{u_ev}', 60, NULL, 30, 'started'"); tx => rl::claim_evacuation_restore_checked(&mut tx, evac, 60, 30, Some(Life::Started)).await?.is_some());
    check!("lock_restore_claim(None)"; 1.0; &format!("'{u_p2}'"); tx => rl::lock_restore_claim(&mut *tx, p2, None).await?);
    check!("lock_restore_claim(Some)"; 1.0; &format!("'{u_lk}', '{live_tok}'"); tx => rl::lock_restore_claim(&mut *tx, lk_tok_id, Some(live_tok)).await?);
    check!("evacuation_restores::pending(true)"; 16.0; ""; tx => !er::pending(&mut *tx, true).await?.is_empty());
    check!("evacuation_restores::pending(false)"; 16.0; ""; tx => !er::pending(&mut *tx, false).await?.is_empty());
    check!("evacuation_restores::restore_eligible(snap)"; 1.0; &format!("'{u_ev}'"); tx => er::restore_eligible(&mut *tx, evac, Life::Started).await? == Some(true));
    check!("evacuation_restores::restore_eligible(disk)"; 1.0; &format!("'{u_ed}'"); tx => er::restore_eligible(&mut *tx, evac_d, Life::Stopped).await? == Some(true));
    check!("action_stamp::stamp_action_lifecycle(Start)"; 1.0; &format!("'started', '{u_p2}', ARRAY['restoring']::text[]"); tx => stamp::stamp_action_lifecycle(&mut *tx, p2, ActionStamp::Start(StartSubstrate::ClaimsRestoring)).await?);
    check!("action_stamp::stamp_action_lifecycle(Resume)"; 1.0; &format!("'started', '{u_pa}', ARRAY['paused']::text[]"); tx => stamp::stamp_action_lifecycle(&mut *tx, paused_id, ActionStamp::Resume).await?);
    check!("action_stamp::stamp_started_after_start"; 1.0; &format!("'{u_p2}', ARRAY['restoring']::text[]"); tx => stamp::stamp_started_after_start(&mut *tx, p2, StartSubstrate::ClaimsRestoring).await?);
    check!("direct::claim_restore_lease_checked"; 1.0; &format!("'{u_dir}', 60, '{tok}'"); tx => direct::claim_restore_lease_checked(&mut tx, dir, 60, tok).await?.is_some());
    check!("direct::adopt_live_execution"; 1.0; &format!("'{u_dir}', '{u_nd}', 'restoring', TRUE, TRUE, 'space'"); tx => direct::adopt_live_execution(&mut *tx, dir, node, Life::Restoring, true, true).await?);
    check!("take_over_unsent_user_restore"; 1.0; &format!("'{u_fun}'"); tx => rdf::take_over_unsent_user_restore(&mut *tx, f_un, 60, tok).await?.is_some());
    check!("take_over_reverted_user_restore"; 1.0; &format!("'{u_frev}', '{tok}', 60.0"); tx => rdf::take_over_reverted_user_restore(&mut *tx, f_rev, 60, tok, 60).await?.is_some());
    check!("drain::finalize_evacuation_restore"; 1.0; &format!("'{u_p2}', 'started'"); tx => drain::finalize_evacuation_restore(&mut *tx, p2, Life::Started).await?);
    check!("pod_tracking::recover_markerless"; 1.0; &format!("'{u_pod}'"); tx => { pod_tracking::recover_markerless_restoring_after_execution_cleanup(&mut *tx, pod).await?; true });
    let del_id = seed_sbx(pool, Sub::Kubernetes, "deleting", Some(node)).await?;
    let u_del = del_id.as_uuid();
    check!("wake::complete_wake"; 1.0; &format!("'{u_p2}', TRUE"); tx => wake::complete_wake(&mut *tx, p2, true).await?);
    check!("wake::complete_redriven_wake"; 1.0; &format!("'{u_p2}', '{K8S}'"); tx => wake::complete_redriven_wake(&mut *tx, p2).await?);
    check!("delete::restore_lifecycle_from_deleting"; 1.0; &format!("'{u_del}', 'restoring'"); tx => delete::restore_lifecycle_from_deleting(&mut *tx, del_id, Life::Restoring).await?);
    Ok(())
}
