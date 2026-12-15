//! [`restore_pin_state`] and [`pin_restore_source`] against Postgres.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime as Dt;
use uuid::Uuid;

use super::{RestorePinState, pin_restore_source, restore_pin_state};

struct H<'a>(&'a PgPool, Db);

impl<'a> H<'a> {
    fn new(pool: &'a PgPool) -> Self {
        Self(pool, Db::from(pool.clone()))
    }
    async fn sb(&self, lc: &str) -> TestResult<SandboxId> {
        let id = SandboxId::new();
        sqlx::query(sql!("INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation) VALUES ($1, $2::UUID, $3::UUID, $4, 1)"))
            .bind(id)
            .bind(SEED_USER_ID)
            .bind(SEED_ORG_ID)
            .bind(lc)
            .execute(self.0)
            .await?;
        Ok(id)
    }

    async fn bk(
        &self,
        sb: SandboxId,
        (a, o, st, g, m): (Uuid, &str, &str, Option<i64>, i32),
    ) -> TestResult {
        sqlx::query(sql!("WITH s AS (INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, generation, org_id) VALUES ($1, $2, 'full', $3, NOW() - make_interval(mins => $4::INT), $5, 'full', $6, CASE WHEN $6 = 'snapshot' THEN 'named' END, $7, $8) RETURNING id) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) SELECT id, 's3://test/pin?region=us-east-1', $8 FROM s"))
            .bind(Uuid::now_v7())
            .bind(sb)
            .bind(st)
            .bind(m)
            .bind(a)
            .bind(o)
            .bind(g)
            .bind(SEED_ORG_ID)
            .execute(self.0)
            .await?;
        Ok(())
    }

    async fn rd(&self, sb: SandboxId, art: Uuid, g: Option<i64>, m: i32) -> TestResult {
        self.bk(sb, (art, "suspend", "ready", g, m)).await
    }

    async fn k8s(&self, sb: SandboxId, host: Option<&str>, st: &str, act: bool) -> TestResult {
        let ip = act && st == "starting";
        sqlx::query(sql!("INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active, pod_ip) VALUES ($1, 1, $5, 'ns', $2, $3, $4, CASE WHEN $6 THEN '10.0.0.2'::INET END)"))
            .bind(sb)
            .bind(host)
            .bind(st)
            .bind(act)
            .bind(format!("p-{sb}"))
            .bind(ip)
            .execute(self.0)
            .await?;
        Ok(())
    }

    async fn node(
        &self,
        (role, st, sub, k8s): (&str, &str, SubstrateKind, Option<&str>),
    ) -> TestResult<NodeId> {
        let id = NodeId::new();
        sqlx::query(sql!("WITH n AS (INSERT INTO nodes (id, address, role, state, managed_by) VALUES ($1, '192.0.2.1'::INET, $2, $3, $4) RETURNING id) INSERT INTO node_k8s (node_id, k8s_node_name) SELECT id, $5 FROM n WHERE $5::TEXT IS NOT NULL"))
            .bind(id)
            .bind(role)
            .bind(st)
            .bind(sub)
            .bind(k8s)
            .execute(self.0)
            .await?;
        Ok(id)
    }

    async fn place(&self, sb: SandboxId, tgt: Option<NodeId>, act: Option<NodeId>) -> TestResult {
        sqlx::query(sql!(
            "UPDATE sandboxes SET target_node_id = $2, active_node_id = $3 WHERE id = $1"
        ))
        .bind(sb)
        .bind(tgt)
        .bind(act)
        .execute(self.0)
        .await?;
        Ok(())
    }

    async fn st(&self, sb: SandboxId) -> TestResult<RestorePinState> {
        Ok(restore_pin_state(self.0, sb).await?.expect("sandbox"))
    }

    async fn pin(&self, sb: SandboxId, a: Uuid, t: Dt, n: Option<NodeId>) -> TestResult<bool> {
        Ok(pin_restore_source(&self.1, sb, LocalArtifactId::from_uuid(a), t, n).await?)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn suspend_disposal_preserves_unmapped_moved_stale_or_differently_pinned_copies() -> TestResult
{
    use pplx_space_postgres_pool::Executor as _;
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let h = H::new(&db.pool);
    let node = h
        .node(("worker", "ready", SubstrateKind::Kubernetes, Some("home")))
        .await?;
    let other = h
        .node((
            "worker",
            "ready",
            SubstrateKind::Kubernetes,
            Some("elsewhere"),
        ))
        .await?;
    let sandbox = h.sb("started").await?;
    h.place(sandbox, Some(node), Some(node)).await?;
    h.k8s(sandbox, Some("home"), "running", true).await?;
    let route = SandboxActivationAttemptId::new();
    let artifact = LocalArtifactId::new();
    h.rd(sandbox, artifact.as_uuid(), Some(1), 0).await?;
    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid='original', route_activation_id=$2 WHERE sandbox_id=$1"))
        .bind(sandbox).bind(route).execute(h.0).await?;
    sqlx::query(sql!(
        "UPDATE snapshots SET source_node_id=$2, size_bytes=4096 WHERE sandbox_id=$1"
    ))
    .bind(sandbox)
    .bind(node)
    .execute(h.0)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at=now()-interval '1 minute' WHERE id=$1"
    ))
    .bind(sandbox)
    .execute(h.0)
    .await?;
    let copy = || super::SuspendedCopy {
        node,
        sandbox,
        route,
        artifact,
        pod: "original".parse().unwrap(),
        generation: ExecutionGeneration::new(1).unwrap(),
    };
    // Roll each fault back so every refusal has the same positive control.
    for change in [
        Some(sql!(
            "UPDATE sandbox_k8s_executions SET k8s_node_name=NULL WHERE sandbox_id=$1"
        )),
        Some(sql!(
            "UPDATE sandbox_k8s_executions SET k8s_node_name='elsewhere' WHERE sandbox_id=$1"
        )),
        Some(sql!(
            "UPDATE sandbox_k8s_executions SET pod_uid='replacement' WHERE sandbox_id=$1"
        )),
        Some(sql!(
            "UPDATE sandboxes SET current_local_artifact_id=space_uuid_v7(), current_local_artifact_kind='full', current_local_artifact_origin='suspend' WHERE id=$1"
        )),
        Some(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at=(SELECT timestamp FROM snapshots WHERE sandbox_id=$1) + interval '1 microsecond' WHERE id=$1"
        )),
        None,
    ] {
        let mut tx = h.1.begin().await?;
        let eligible = change.is_none();
        if let Some(sql) = change {
            sqlx::query(sql)
                .bind(sandbox)
                .execute((&mut tx).into_sqlx())
                .await?;
        }
        assert_eq!(
            super::authorize_suspend_disposal(&mut tx, copy()).await?,
            eligible
        );
        tx.rollback().await?;
    }
    h.place(sandbox, Some(other), Some(other)).await?;
    let mut tx = h.1.begin().await?;
    assert!(!super::authorize_suspend_disposal(&mut tx, copy()).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn pinnable_captures_and_guarded_pin_cover_unordered_outranked_and_restoring() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let h = H::new(&db.pool);
    let missing = SandboxId::new();
    assert!(restore_pin_state(h.0, missing).await?.is_none());
    assert!(!h.pin(missing, Uuid::now_v7(), Dt::UNIX_EPOCH, None).await?);

    let sb = h.sb("suspended").await?;
    let [older, stamped, unstamped, named] = std::array::from_fn(|_| Uuid::now_v7());
    for row in [
        (older, "suspend", "ready", Some(4), 50),
        (stamped, "suspend", "ready", Some(5), 40),
        (unstamped, "suspend", "ready", None, 30),
        (named, "snapshot", "ready", None, 20),
    ] {
        h.bk(sb, row).await?;
    }
    let st = h.st(sb).await?;
    assert!(st.unordered);
    let listed: Vec<_> = st
        .captures
        .iter()
        .map(|c| (c.local_artifact_id.as_uuid(), c.generation))
        .collect();
    assert_eq!(listed, [(unstamped, None), (stamped, Some(5))]);
    let tok = st.lifecycle_changed_at.expect("tok");
    for (a, t) in [
        (older, tok),
        (named, tok),
        (unstamped, tok - time::Duration::seconds(1)),
    ] {
        assert!(!h.pin(sb, a, t, None).await?);
    }
    assert!(h.pin(sb, unstamped, tok, None).await? && !h.pin(sb, stamped, tok, None).await?);
    let pinned = h.st(sb).await?;
    assert_eq!(
        (pinned.pinned_artifact, pinned.captures.is_empty()),
        (Some(LocalArtifactId::from_uuid(unstamped)), true)
    );

    let started = h.sb("started").await?;
    h.rd(started, unstamped, None, 10).await?;
    let started_st = h.st(started).await?;
    let s_tok = started_st.lifecycle_changed_at.expect("tok");
    assert!(started_st.captures.is_empty() && !h.pin(started, unstamped, s_tok, None).await?);

    let multi = h.sb("suspended").await?;
    let art = Uuid::now_v7();
    h.rd(multi, art, Some(5), 30).await?;
    h.rd(multi, art, None, 10).await?;
    assert_eq!(h.st(multi).await?.captures[0].generation, Some(5));

    for (ls, lg, ok) in [
        ("failed", 6_i64, true),
        ("creating", 6, false),
        ("failed", 5, true),
        ("creating", 5, false),
        ("ready", 6, false),
    ] {
        let c_sb = h.sb("suspended").await?;
        let r = Uuid::now_v7();
        h.rd(c_sb, r, Some(5), 30).await?;
        h.bk(c_sb, (Uuid::now_v7(), "suspend", ls, Some(lg), 10))
            .await?;
        let c_st = h.st(c_sb).await?;
        let listed = c_st
            .captures
            .iter()
            .any(|c| c.local_artifact_id.as_uuid() == r);
        let c_tok = c_st.lifecycle_changed_at.expect("tok");
        assert_eq!((listed, h.pin(c_sb, r, c_tok, None).await?), (ok, ok));
    }

    let rest = h.sb("restoring").await?;
    let [pre_art, post_art] = [Uuid::now_v7(), Uuid::now_v7()];
    h.rd(rest, pre_art, Some(5), 40).await?;
    h.rd(rest, Uuid::now_v7(), None, 30).await?;
    h.rd(rest, post_art, Some(6), -10).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = $1"
    ))
    .bind(rest)
    .bind(post_art)
    .execute(h.0)
    .await?;
    h.k8s(rest, None, "starting", true).await?;
    let owned = h.st(rest).await?;
    let r_tok = owned.lifecycle_changed_at.expect("tok");
    assert!(
        !owned.restoring_pinnable
            && owned.captures.is_empty()
            && !h.pin(rest, pre_art, r_tok, None).await?
    );

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'failed' WHERE sandbox_id = $1"
    ))
    .bind(rest)
    .execute(h.0)
    .await?;
    let unowned = h.st(rest).await?;
    assert!(
        unowned.restoring_pinnable
            && unowned.unordered
            && !unowned.captures.is_empty()
            && !h.pin(rest, post_art, r_tok, None).await?
    );
    assert!(h.pin(rest, pre_art, r_tok, None).await?);
    let after = h.st(rest).await?;
    assert_eq!(
        (
            after.lifecycle_changed_at,
            after.pinned_artifact,
            after.captures.is_empty(),
        ),
        (Some(r_tok), Some(LocalArtifactId::from_uuid(pre_art)), true,)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_node_resolution_and_cas_guard_cover_k8s_and_direct_workers() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let h = H::new(&db.pool);
    let [ha, hb] = std::array::from_fn(|_| format!("h-{}", Uuid::now_v7().simple()));
    let [k8s, direct] = [SubstrateKind::Kubernetes, SubstrateKind::Space];
    h.node(("builder", "ready", k8s, Some(&ha))).await?;
    let stale_a = h.node(("worker", "registered", k8s, Some(&ha))).await?;
    let ready_a = h.node(("worker", "ready", k8s, Some(&ha))).await?;
    let ready_b = h.node(("worker", "ready", k8s, Some(&hb))).await?;
    let d_ok = h.node(("worker", "ready", direct, None)).await?;
    let d_del = h.node(("worker", "deleted", direct, None)).await?;

    for (target, active, exec_host, want) in [
        (Some(stale_a), None, None, Some(ready_a)),
        (None, Some(stale_a), Some(hb.as_str()), Some(ready_a)),
        (None, None, Some(hb.as_str()), Some(ready_b)),
        (Some(d_ok), None, None, Some(d_ok)),
        (Some(d_del), Some(d_ok), None, None),
    ] {
        let sb = h.sb("suspended").await?;
        h.place(sb, target, active).await?;
        if let Some(host) = exec_host {
            h.k8s(sb, Some(host), "terminated", false).await?;
        }
        assert_eq!(h.st(sb).await?.restore_node_id, want);
    }

    let race = h.sb("suspended").await?;
    let art = Uuid::now_v7();
    h.rd(race, art, None, 20).await?;
    let tok = h.st(race).await?.lifecycle_changed_at.expect("tok");
    h.k8s(race, Some(&ha), "terminated", false).await?;
    assert!(!h.pin(race, art, tok, None).await?);
    h.place(race, Some(ready_b), None).await?;
    assert!(!h.pin(race, art, tok, Some(ready_a)).await?);
    assert!(h.pin(race, art, tok, Some(ready_b)).await?);

    let lock_sb = h.sb("restoring").await?;
    let lock_art = Uuid::now_v7();
    h.rd(lock_sb, lock_art, Some(5), 40).await?;
    h.rd(lock_sb, Uuid::now_v7(), None, 30).await?;
    h.k8s(lock_sb, None, "creating", true).await?;
    let lock_st = h.st(lock_sb).await?;
    assert!(lock_st.restoring_pinnable);
    let l_tok = lock_st.lifecycle_changed_at.expect("tok");
    let rr_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*db.pool.connect_options()).clone())
        .await?;
    sqlx::query(sql!(
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"
    ))
    .execute(&rr_pool)
    .await?;
    let rr_db = Db::from(rr_pool);
    let mut claim = db.pool.begin().await?;
    let c_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *claim)
        .await?;
    crate::row_locks::lock_id(&mut *claim, lock_sb).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = $2, activation_attempt_expires_at = NOW() + INTERVAL '5 minutes' WHERE sandbox_id = $1 AND active"
    ))
    .bind(lock_sb)
    .bind(Uuid::now_v7())
    .execute(&mut *claim)
    .await?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let (pinned, waited) = tokio::join!(
        pin_restore_source(
            &rr_db,
            lock_sb,
            LocalArtifactId::from_uuid(lock_art),
            l_tok,
            None,
        ),
        async {
            while !sqlx::query_scalar::<_, bool>(sql!(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))"
            ))
            .bind(c_pid)
            .fetch_one(h.0)
            .await?
            {
                assert!(std::time::Instant::now() < deadline);
                tokio::task::yield_now().await;
            }
            claim.commit().await?;
            TestResult::Ok(())
        }
    );
    waited?;
    assert!(!pinned? && h.st(lock_sb).await?.pinned_artifact.is_none());
    Ok(())
}
