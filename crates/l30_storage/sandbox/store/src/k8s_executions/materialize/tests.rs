//! The materialization writes record a pod only on the sandbox's active
//! execution, and the pod metadata write only on the generation the caller
//! names.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{
    record_node_name, record_node_name_if_generation_compatible_pod_uid as rec_compat,
    record_node_name_if_generation_pod_uid, record_pod_metadata,
    record_pod_metadata_if_pod_uid as rec_if, record_pod_metadata_on_node as rec_on,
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

    assert!(record_pod_metadata(pool, sandbox, 2, Some(" uid-a "), None).await?);
    let trimmed = vec![
        before[0].clone(),
        row(2, "created", true, (Some("uid-a"), None), None, true),
    ];
    assert_eq!(rows(pool, sandbox).await?, trimmed);
    assert!(!record_pod_metadata(pool, sandbox, 2, Some(" uid-a "), None).await?);
    assert_eq!(rows(pool, sandbox).await?, trimmed);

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
    macro_rules! step { [$($t:tt)*] => {{ let r: TestResult = async { $($t)* }.await; r }}; }
    step![macro_rules! ok { [$($e:expr);+ $(;)?] => { $(assert!($e);)+ }; } let Some(db) = try_pg_test_db().await? else { return Ok(()); }; type S = Option<&'static str>; use crate::k8s_executions::{claim::reset_to_creating as reset, pod_placement as pp, pod_tracking, runtime_attribution as ra}; let (p, u_q) = (&db.pool, sql!("SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1")); let (u_ts, meta, r1, rw, new_ex) = (|s| sqlx::query_scalar::<_, time::OffsetDateTime>(u_q).bind(s).fetch_one(p), |s, e: (S, S, _), n: (S, S)| rec_if(p, s, 1, e.0, e.1, e.2, n.0, n.1), |st, pod, node, mat| vec![row(1, st, true, pod, node, mat)], |s| rows(p, s), async |st| { let s = insert_sandbox(p).await?; insert_execution(p, s, 1, st, true, None).await.map(|()| s) }); let ok_r = |u, n| r1("running", (u, Some("10.0.0.9")), n, true); let (nd, n_tx, compat, claim_rst) = (|s| async move { rw(s).await.map(|r| r[0].5.clone()) }, |s, g, u: S, n: &'static str| async move { let mut tx = p.begin().await?; let ok = record_node_name_if_generation_pod_uid(&mut *tx, s, g, u, n).await?; tx.commit().await.map(|()| ok) }, |s, u: S, ts, n: &'static str| async move { let mut tx = p.begin().await?; let out = rec_compat(&mut *tx, s, 1, u, ts, n).await?; tx.commit().await.map(|()| out) }, async |id| { let mut tx = p.begin().await?; assert!(pp::claim_pod_materialization(&mut *tx, id, 1, None).await?); tx.commit().await }); let (sbx, u2, ip) = (new_ex("creating").await?, Some("uid-2"), "10.0.0.9"); let t0 = u_ts(sbx).await?; ok![!record_pod_metadata(p, sbx, 1, Some("  "), None).await?; !n_tx(sbx, 1, None, "n0").await?; !meta(sbx, (None, None, None), (u2, None)).await?; reset(p, sbx, 1, None).await?; !n_tx(sbx, 1, None, "n1").await?; rw(sbx).await? == r1("creating", (None, None), None, false)]; let (t1, mn) = (u_ts(sbx).await?, |e, t, u, n| rec_on(p, sbx, 1, e, t, Some(u), None, Some(n))); ok![t1 > t0; !meta(sbx, (None, None, None), (u2, None)).await?; !meta(sbx, (None, None, Some(t0)), (u2, None)).await?; !meta(sbx, (None, None, Some(t1)), (Some(" \t "), None)).await?; record_node_name(p, sbx, "n-pre").await?; meta(sbx, (None, None, Some(u_ts(sbx).await?)), (Some("uid-0"), None)).await?; nd(sbx).await?.as_deref() == Some("n-pre"); n_tx(sbx, 1, Some("uid-0"), "n-old").await?; reset(p, sbx, 1, None).await?; nd(sbx).await?.as_deref() == Some("n-old"); record_node_name(p, sbx, "n-fresh").await?; record_pod_metadata(p, sbx, 1, Some("uid-r0"), None).await?; nd(sbx).await?.as_deref() == Some("n-fresh"); record_pod_metadata(p, sbx, 1, Some("uid-r"), None).await?; nd(sbx).await?.is_none(); mn(Some("uid-r"), None, "uid-r", "n-o2").await?; mn(Some("uid-r"), None, "uid-rn", "n-rn").await?; !mn(Some("uid-rn"), None, "uid-rn", "n-rn").await?; !mn(Some("uid-r"), None, "uid-r", "n-rn").await?; !mn(None, None, "uid-r", "n-rn").await?; nd(sbx).await?.as_deref() == Some("n-rn"); reset(p, sbx, 1, None).await?]; let t2p = u_ts(sbx).await?; claim_rst(sbx).await?; let t2 = u_ts(sbx).await?; ok![t2 > t2p; !mn(None, None, "uid-r", "n").await?; !mn(None, Some(t2p), "uid-r", "n").await?; mn(None, Some(t2), "uid-2", "n-b").await?; rw(sbx).await? == r1("created", (u2, None), Some("n-b"), true); reset(p, sbx, 1, None).await?; meta(sbx, (None, None, Some(u_ts(sbx).await?)), (u2, None)).await?; rw(sbx).await? == r1("created", (u2, None), None, true)]; let (rec, u1) = (new_ex("recovering").await?, Some("u1")); let rt0 = u_ts(rec).await?; ok![compat(rec, u1, Some(rt0), "n-r").await? == Some(rt0); compat(rec, u2, Some(rt0), "n-o").await?.is_none(); !meta(rec, (None, None, Some(rt0)), (u2, None)).await?; !meta(rec, (u1, None, Some(rt0)), (None, None)).await?; meta(rec, (u1, None, None), (u1, Some(ip))).await?; nd(rec).await?.as_deref() == Some("n-r")]; let sts = u_ts(rec).await?; ok![sts > rt0; !meta(rec, (u1, Some(ip), None), (u1, None)).await?; meta(rec, (u1, Some(ip), Some(sts)), (u1, None)).await?; rw(rec).await?[0].4.is_none(); !rec_on(p, rec, 1, u1, Some(sts), u1, Some(ip), Some("n-r")).await?; record_pod_metadata(p, rec, 1, u1, Some(ip)).await?; !rec_on(p, rec, 1, u1, Some(sts), u1, None, Some("n-r3")).await?; !rec_on(p, rec, 1, u1, Some(sts), u1, Some("10.0.0.1"), Some("n-r3")).await?; rec_on(p, rec, 1, u1, Some(sts), u1, Some(ip), Some("n-r2")).await?; !meta(rec, (u1, Some(ip), Some(sts)), (u1, None)).await?; meta(rec, (u1, Some(ip), None), (u2, Some("10.0.0.10"))).await?; nd(rec).await?.is_none(); record_pod_metadata(p, rec, 1, Some("u3"), None).await?; !record_pod_metadata(p, rec, 1, None, None).await?; !meta(rec, (None, None, Some(rt0)), (u2, None)).await?; u_ts(rec).await? > sts; n_tx(rec, 1, Some("u3"), "n-prev").await?]; claim_rst(rec).await?; let rt1 = u_ts(rec).await?; ok![nd(rec).await?.as_deref() == Some("n-prev"); rt1 > rt0; !meta(rec, (None, None, Some(rt0)), (u2, None)).await?; meta(rec, (None, None, Some(rt1)), (u2, None)).await?; nd(rec).await?.is_none(); u_ts(rec).await? > rt1; meta(sbx, (u2, None, None), (u2, Some(ip))).await?]; let (settled, s_ts) = (ok_r(u2, None), u_ts(sbx).await?); for sip in [None, Some("10.0.0.1")] { ok![rw(sbx).await? == settled; !meta(sbx, (u2, None, None), (u2, sip)).await?; rw(sbx).await? == settled; u_ts(sbx).await? == s_ts]; } for su in [None, Some("uid-1")] { ok![!meta(sbx, (su, Some(ip), None), (Some("uid-1"), Some("10.0.0.1"))).await?; !n_tx(sbx, 1, su, "n").await?; rw(sbx).await? == settled]; } assert!(n_tx(sbx, 1, u2, "node-2").await?); let (placed, lu, ua, ub, unrec) = (ok_r(u2, Some("node-2")), u_ts(sbx).await?, Some("uid-a"), Some("uid-b"), new_ex("creating").await?); let t_i = u_ts(unrec).await?; ok![rw(sbx).await? == placed; n_tx(sbx, 1, u2, "node-2").await?; u_ts(sbx).await? == lu; !n_tx(sbx, 2, u2, "node-stale").await?; compat(unrec, ua, None, "n").await?.is_none(); compat(unrec, None, Some(t_i), "n").await?.is_none(); compat(unrec, Some(" "), Some(t_i), "n").await?.is_none()]; let ts_a = compat(unrec, ua, Some(t_i), "node-a").await?.unwrap(); ok![ts_a > t_i; compat(unrec, ua, None, "node-a").await? == Some(ts_a)]; for ts in [Some(t_i), Some(ts_a)] { ok![compat(unrec, ub, ts, "node-b").await?.is_none(); !meta(unrec, (None, None, ts), (ub, Some(ip))).await?]; } let (pre_rec, mut c_acq) = (new_ex("creating").await?, p.acquire().await?); ok![rw(unrec).await? == r1("created", (ua, None), Some("node-a"), true); pod_tracking::backfill_missing_pod_uid(&mut *c_acq, pre_rec, Some(1), None, "uid-a", None).await?; compat(pre_rec, ua, None, "node-b").await?.is_some(); rw(pre_rec).await?[0].1 == "creating"]; claim_rst(unrec).await?; let r_ts = u_ts(unrec).await?; let (ts_b, ip_o) = (compat(unrec, ub, Some(r_ts), "node-b").await?.unwrap(), new_ex("creating").await?); ok![compat(unrec, ua, Some(ts_a), "node-stale").await?.is_none(); compat(unrec, None, Some(ts_b), "node-a").await?.is_none(); compat(unrec, ua, Some(r_ts), "node-a").await?.is_none(); compat(unrec, ua, Some(ts_b), "node-a").await?.is_none(); !meta(unrec, (None, None, Some(r_ts)), (ub, Some(ip))).await?; meta(unrec, (ub, None, None), (ub, Some(ip))).await?; rw(unrec).await? == ok_r(ub, Some("node-b")); record_pod_metadata(p, ip_o, 1, None, Some(ip)).await?]; let (ip_ts, set_st) = (u_ts(ip_o).await?, sql!("UPDATE sandbox_k8s_executions SET state = $1 WHERE sandbox_id = $2")); ok![compat(ip_o, ub, Some(ip_ts), "node-b").await?.is_none(); !meta(ip_o, (None, Some(ip), Some(ip_ts)), (None, None)).await?; rw(ip_o).await? == r1("running", (None, Some(ip)), None, false)]; for st in ["suspended", "recovery_failed"] { let (nl, ux) = (new_ex("creating").await?, Some("uid-x")); assert!(record_pod_metadata(p, nl, 1, ux, None).await?); sqlx::query(set_st).bind(st).bind(nl).execute(p).await?; let ts = Some(u_ts(nl).await?); ok![!record_pod_metadata(p, nl, 1, ux, Some(ip)).await?; !meta(nl, (ux, None, ts), (ux, Some(ip))).await?; !n_tx(nl, 1, ux, "nx").await?; compat(nl, ux, ts, "nx").await?.is_none()]; } let mut mtx = p.begin().await?; ok![ra::lock_tracked_pod(&mut *mtx, sbx, 1).await?.unwrap().pod_uid.as_deref() == u2; record_pod_metadata(&mut *mtx, sbx, 1, Some("uid-3"), Some(ip)).await?]; mtx.commit().await?; let ts3 = u_ts(sbx).await?; assert!(record_pod_metadata(p, sbx, 1, Some("uid-3"), Some("10.0.0.12")).await?); let ts4 = u_ts(sbx).await?; ok![ts4 > ts3; !rec_on(p, sbx, 1, Some("uid-3"), Some(ts3), Some("uid-3"), Some(ip), None).await?; rw(sbx).await?[0].4.as_deref() == Some("10.0.0.12"); rec_on(p, sbx, 1, Some("uid-3"), Some(ts4), Some("uid-3"), Some(ip), None).await?; rw(sbx).await? == ok_r(Some("uid-3"), None); !n_tx(sbx, 1, u2, "node-stale").await?; n_tx(sbx, 1, Some("uid-3"), "node-3").await?]; Ok(())]?;
    Ok(())
}
