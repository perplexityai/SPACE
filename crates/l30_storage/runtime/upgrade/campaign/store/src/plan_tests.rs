//! Plan-cost regressions for [`crate::items::candidates`] and
//! [`crate::sandboxes`]'s keyset walks across campaign item growth under both
//! PostgreSQL plan cache modes (`force_custom_plan` and `force_generic_plan`).

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_content_digest::Digest;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::items::candidates::*;
use crate::items::*;
use crate::sandboxes::*;
use crate::test_support::{CampaignSeed, insert_campaign};
use crate::{
    CampaignId, CampaignKind as K, CampaignPhase as Ph, ItemPhase, SubjectKind, lease_items,
    lease_items_after,
};
use K::{SandboxForceRestarts as Fr, Templates as Tpl};
use Ph::{Canary, Completed, Rolling};

const ITEMS: usize = 240;
const OTHER_CAMPAIGNS: u8 = 5;
const SCALE: usize = 6;
const PAGE_LIMIT: u32 = 8;
const LEASE: Duration = Duration::from_secs(60);
const MAX_BOUNDED_ROWS: f64 = 160.0;
const MAX_CANARY_REP: f64 = 64.0;
const MAX_CANARY_GROWTH: f64 = (SCALE as f64) * 1.5;
const MAX_TARGET_ROWS: f64 = 400.0;
const MAX_BOUNDED_GROWTH: f64 = 2.2;

type Pair = (CampaignId, Uuid);
type SbxCfg = (NodeId, NodeId, usize, u8, u8, bool);
struct Case(&'static str, String, String, f64, Option<f64>, f64);
struct Measured(&'static str, &'static str, f64, f64, String);
struct Cursors(CampaignId, Uuid, Uuid, Uuid, Uuid, Uuid, Vec<Uuid>);
struct Fixture(String, Pair, Pair, Cursors, Cursors);
struct Row<'a>(
    Uuid,
    &'static str,
    &'a str,
    &'static str,
    Option<&'static str>,
);

fn env(byte: u8) -> EnvironmentReference {
    EnvironmentReference::new(Digest::sha256([byte; 32]))
}

#[tokio::test]
async fn campaign_candidate_and_target_reads_stay_bounded_across_scale() -> TestResult {
    let (small, large) = tokio::try_join!(measure(ITEMS), measure(ITEMS * SCALE))?;
    let (Some(small), Some(large)) = (small, large) else {
        return Ok(());
    };
    for (Measured(lbl, mode, mg, sb, _), Measured(_, _, _, lb, out)) in small.iter().zip(&large) {
        let g = lb / sb.max(1.0);
        assert!(g <= *mg, "{lbl} ({mode}): {g:.2}x>{mg:.2}x:{out}");
    }
    Ok(())
}

async fn measure(n_items: usize) -> TestResult<Option<Vec<Measured>>> {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(None);
    };
    let (pool, db) = (&test_db.pool, Db::from(test_db.pool.clone()));
    let fx = seed(pool, n_items).await?;
    sqlx::query(sql!("ANALYZE runtime_upgrade_campaigns, runtime_upgrade_items, sandboxes, sandbox_observed_states, node_status_snapshots, snapshots")).execute(pool).await?;

    let (k8s, pl) = (SubstrateKind::Kubernetes, PAGE_LIMIT as usize);
    let Cursors(rid, r_wrap, r_rej, _, r_st_tgt, r_sp_tgt, ref r_sp_ids) = fx.3;
    let s0 = stopped_pending_target_sandboxes(pool, rid, k8s, &[], None, PAGE_LIMIT).await?;
    let s0_ok = s0.gate_open && s0.items.is_empty();
    assert_eq!((s0_ok, s0.probed, s0.last_probed), (true, pl, Some(r_rej)));
    let st =
        stopped_pending_target_sandboxes(pool, rid, k8s, &[], Some(r_sp_tgt), PAGE_LIMIT).await?;
    let st_ids: Vec<_> = st.items.iter().map(|i| i.sandbox_id).collect();
    assert_eq!(st_ids, *r_sp_ids);

    let t0 = started_pending_target_sandboxes(pool, rid, k8s, &[], None, PAGE_LIMIT).await?;
    let tt =
        started_pending_target_sandboxes(pool, rid, k8s, &[], Some(r_st_tgt), PAGE_LIMIT).await?;
    assert!(t0.gate_open && t0.items.is_empty() && tt.items.len() == pl);

    let all = cases(&fx, n_items - (n_items * 3) / 4);
    let mut out = Vec::with_capacity(all.len() * PLAN_CACHE_MODES.len());
    for Case(lbl, prep, exec, max_r, max_rep, max_g) in all {
        for mode in PLAN_CACHE_MODES {
            let p = explain_prepared(pool, &prep, &exec, mode).await?;
            let (rows, rep, tree) = (p.rows_handled(), p.repeated_rows_handled(), p.outline());
            let ok = rows > 0.0 && rows <= max_r && max_rep.is_none_or(|mr| rep <= mr);
            assert!(ok, "{lbl} ({mode}): rows={rows}/{max_r} rep={rep}:{tree}");
            out.push(Measured(lbl, mode, max_g, p.blocks_touched(), tree));
        }
    }

    for (cid, start) in [fx.1, (rid, r_wrap)] {
        let mut c = Some(start);
        let after = lease_items_after(&db, cid, &mut c, LEASE, PAGE_LIMIT).await?;
        assert_eq!(after.len(), pl);
    }
    for sbx in [&fx.3, &fx.4] {
        let mut cur = Some(sbx.2);
        let got = lease_items_after(&db, sbx.0, &mut cur, LEASE, PAGE_LIMIT).await?;
        assert!(got.is_empty() && cur == Some(sbx.3));
    }
    for cid in [fx.2.0, fx.4.0] {
        assert_eq!(lease_items(&db, cid, LEASE, PAGE_LIMIT).await?.len(), 1);
    }
    Ok(Some(out))
}

fn join_csv(parts: &[&str]) -> String {
    let v: Vec<&str> = parts.iter().copied().filter(|s| !s.is_empty()).collect();
    v.join(", ")
}

fn cases(fx: &Fixture, pend_n: usize) -> Vec<Case> {
    let lim = i64::from(PAGE_LIMIT);
    let ((rt_id, rt_c), (ct_id, ct_c), rs, cs) = (fx.1, fx.2, &fx.3, &fx.4);
    let (p, inf) = (ItemPhase::Pending.as_str(), ItemPhase::InFlight.as_str());
    let (u_p, h_p) = (UNSTARTED_PREFIX, STARTED_HOLD_PREFIX);
    let bt = "text, text, text, text, text, text[], text, text, text[]";
    let bv = format!(
        "'{TARGET_START_SETTLED}', '{TARGET_START_SETTLED_PREFIX}', '{TARGET_STARTING}', \
         '{TARGET_STARTING_PREFIX}', '{}', ARRAY['started','paused'], \
         '{TARGET_START_FAILED_CLEANUP_PREFIX}', '{TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX}', \
         ARRAY['failed','quarantined']",
        fx.0
    );
    let tt = "uuid, text, text[], text, text, text, text, text, text, text, text, text, \
              text, uuid[], text[], text, text, text, bigint, text, text, text, text";
    let t_pfx = |lcs: &str| {
        format!(
            "'{}', '{}', {lcs}, 'stopped', 'disk', 'stop', 'disk', 'sandbox', 'pending', 'ready', \
             '{u_p}', 'in_flight', 'completed', ARRAY[]::uuid[], ARRAY['canary','rolling'], \
             'canary', 'done', 'failed', {lim}, '{TARGET_START_SETTLED}', \
             '{TARGET_START_SETTLED_PREFIX}', '{TARGET_STARTING}', '{TARGET_STARTING_PREFIX}'",
            rs.0.0,
            SubstrateKind::Kubernetes.as_str(),
        )
    };
    let r_tail = format!(
        "ARRAY['started','paused'], '{TARGET_START_FAILED_CLEANUP_PREFIX}', \
         '{TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX}', ARRAY['failed','quarantined']"
    );
    let c_max = (2 * pend_n + 160) as f64;
    let (nbr_t, nbc_t) = (format!("boolean, {bt}"), format!("text, {bt}"));
    let (nbr_tl, nbc_tl) = (format!("true, {bv}"), format!("'{h_p}', {bv}"));
    let nc_tl = format!("'{h_p}'");
    let (st_tl, sp_tl) = (format!("true, {r_tail}"), format!("false, {r_tail}"));
    let r5 = "uuid, text, bigint, text, bigint";
    let c6 = "uuid, text, bigint, text, bigint, text";
    let c7 = "uuid, text, bigint, text, bigint, boolean, text";
    let tg_tl = "boolean, text[], text, text, text[]";
    let (nbr_f, nbr_a) = (&*NODE_BOUND_ROLLING_FIRST, &*NODE_BOUND_ROLLING_AFTER);
    let (nbc_f, nbc_a) = (&*NODE_BOUND_CANARY_FIRST, &*NODE_BOUND_CANARY_AFTER);
    let (spt_f, spt_a) = (
        &*STARTED_PENDING_TARGET_FIRST,
        &*STARTED_PENDING_TARGET_AFTER,
    );
    let sql_f = [
        (r5, "", NODELESS_ROLLING_FIRST, NODELESS_ROLLING_AFTER),
        (r5, &*nbr_t, nbr_f, nbr_a),
        (c6, "text", NODELESS_CANARY_FIRST, NODELESS_CANARY_AFTER),
        (c7, &*nbc_t, nbc_f, nbc_a),
        (tt, tg_tl, spt_f, spt_a),
        (tt, tg_tl, spt_f, spt_a),
    ];
    let a0 = format!("'{}', '{p}', {lim}, '{inf}', 32", rt_id.0);
    let a1 = format!("'{}', '{p}', {lim}, '{inf}', 32", rs.0.0);
    let a2 = format!("'{}', '{p}', {lim}, '{inf}', 1, '{u_p}'", ct_id.0);
    let a3 = format!("'{}', '{p}', {lim}, '{inf}', 1, true, '{u_p}'", cs.0.0);
    let a4 = t_pfx("ARRAY['stopped','started','paused']");
    let a5 = t_pfx("ARRAY['stopped']");
    let arg_f = [
        (&a0, "", false, MAX_BOUNDED_ROWS),
        (&a1, &*nbr_tl, false, MAX_BOUNDED_ROWS),
        (&a2, &*nc_tl, true, c_max),
        (&a3, &*nbc_tl, true, c_max),
        (&a4, &*st_tl, false, MAX_TARGET_ROWS),
        (&a5, &*sp_tl, false, MAX_TARGET_ROWS),
    ];
    let specs = [
        ("nodeless rolling first page", 0, None),
        ("nodeless rolling wrap-around cursor", 0, Some(rt_c)),
        ("node-bound rolling first page", 1, None),
        ("node-bound rolling wrap-around cursor", 1, Some(rs.1)),
        ("node-bound rolling unready cursor", 1, Some(rs.2)),
        ("nodeless canary first page", 2, None),
        ("nodeless canary wrap-around cursor", 2, Some(ct_c)),
        ("node-bound canary first page", 3, None),
        ("node-bound canary wrap-around cursor", 3, Some(cs.1)),
        ("node-bound canary unready cursor", 3, Some(cs.2)),
        ("started_pending_target first page", 4, None),
        ("started_pending_target rejected prefix", 4, Some(rs.2)),
        ("started_pending_target target tail", 4, Some(rs.4)),
        ("stopped_pending_target first page", 5, None),
        ("stopped_pending_target target tail", 5, Some(rs.5)),
    ];
    specs
        .into_iter()
        .map(|(lbl, fi, cur)| {
            let (ht, tt_s, f_sql, a_sql) = sql_f[fi];
            let (ha, ta, can, mr) = arg_f[fi];
            let c_s = cur.map(|c| format!("'{c}'")).unwrap_or_default();
            let (u_t, body) = cur.map_or(("", f_sql), |_| ("uuid", a_sql));
            let (types, args) = (join_csv(&[ht, u_t, tt_s]), join_csv(&[ha, &c_s, ta]));
            let mg = [MAX_BOUNDED_GROWTH, MAX_CANARY_GROWTH][usize::from(can)];
            let pr = format!("PREPARE p_ut({types}) AS {body}");
            let ex = format!("EXECUTE p_ut({args})");
            Case(lbl, pr, ex, mr, can.then_some(MAX_CANARY_REP), mg)
        })
        .collect()
}

async fn mk_cmp(p: &PgPool, ft: (u8, u8), k: K, ph: Ph) -> TestResult<CampaignId> {
    let mut s = CampaignSeed::default();
    (s.from, s.to, s.kind, s.phase, s.per_node, s.per_cluster) =
        (env(ft.0), env(ft.1), k, ph, 32, 32);
    Ok(insert_campaign(p, s).await?)
}

async fn seed(pool: &PgPool, total: usize) -> TestResult<Fixture> {
    let (w, u) = (NodeId::new(), NodeId::new());
    for (n, reachable) in [(w, true), (u, false)] {
        insert_ready_worker_node(pool, n).await?;
        let s = SnapshotSeed {
            reachable,
            ..Default::default()
        };
        upsert_snapshot(pool, n, s).await?;
    }
    let rt = mk_cmp(pool, (1, 2), Tpl, Rolling).await?;
    let ct = mk_cmp(pool, (3, 4), Tpl, Canary).await?;
    let rs = mk_cmp(pool, (1, 2), Fr, Rolling).await?;
    let cs = mk_cmp(pool, (5, 2), Fr, Canary).await?;
    let r_tpl = seed_tpl(pool, rt, total, "done").await?;
    let c_tpl = seed_tpl(pool, ct, total, "skipped").await?;
    let r_sbx = seed_sbx(pool, rs, (w, u, total, 1, 2, true)).await?;
    let c_sbx = seed_sbx(pool, cs, (w, u, total, 5, 2, false)).await?;
    let ts = env(2).to_string();
    for idx in 0..OTHER_CAMPAIGNS {
        let c = mk_cmp(pool, (10 + idx, 30 + idx), Fr, Completed).await?;
        let mut b: Vec<Uuid> = (0..ITEMS).map(|_| Uuid::now_v7()).collect();
        b.sort_unstable();
        ins(pool, c.0, &b, |_| {
            Row(w.as_uuid(), "started", &ts, "done", None)
        })
        .await?;
    }
    Ok(Fixture(ts, r_tpl, c_tpl, r_sbx, c_sbx))
}

async fn seed_tpl(p: &PgPool, id: CampaignId, n: usize, h: &str) -> TestResult<Pair> {
    let (mut ids, d) = (
        (0..n).map(|_| Uuid::now_v7()).collect::<Vec<_>>(),
        (n * 3) / 4,
    );
    ids.sort_unstable();
    let ph: Vec<_> = (0..n).map(|i| if i < d { h } else { "pending" }).collect();
    sqlx::query(sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts, last_error)
         SELECT $1, $2, u.s_id, u.phase, CASE WHEN u.phase = 'pending' THEN 0 ELSE 1 END,
                CASE WHEN u.phase = 'skipped' THEN 'already on target' ELSE NULL END
         FROM UNNEST($3::uuid[], $4::text[]) AS u(s_id, phase)"
    ))
    .bind(id).bind(SubjectKind::TemplateRelease.as_str()).bind(&ids).bind(&ph).execute(p).await?;
    Ok((id, ids[n - 3]))
}

async fn seed_sbx(p: &PgPool, id: CampaignId, cfg: SbxCfg) -> TestResult<Cursors> {
    let (w, u, n, fb, tb, tail_on) = cfg;
    let (done, pl) = ((n * 3) / 4, PAGE_LIMIT as usize);
    let pend_n = n - done;
    let tail = if tail_on { (2 * pl).min(pend_n) } else { 0 };
    let stop_n = tail / 2;
    let (fs, ts) = (env(fb).to_string(), env(tb).to_string());
    let d_ph = if tail_on { "done" } else { "skipped" };
    let d_er = (!tail_on).then_some("already on target");
    let mut ids: Vec<Uuid> = (0..n).map(|_| Uuid::now_v7()).collect();
    ids.sort_unstable();
    let (wu, uu) = (w.as_uuid(), u.as_uuid());
    ins(p, id.0, &ids, |idx| {
        let pi = idx.saturating_sub(done);
        if idx < done {
            Row(wu, "started", &ts, d_ph, d_er)
        } else if tail_on && pi >= pend_n - stop_n {
            Row(wu, "stopped", &ts, "pending", None)
        } else if tail_on && pi >= pend_n - tail {
            Row(wu, "started", &ts, "pending", Some("run started"))
        } else if pi >= pl && pi < (3 * pl).min(pend_n) {
            Row(uu, "started", &fs, "pending", None)
        } else {
            Row(wu, "started", &fs, "pending", None)
        }
    })
    .await?;
    let pend = &ids[done..];
    let wrap = pend[pend_n - 3];
    let pick = |k| if tail > 0 { pend[pend_n - k - 1] } else { wrap };
    let sp_ids = pend[pend_n - stop_n..].to_vec();
    let (c1, c2, st, sp) = (pend[pl - 1], pend[2 * pl - 1], pick(tail), pick(stop_n));
    Ok(Cursors(id, wrap, c1, c2, st, sp, sp_ids))
}

async fn ins<'a>(p: &PgPool, c: Uuid, ids: &[Uuid], f: impl Fn(usize) -> Row<'a>) -> TestResult {
    let (mut nds, mut lcs, mut evs, mut phs, mut ers) = (vec![], vec![], vec![], vec![], vec![]);
    for i in 0..ids.len() {
        let Row(nd, lc, ev, ph, er) = f(i);
        nds.push(nd);
        lcs.push(lc);
        evs.push(ev);
        phs.push(ph);
        ers.push(er);
    }
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id, network_policy_generation)
         SELECT u.s_id, $2, $3, $4, u.lc, 'on_node', u.n_id, 1 FROM UNNEST($1::uuid[], $5::uuid[], $6::text[]) AS u(s_id, n_id, lc)"
    ))
    .bind(ids).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(SubstrateKind::Kubernetes).bind(&nds).bind(&lcs).execute(p).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, runtime, runtime_version, execution_metadata)
         SELECT u.s_id, u.n_id, 'firecracker', '1.15.1', jsonb_build_object('environment', u.env) FROM UNNEST($1::uuid[], $2::uuid[], $3::text[]) AS u(s_id, n_id, env)"
    ))
    .bind(ids).bind(&nds).bind(&evs).execute(p).await?;
    sqlx::query(sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts, last_error)
         SELECT $1, $2, u.s_id, u.ph, CASE WHEN u.ph <> 'pending' OR u.er IS NOT NULL THEN 1 ELSE 0 END, u.er FROM UNNEST($3::uuid[], $4::text[], $5::text[]) AS u(s_id, ph, er)"
    ))
    .bind(c).bind(SubjectKind::Sandbox.as_str()).bind(ids).bind(&phs).bind(&ers).execute(p).await?;
    Ok(())
}
