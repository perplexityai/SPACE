//! Plan-cost regressions for [`crate::items::candidates`] and
//! [`crate::sandboxes`]'s keyset walks across campaign item growth under both
//! PostgreSQL plan cache modes (`force_custom_plan` and `force_generic_plan`).

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_content_digest::Digest;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db_with_max_connections};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::{Connection as _, PgConnection, PgPool};
use uuid::Uuid;

use crate::items::candidates::*;
use crate::items::nodeless::{TEMPLATES_CANARY_AFTER, TEMPLATES_CANARY_FIRST};
use crate::items::receipts::{STARTED_HOLD_PREFIX, UNSTARTED_PREFIX};
use crate::sandboxes::*;
use crate::test_support::{CampaignSeed, insert_campaign};
use crate::{
    CampaignId, CampaignKind as K, CampaignPhase as Ph, ItemPhase, SubjectKind, lease_items,
    lease_items_after,
};
use K::{SandboxForceRestarts as Fr, SandboxMemoryDrops as Mem, Templates as Tpl};
use Ph::{Canary, Completed, Rolling};

const ITEMS: usize = 240;
const CANARY_UNTOUCHED_SMALL: usize = 1_000;
const CANARY_UNTOUCHED_LARGE: usize = 10_000;
const OTHER_CAMPAIGNS: u8 = 5;
const SCALE: usize = 6;
const PAGE_LIMIT: u32 = 8;
const LEASE: Duration = Duration::from_secs(60);
const MAX_BOUNDED_ROWS: f64 = 160.0;
const MAX_CANARY_REP: f64 = 64.0;
const MAX_TARGET_ROWS: f64 = 400.0;
const MAX_BOUNDED_GROWTH: f64 = 2.2;

type Pair = (CampaignId, Uuid);
type SbxCfg = (NodeId, NodeId, u8, u8, u8, bool);
struct Case(&'static str, usize, String, String, f64, bool);
struct Measured(&'static str, &'static str, f64, String);
struct Cursors(CampaignId, Uuid, Uuid, Uuid, Uuid, Uuid, Vec<Uuid>);
struct Fixture(String, (NodeId, NodeId), Pair, Pair, Pair, Cursors, Cursors);
struct Row(Uuid, &'static str, i16, &'static str, Option<&'static str>);

const fn uid(group: u8, band: u8, seq: usize) -> Uuid {
    let hi = 0x0194_0010_0000_7000_8000_0000_0000_0000;
    Uuid::from_u128(hi | ((group as u128) << 40) | ((band as u128) << 32) | (seq as u128))
}

fn env(byte: u8) -> EnvironmentReference {
    EnvironmentReference::new(Digest::sha256([byte; 32]))
}

#[tokio::test(flavor = "current_thread")]
async fn campaign_candidate_and_target_reads_stay_bounded_across_scale() -> TestResult {
    let Some(test_db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let fx = seed(pool).await?;
    let mut c0 = pool.acquire().await?.detach();
    let mut c1 = pool.acquire().await?.detach();
    let mut cg = pool.acquire().await?.detach();
    let preps = prep_sql(&cases(&fx));
    let (pc, pg) = (
        format!("SET plan_cache_mode = {};\n{preps}", PLAN_CACHE_MODES[0]),
        format!("SET plan_cache_mode = {};\n{preps}", PLAN_CACHE_MODES[1]),
    );
    tokio::try_join!(
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(&pc))).execute(&mut c0),
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(&pc))).execute(&mut c1),
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(&pg))).execute(&mut cg),
    )?;
    let small = measure(pool, (&mut c0, &mut c1, &mut cg), &fx, false).await?;
    grow(pool, &fx).await?;
    let re_pg = format!("DEALLOCATE ALL;\n{pg}");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(&re_pg)))
        .execute(&mut cg)
        .await?;
    let large = measure(pool, (&mut c0, &mut c1, &mut cg), &fx, true).await?;
    tokio::try_join!(c0.close(), c1.close(), cg.close())?;
    for (Measured(lbl, mode, sb, _), Measured(_, _, lb, out)) in small.iter().zip(&large) {
        let g = lb / sb.max(1.0);
        assert!(
            g <= MAX_BOUNDED_GROWTH,
            "{lbl} ({mode}): {g:.2}x>{MAX_BOUNDED_GROWTH:.2}x:{out}"
        );
    }
    Ok(())
}

async fn measure(
    pool: &PgPool,
    (c0, c1, cg): (&mut PgConnection, &mut PgConnection, &mut PgConnection),
    fx: &Fixture,
    verify_leases: bool,
) -> TestResult<Vec<Measured>> {
    let db = Db::from(pool.clone());
    sqlx::query(sql!("VACUUM (ANALYZE) runtime_upgrade_campaigns, runtime_upgrade_items, sandboxes, sandbox_observed_states, node_status_snapshots")).execute(pool).await?;

    let (k8s, pl) = (SubstrateKind::Kubernetes, PAGE_LIMIT as usize);
    let Cursors(rid, r_wrap, r_rej, _, r_st_tgt, r_sp_tgt, ref r_sp_ids) = fx.5;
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

    let all = cases(fx);
    let mid = all.len() / 2;
    let (mut out, hi, gn) = tokio::try_join!(
        explain_slice(c0, PLAN_CACHE_MODES[0], &all[..mid]),
        explain_slice(c1, PLAN_CACHE_MODES[0], &all[mid..]),
        explain_slice(cg, PLAN_CACHE_MODES[1], &all),
    )?;
    out.extend(hi);
    out.extend(gn);
    if !verify_leases {
        return Ok(out);
    }

    for (cid, start) in [fx.2, (rid, r_wrap)] {
        let mut c = Some(start);
        let after = lease_items_after(&db, cid, &mut c, LEASE, PAGE_LIMIT).await?;
        assert_eq!(after.len(), pl);
    }
    for sbx in [&fx.5, &fx.6] {
        let mut cur = Some(sbx.2);
        let got = lease_items_after(&db, sbx.0, &mut cur, LEASE, PAGE_LIMIT).await?;
        assert!(got.is_empty() && cur == Some(sbx.3));
    }
    for cid in [fx.3.0, fx.4.0, fx.6.0] {
        assert_eq!(lease_items(&db, cid, LEASE, PAGE_LIMIT).await?.len(), 1);
    }
    Ok(out)
}

pub(super) fn uses_ordered_started_canary_index(tree: &str) -> bool {
    let (mut stack, mut saw) = (Vec::<(usize, &str)>::new(), false);
    for line in tree.lines().filter(|l| !l.is_empty()) {
        let (indent, trimmed) = (line.len() - line.trim_start().len(), line.trim_start());
        while stack.last().is_some_and(|(d, _)| *d >= indent) {
            stack.pop();
        }
        let in_agg = stack.iter().any(|(_, n)| n.starts_with("Aggregate:"));
        if !in_agg && trimmed.contains("idx_runtime_upgrade_items_started_canary") {
            saw = true;
            if trimmed.starts_with("Bitmap ") || stack.iter().any(|(_, n)| n.starts_with("Sort:")) {
                return false;
            }
        }
        stack.push((indent, trimmed));
    }
    saw
}

async fn explain_slice(
    conn: &mut PgConnection,
    mode: &'static str,
    slice: &[Case],
) -> TestResult<Vec<Measured>> {
    let mut out = Vec::with_capacity(slice.len());
    for Case(lbl, _, _, exec, max_r, can) in slice {
        let q = sqlx::AssertSqlSafe(sql!(exec.as_str()));
        let mut raw: serde_json::Value = sqlx::query_scalar(q).fetch_one(&mut *conn).await?;
        let p: PlanNode = serde_json::from_value(raw[0]["Plan"].take())?;
        let (rows, rep, tree) = (p.rows_handled(), p.repeated_rows_handled(), p.outline());
        assert!(
            !tree.contains("Seq Scan on runtime_upgrade_items"),
            "{lbl} ({mode}):{tree}"
        );
        let is_tgt = lbl.contains("_pending_target ");
        if *can {
            let ok_idx = if lbl.starts_with("templates canary") || is_tgt {
                tree.contains("idx_runtime_upgrade_items_started_canary")
            } else {
                uses_ordered_started_canary_index(&tree)
            };
            assert!(ok_idx, "{lbl} ({mode}):{tree}");
        }
        let ok = rows > 0.0 && rows <= *max_r && (!*can || is_tgt || rep <= MAX_CANARY_REP);
        assert!(ok, "{lbl} ({mode}): rows={rows}/{max_r} rep={rep}:{tree}");
        out.push(Measured(lbl, mode, p.blocks_touched(), tree));
    }
    Ok(out)
}

fn prep_sql(all: &[Case]) -> String {
    let (mut seen, mut sql_s) = (0u32, String::new());
    for Case(_, pid, pr, ..) in all {
        if seen & (1 << pid) == 0 {
            seen |= 1 << pid;
            sql_s.push_str(pr);
            sql_s.push_str(";\n");
        }
    }
    sql_s
}

fn join_csv(parts: &[&str]) -> String {
    let v: Vec<&str> = parts.iter().copied().filter(|s| !s.is_empty()).collect();
    v.join(", ")
}

fn cases(fx: &Fixture) -> Vec<Case> {
    let lim = i64::from(PAGE_LIMIT);
    let ((rt_id, rt_c), (ct_id, ct_c), (ct_tpl_id, ct_tpl_c), rs, cs) =
        (fx.2, fx.3, fx.4, &fx.5, &fx.6);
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
    let t_pfx = |cid: CampaignId, lcs: &str| {
        format!(
            "'{}', '{}', {lcs}, 'stopped', 'disk', 'stop', 'disk', 'sandbox', 'pending', 'ready', \
             '{u_p}', 'in_flight', 'completed', ARRAY[]::uuid[], ARRAY['canary','rolling'], \
             'canary', 'done', 'failed', {lim}, '{TARGET_START_SETTLED}', \
             '{TARGET_START_SETTLED_PREFIX}', '{TARGET_STARTING}', '{TARGET_STARTING_PREFIX}'",
            cid.0,
            SubstrateKind::Kubernetes.as_str(),
        )
    };
    let r_tail = format!(
        "ARRAY['started','paused'], '{TARGET_START_FAILED_CLEANUP_PREFIX}', \
         '{TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX}', ARRAY['failed','quarantined']"
    );
    let nbr_t = format!("boolean, {bt}");
    let nbr_tl = format!("true, {bv}");
    let (st_tl, sp_tl) = (format!("true, {r_tail}"), format!("false, {r_tail}"));
    let r5 = "uuid, text, bigint, text, bigint";
    let tg_tl = "boolean, text[], text, text, text[], uuid, boolean, text";
    let (nbr_f, nbr_a) = (&*NODE_BOUND_ROLLING_FIRST, &*NODE_BOUND_ROLLING_AFTER);
    let (nbc_f, nbc_a) = (&*NODE_BOUND_CANARY_FIRST, &*NODE_BOUND_CANARY_AFTER);
    let spt = &*STARTED_PENDING_TARGET;
    let sql_f = [
        (r5, "", NODELESS_ROLLING_FIRST, NODELESS_ROLLING_AFTER),
        (r5, &*nbr_t, nbr_f, nbr_a),
        (r5, "", NODELESS_CANARY_FIRST, NODELESS_CANARY_AFTER),
        (r5, &*nbr_t, nbc_f, nbc_a),
        (r5, "", TEMPLATES_CANARY_FIRST, TEMPLATES_CANARY_AFTER),
        (tt, tg_tl, spt, spt),
        (tt, tg_tl, spt, spt),
        (tt, tg_tl, spt, spt),
        (tt, tg_tl, spt, spt),
    ];
    let a0 = format!("'{}', '{p}', {lim}, '{inf}', 32", rt_id.0);
    let a1 = format!("'{}', '{p}', {lim}, '{inf}', 32", rs.0.0);
    let a2 = format!("'{}', '{p}', {lim}, '{inf}', 1", ct_id.0);
    let a3 = format!("'{}', '{p}', {lim}, '{inf}', 1", cs.0.0);
    let a4 = format!("'{}', '{p}', {lim}, '{inf}', 1", ct_tpl_id.0);
    let a5 = t_pfx(rs.0, "ARRAY['stopped','started','paused']");
    let a6 = t_pfx(rs.0, "ARRAY['stopped']");
    let a7 = t_pfx(cs.0, "ARRAY['stopped','started','paused']");
    let a8 = t_pfx(cs.0, "ARRAY['stopped']");
    let arg_f = [
        (&a0, "", false, MAX_BOUNDED_ROWS),
        (&a1, &*nbr_tl, false, MAX_BOUNDED_ROWS),
        (&a2, "", true, MAX_BOUNDED_ROWS),
        (&a3, &*nbr_tl, true, MAX_BOUNDED_ROWS),
        (&a4, "", true, MAX_BOUNDED_ROWS),
        (&a5, &*st_tl, false, MAX_TARGET_ROWS),
        (&a6, &*sp_tl, false, MAX_TARGET_ROWS),
        (&a7, &*st_tl, true, MAX_TARGET_ROWS),
        (&a8, &*sp_tl, true, MAX_TARGET_ROWS),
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
        ("templates canary first page", 4, None),
        ("templates canary wrap-around cursor", 4, Some(ct_tpl_c)),
        ("started_pending_target first page", 5, None),
        ("started_pending_target rejected prefix", 5, Some(rs.2)),
        ("started_pending_target target tail", 5, Some(rs.4)),
        ("stopped_pending_target first page", 6, None),
        ("stopped_pending_target target tail", 6, Some(rs.5)),
        ("started_pending_target canary first page", 7, None),
        ("stopped_pending_target canary first page", 8, None),
    ];
    specs
        .into_iter()
        .map(|(lbl, fi, cur)| {
            let is_tgt = fi >= 5;
            let pid = if is_tgt {
                10
            } else {
                fi * 2 + usize::from(cur.is_some())
            };
            let (ht, tt_s, f_sql, a_sql) = sql_f[fi];
            let (ha, ta, can, mr) = arg_f[fi];
            let (types, args, body) = if is_tgt {
                let min_id = min_uuid_after(cur).unwrap();
                (
                    join_csv(&[ht, tt_s]),
                    format!("{ha}, {ta}, '{min_id}', true, '{h_p}'"),
                    f_sql,
                )
            } else {
                let c_s = cur.map(|c| format!("'{c}'")).unwrap_or_default();
                let (u_t, b) = cur.map_or(("", f_sql), |_| ("uuid", a_sql));
                (join_csv(&[ht, u_t, tt_s]), join_csv(&[ha, &c_s, ta]), b)
            };
            let pr = format!("PREPARE p_{pid}({types}) AS {body}");
            let ex = format!(
                "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) EXECUTE p_{pid}({args})"
            );
            Case(lbl, pid, pr, ex, mr, can)
        })
        .collect()
}

async fn mk_cmp(e: impl Executor<'_>, ft: (u8, u8), k: K, ph: Ph) -> TestResult<CampaignId> {
    let mut s = CampaignSeed::default();
    (s.from, s.to, s.kind, s.phase, s.per_node, s.per_cluster) =
        (env(ft.0), env(ft.1), k, ph, 32, 32);
    Ok(insert_campaign(e, s).await?)
}

async fn seed(pool: &PgPool) -> TestResult<Fixture> {
    let (w, u) = (NodeId::new(), NodeId::new());
    for (n, reachable) in [(w, true), (u, false)] {
        insert_ready_worker_node(pool, n).await?;
        let s = SnapshotSeed {
            reachable,
            ..Default::default()
        };
        upsert_snapshot(pool, n, s).await?;
    }
    let mut tx = pool.begin().await?;
    sqlx::query(sql!("SET LOCAL session_replication_role = 'replica'"))
        .execute(&mut *tx)
        .await?;
    let rt = mk_cmp(&mut *tx, (1, 2), Mem, Rolling).await?;
    let ct = mk_cmp(&mut *tx, (3, 4), Mem, Canary).await?;
    let ct_tpl = mk_cmp(&mut *tx, (6, 7), Tpl, Canary).await?;
    let rs = mk_cmp(&mut *tx, (1, 2), Fr, Rolling).await?;
    let cs = mk_cmp(&mut *tx, (5, 2), Fr, Canary).await?;
    let r_mem = seed_nodeless(&mut tx, rt, SubjectKind::Sandbox, 1, "done").await?;
    let c_mem = seed_nodeless(&mut tx, ct, SubjectKind::Sandbox, 2, "skipped").await?;
    let c_tpl = seed_nodeless(&mut tx, ct_tpl, SubjectKind::TemplateRelease, 5, "skipped").await?;
    let r_sbx = seed_sbx(&mut tx, rs, (w, u, 3, 1, 2, true)).await?;
    let c_sbx = seed_sbx(&mut tx, cs, (w, u, 4, 5, 2, false)).await?;
    let wu = w.as_uuid();
    for idx in 0..OTHER_CAMPAIGNS {
        let c = mk_cmp(&mut *tx, (10 + idx, 30 + idx), Fr, Completed).await?;
        let b: Vec<Uuid> = (0..ITEMS).map(|s| uid(10 + idx, 0, s)).collect();
        ins(&mut tx, c.0, &b, |_| Row(wu, "started", 2, "done", None)).await?;
    }
    tx.commit().await?;
    Ok(Fixture(
        env(2).to_string(),
        (w, u),
        r_mem,
        c_mem,
        c_tpl,
        r_sbx,
        c_sbx,
    ))
}

async fn grow(pool: &PgPool, fx: &Fixture) -> TestResult {
    let (done0, delta) = ((ITEMS * 3) / 4, ITEMS * (SCALE - 1));
    let (add_d, add_p, wu) = ((delta * 3) / 4, delta - (delta * 3) / 4, fx.1.0.as_uuid());
    let can_p0 = CANARY_UNTOUCHED_SMALL - (ITEMS - done0);
    let can_add_p = CANARY_UNTOUCHED_LARGE - CANARY_UNTOUCHED_SMALL;
    let mut tx = pool.begin().await?;
    sqlx::query(sql!("SET LOCAL session_replication_role = 'replica'"))
        .execute(&mut *tx)
        .await?;
    for (cid, sk, g, h, p0, np) in [
        (fx.2.0, SubjectKind::Sandbox, 1u8, "done", 0, add_p),
        (
            fx.3.0,
            SubjectKind::Sandbox,
            2u8,
            "skipped",
            can_p0,
            can_add_p,
        ),
        (
            fx.4.0,
            SubjectKind::TemplateRelease,
            5u8,
            "skipped",
            can_p0,
            can_add_p,
        ),
    ] {
        let mut ids: Vec<_> = (0..add_d).map(|s| uid(g, 0, done0 + s)).collect();
        ids.extend((0..np).map(|s| uid(g, 2, p0 + s)));
        ins_items(&mut tx, cid, sk, &ids, add_d, h).await?;
    }
    let mut r_ids: Vec<_> = (0..add_d).map(|s| uid(3, 0, done0 + s)).collect();
    r_ids.extend((0..add_p).map(|s| uid(3, 2, s)));
    ins(&mut tx, fx.5.0.0, &r_ids, |i| {
        if i < add_d {
            Row(wu, "started", 2, "done", None)
        } else {
            Row(wu, "started", 1, "pending", None)
        }
    })
    .await?;
    let mut c_ids: Vec<_> = (0..add_d).map(|s| uid(4, 0, done0 + s)).collect();
    c_ids.extend((0..can_add_p).map(|s| uid(4, 2, can_p0 + s)));
    ins_items(
        &mut tx,
        fx.6.0,
        SubjectKind::Sandbox,
        &c_ids,
        add_d,
        "skipped",
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

fn band_ids(g: u8) -> (Vec<Uuid>, usize, usize) {
    let (done, pl) = ((ITEMS * 3) / 4, PAGE_LIMIT as usize);
    let (b1, b3) = (3 * pl, ITEMS - done - 3 * pl);
    let mut ids: Vec<_> = (0..done).map(|s| uid(g, 0, s)).collect();
    ids.extend((0..b1).map(|s| uid(g, 1, s)));
    ids.extend((0..b3).map(|s| uid(g, 3, s)));
    (ids, done, ITEMS - done)
}

async fn seed_nodeless(
    c: &mut PgConnection,
    id: CampaignId,
    sk: SubjectKind,
    g: u8,
    h: &str,
) -> TestResult<Pair> {
    let (mut ids, done, pend_n) = band_ids(g);
    let wrap = ids[ITEMS - 3];
    if h == "skipped" {
        ids.extend((0..(CANARY_UNTOUCHED_SMALL - pend_n)).map(|s| uid(g, 2, s)));
    }
    ins_items(c, id, sk, &ids, done, h).await?;
    Ok((id, wrap))
}

async fn ins_items(
    c: &mut PgConnection,
    id: CampaignId,
    sk: SubjectKind,
    ids: &[Uuid],
    d: usize,
    h: &str,
) -> TestResult {
    let ph: Vec<_> = (0..ids.len())
        .map(|i| if i < d { h } else { "pending" })
        .collect();
    sqlx::query(sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, started, attempts, last_error)
         SELECT $1, $2, u.s_id, u.phase, (u.phase = 'done'), CASE WHEN u.phase = 'pending' THEN 0 ELSE 1 END,
                CASE WHEN u.phase = 'skipped' THEN 'already on target' ELSE NULL END
         FROM UNNEST($3::uuid[], $4::text[]) AS u(s_id, phase)"
    ))
    .bind(id).bind(sk.as_str()).bind(ids).bind(&ph).execute(c).await?;
    Ok(())
}

async fn seed_sbx(c: &mut PgConnection, id: CampaignId, cfg: SbxCfg) -> TestResult<Cursors> {
    let (w, u, g, fb, tb, tail_on) = cfg;
    let (ids, done, pend_n) = band_ids(g);
    let pl = PAGE_LIMIT as usize;
    let tail = if tail_on { 2 * pl } else { 0 };
    let stop_n = tail / 2;
    let d_ph = if tail_on { "done" } else { "skipped" };
    let d_er = (!tail_on).then_some("already on target");
    let (wu, uu, fb, tb) = (w.as_uuid(), u.as_uuid(), i16::from(fb), i16::from(tb));
    ins(c, id.0, &ids, |idx| {
        let pi = idx.saturating_sub(done);
        if idx < done {
            Row(wu, "started", tb, d_ph, d_er)
        } else if tail_on && pi >= pend_n - stop_n {
            Row(wu, "stopped", tb, "pending", None)
        } else if tail_on && pi >= pend_n - tail {
            Row(wu, "started", tb, "pending", Some("run started"))
        } else if pi >= pl && pi < 3 * pl {
            Row(uu, "started", fb, "pending", None)
        } else {
            Row(wu, "started", fb, "pending", None)
        }
    })
    .await?;
    if !tail_on {
        let extra: Vec<_> = (0..(CANARY_UNTOUCHED_SMALL - pend_n))
            .map(|s| uid(g, 2, s))
            .collect();
        ins_items(c, id, SubjectKind::Sandbox, &extra, 0, "skipped").await?;
    }
    let pend = &ids[done..];
    let wrap = pend[pend_n - 3];
    let pick = |k| if tail > 0 { pend[pend_n - k - 1] } else { wrap };
    let sp_ids = pend[pend_n - stop_n..].to_vec();
    let (c1, c2, st, sp) = (pend[pl - 1], pend[2 * pl - 1], pick(tail), pick(stop_n));
    Ok(Cursors(id, wrap, c1, c2, st, sp, sp_ids))
}

async fn ins(
    c: &mut PgConnection,
    cid: Uuid,
    ids: &[Uuid],
    f: impl Fn(usize) -> Row,
) -> TestResult {
    let (mut nds, mut lcs, mut evs, mut phs, mut ers) = (vec![], vec![], vec![], vec![], vec![]);
    for i in 0..ids.len() {
        let Row(nd, lc, ev, ph, er) = f(i);
        nds.push(nd);
        lcs.push(lc);
        evs.push(ev);
        phs.push(ph);
        ers.push(er);
    }
    let ej = |b| format!(r#"{{"environment":"{}"}}"#, env(b));
    sqlx::query(sql!(
        "WITH env_lut AS (SELECT $7::jsonb AS e1, $8::jsonb AS e2, $9::jsonb AS e5),
         sb AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id, network_policy_generation)
             SELECT u.s_id, $2, $3, $4, u.lc, 'on_node', u.n_id, 1 FROM UNNEST($1::uuid[], $5::uuid[], $6::text[]) AS u(s_id, n_id, lc)
         ),
         sos AS (
             INSERT INTO sandbox_observed_states (sandbox_id, node_id, runtime, runtime_version, execution_metadata)
             SELECT u.s_id, u.n_id, 'firecracker', '1.15.1', CASE u.ev WHEN 1 THEN env_lut.e1 WHEN 2 THEN env_lut.e2 ELSE env_lut.e5 END
             FROM env_lut, UNNEST($1::uuid[], $5::uuid[], $10::smallint[]) AS u(s_id, n_id, ev)
         )
         INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, started, attempts, last_error)
         SELECT $11, $12, u.s_id, u.ph, (u.ph = 'done' OR (u.ph = 'pending' AND u.er IS NOT NULL)),
                CASE WHEN u.ph <> 'pending' OR u.er IS NOT NULL THEN 1 ELSE 0 END, u.er
         FROM UNNEST($1::uuid[], $13::text[], $14::text[]) AS u(s_id, ph, er)"
    ))
    .bind(ids).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(SubstrateKind::Kubernetes)
    .bind(&nds).bind(&lcs).bind(ej(1)).bind(ej(2)).bind(ej(5)).bind(&evs)
    .bind(cid).bind(SubjectKind::Sandbox.as_str()).bind(&phs).bind(&ers)
    .execute(c).await?;
    Ok(())
}
