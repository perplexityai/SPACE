//! Plan-cost regressions for [`PENDING_NODELESS_FIRST`] and [`PENDING_NODELESS_AFTER`].

use pplx_space_content_digest::Digest;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::items::nodeless::{
    NODELESS_CANARY_AFTER, NODELESS_CANARY_FIRST, NODELESS_ROLLING_AFTER, NODELESS_ROLLING_FIRST,
    TEMPLATES_CANARY_AFTER, TEMPLATES_CANARY_FIRST,
};
use crate::items::receipts::STARTED_HOLD_PREFIX;
use crate::nodeless_stranded::{
    PENDING_NODELESS_AFTER, PENDING_NODELESS_FIRST, pending_nodeless_subjects,
};
use crate::test_support::{CampaignSeed, insert_campaign};
use crate::{CampaignId, CampaignKind, CampaignPhase, ItemPhase, SubjectKind};

const COMPETING_SMALL: usize = 240;
const COMPETING_LARGE: usize = 1_440;
const RELEASES_SMALL: usize = 600;
const RELEASES_LARGE: usize = 3_600;
const UNTOUCHED_SMALL: usize = 1_000;
const UNTOUCHED_LARGE: usize = 6_000;
const LIM: u32 = 8;
const MAX_ROWS: f64 = 160.0;
const MAX_GROWTH: f64 = 2.2;

struct Measured(&'static str, &'static str, f64, String);

struct Fx {
    tpl: (CampaignId, Uuid, Option<Uuid>),
    mem: (CampaignId, Uuid),
}

async fn seed_c(p: &PgPool, k: CampaignKind, s: u8, ph: CampaignPhase) -> TestResult<CampaignId> {
    let env = |b: u8| EnvironmentReference::new(Digest::sha256([b; 32]));
    let mut seed = CampaignSeed::default();
    (seed.kind, seed.from, seed.to) = (k, env(s), env(s.wrapping_add(50)));
    (seed.phase, seed.per_node, seed.per_cluster) = (ph, 32, 32);
    Ok(insert_campaign(p, seed).await?)
}

#[tokio::test]
async fn pending_nodeless_rolling_stays_bounded() -> TestResult {
    assert_bounded_growth(CampaignPhase::Rolling).await
}

#[tokio::test]
async fn pending_nodeless_canary_avoids_nested_rescans() -> TestResult {
    assert_bounded_growth(CampaignPhase::Canary).await
}

async fn assert_bounded_growth(phase: CampaignPhase) -> TestResult {
    let (s, l) = tokio::try_join!(
        measure(UNTOUCHED_SMALL, COMPETING_SMALL, RELEASES_SMALL, phase),
        measure(UNTOUCHED_LARGE, COMPETING_LARGE, RELEASES_LARGE, phase),
    )?;
    let (Some(s), Some(l)) = (s, l) else {
        return Ok(());
    };
    for (s, l) in s.iter().zip(&l) {
        let g = l.2 / s.2.max(1.0);
        assert!(
            g <= MAX_GROWTH,
            "{phase:?} {} ({}): {g:.2}x:{}",
            s.0,
            s.1,
            l.3
        );
    }
    Ok(())
}

async fn measure(
    untouched: usize,
    competing: usize,
    releases: usize,
    phase: CampaignPhase,
) -> TestResult<Option<Vec<Measured>>> {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(None);
    };
    let pool = &db.pool;
    let fx = seed_fx(pool, untouched, competing, releases, phase).await?;
    let analyze =
        sql!("ANALYZE runtime_upgrade_campaigns, runtime_upgrade_items, template_releases");
    sqlx::query(analyze).execute(pool).await?;
    let is_can = phase == CampaignPhase::Canary;
    let mut out = Vec::new();
    for (label, prep, exec) in cases(&fx, is_can) {
        for mode in PLAN_CACHE_MODES {
            let plan = explain_prepared(pool, &prep, &exec, mode).await?;
            let (r, rep) = (plan.rows_handled(), plan.repeated_rows_handled());
            let outline = plan.outline();
            let seq = outline.contains("Seq Scan on runtime_upgrade_items");
            assert!(!seq, "{label} ({mode}):{outline}");
            if is_can {
                let ok_idx = if label.starts_with("tpl lease") {
                    outline.contains("idx_runtime_upgrade_items_started_canary")
                } else {
                    crate::plan_tests::uses_ordered_started_canary_index(&outline)
                };
                assert!(ok_idx, "{label} ({mode}):{outline}");
            }
            let ok = r > 0.0 && r <= MAX_ROWS && (!is_can || rep <= 64.0);
            assert!(ok, "{label} ({mode}): {r}/{rep}:{outline}");
            out.push(Measured(label, mode, plan.blocks_touched(), outline));
        }
    }
    if let Some(started_tpl) = fx.tpl.2 {
        let (ps, ifs) = (ItemPhase::Pending.as_str(), ItemPhase::InFlight.as_str());
        for mode in PLAN_CACHE_MODES {
            let mut conn = pool.acquire().await?;
            sqlx::query(sqlx::AssertSqlSafe(sql!(&format!(
                "SET plan_cache_mode = {mode}"
            ))))
            .execute(&mut *conn)
            .await?;
            let (_, first_ids): (i64, Vec<Uuid>) = sqlx::query_as(TEMPLATES_CANARY_FIRST)
                .bind(fx.tpl.0)
                .bind(ps)
                .bind(i64::from(LIM))
                .bind(ifs)
                .bind(1_i64)
                .fetch_one(&mut *conn)
                .await?;
            let (_, after_ids): (i64, Vec<Uuid>) = sqlx::query_as(TEMPLATES_CANARY_AFTER)
                .bind(fx.tpl.0)
                .bind(ps)
                .bind(i64::from(LIM))
                .bind(ifs)
                .bind(1_i64)
                .bind(fx.tpl.1)
                .fetch_one(&mut *conn)
                .await?;
            assert_eq!(first_ids, vec![started_tpl]);
            assert_eq!(after_ids, vec![started_tpl]);
        }
    }
    let sk = SubjectKind::Sandbox;
    let p1 = pending_nodeless_subjects(pool, fx.mem.0, sk, None, LIM).await?;
    let p2 = pending_nodeless_subjects(pool, fx.mem.0, sk, Some(fx.mem.1), LIM).await?;
    let t = |p: &super::PendingNodelessPage| (p.gate_open, p.probed, p.subject_ids.len());
    assert_eq!((t(&p1), t(&p2)), ((true, 8, 7), (true, 2, 2)));
    Ok(Some(out))
}

fn cases(fx: &Fx, is_can: bool) -> Vec<(&'static str, String, String)> {
    let (ps, ifs) = (ItemPhase::Pending.as_str(), ItemPhase::InFlight.as_str());
    let h = STARTED_HOLD_PREFIX;
    let pre = "uuid, text, text, text, text, text[], text, text, text, text, bigint";
    let pr = |s: &str, q: &str| format!("PREPARE plan_under_test({s}) AS {q}");
    let s1 = format!("{pre}, text[], text[]");
    let s2 = format!("{pre}, uuid, text[], text[]");
    let (pf, pa) = (
        pr(&s1, PENDING_NODELESS_FIRST),
        pr(&s2, PENDING_NODELESS_AFTER),
    );
    let m = format!(
        "'{ps}','{ifs}','completed',ARRAY['canary','rolling'],'canary','done','failed','{h}',{LIM}"
    );
    let ex = |a: String| format!("EXECUTE plan_under_test({a})");
    let ef = |id: Uuid, s: &str, k: &str, sk: &str| ex(format!("'{id}','{s}',{m},{k},{sk}"));
    let ea = |id: Uuid, s: &str, c: Uuid, k: &str, sk: &str| {
        ex(format!("'{id}','{s}',{m},'{c}',{k},{sk}"))
    };
    let tk = "ARRAY['templates']";
    let mk = "ARRAY['sandbox_memory_drops']";
    let sks = "ARRAY['sandboxes','sandbox_memory_drops']";
    let ((ti, tc, _), (mi, mc)) = (fx.tpl, fx.mem);
    let lp = "uuid, text, bigint, text, bigint";
    let lb = format!("'{mi}','{ps}',{LIM},'{ifs}'");
    let ls3 = format!("{lp}, uuid");
    let lf = if is_can {
        (pr(lp, NODELESS_CANARY_FIRST), ex(format!("{lb},1")))
    } else {
        (pr(lp, NODELESS_ROLLING_FIRST), ex(format!("{lb},32")))
    };
    let la = if is_can {
        (
            pr(&ls3, NODELESS_CANARY_AFTER),
            ex(format!("{lb},1,'{mc}'")),
        )
    } else {
        (
            pr(&ls3, NODELESS_ROLLING_AFTER),
            ex(format!("{lb},32,'{mc}'")),
        )
    };
    let tr = "template_release";
    let mut out = vec![
        ("tpl first", pf.clone(), ef(ti.0, tr, tk, tk)),
        ("tpl after", pa.clone(), ea(ti.0, tr, tc, tk, tk)),
        ("sbx first", pf, ef(mi.0, "sandbox", mk, sks)),
        ("sbx after", pa, ea(mi.0, "sandbox", mc, mk, sks)),
        ("lease first", lf.0, lf.1),
        ("lease after", la.0, la.1),
    ];
    if is_can {
        let tb = format!("'{ti}','{ps}',{LIM},'{ifs}'", ti = ti.0);
        out.push((
            "tpl lease first",
            pr(lp, TEMPLATES_CANARY_FIRST),
            ex(format!("{tb},1")),
        ));
        out.push((
            "tpl lease after",
            pr(&ls3, TEMPLATES_CANARY_AFTER),
            ex(format!("{tb},1,'{tc}'")),
        ));
    }
    out
}

const fn uid(group: u8, seq: usize) -> Uuid {
    Uuid::from_u128(
        0x0194_0020_0000_7000_8000_0000_0000_0000 | ((group as u128) << 40) | (seq as u128),
    )
}

async fn seed_fx(
    pool: &PgPool,
    untouched: usize,
    competing: usize,
    releases: usize,
    phase: CampaignPhase,
) -> TestResult<Fx> {
    let (tk, mk) = (CampaignKind::Templates, CampaignKind::SandboxMemoryDrops);
    let (tr, sb) = (SubjectKind::TemplateRelease, SubjectKind::Sandbox);
    let t_id = seed_c(pool, tk, 1, phase).await?;
    let m_id = seed_c(pool, mk, 2, phase).await?;
    let dh = phase != CampaignPhase::Canary;
    let hist = (competing * 3) / 4;
    let tp = seed_rows(pool, (t_id, tr), 1, hist, untouched, dh).await?;
    let mp = seed_rows(pool, (m_id, sb), 2, hist, untouched, dh).await?;
    seed_other(pool, (tk, tr), 21, tp[0], competing).await?;
    seed_other(pool, (CampaignKind::Sandboxes, sb), 22, mp[0], competing).await?;
    for bg in 0..4u8 {
        let ph = [CampaignPhase::Completed, CampaignPhase::Aborted][usize::from(bg % 2)];
        let c = seed_c(pool, mk, 100 + bg, ph).await?;
        seed_rows(pool, (c, sb), 40 + bg, 180, 60, true).await?;
        let tc = seed_c(pool, tk, 120 + bg, ph).await?;
        seed_rows(pool, (tc, tr), 60 + bg, 180, 60, true).await?;
    }
    let mut started_tpl = None;
    let tpl_cur = tp[tp.len() - 3];
    if phase == CampaignPhase::Canary {
        let retry_id = tp[1];
        sqlx::query(sql!(
            "INSERT INTO templates (id, name) VALUES ($1, 'plan-tpl') ON CONFLICT DO NOTHING"
        ))
        .bind(uid(99, 1))
        .execute(pool)
        .await?;
        for (id, hash, age) in [
            (retry_id, "sha256:plan-retry", 120.0_f64),
            (tpl_cur, "sha256:plan-cursor", 60.0_f64),
        ] {
            sqlx::query(sql!(
                "INSERT INTO template_releases (id, template_name, type, hash, created_at)
                 VALUES ($1, 'plan-tpl', 'fc', $2, now() - make_interval(secs => $3))"
            ))
            .bind(id)
            .bind(hash)
            .bind(age)
            .execute(pool)
            .await?;
        }
        sqlx::query(sql!(
            "INSERT INTO template_releases (template_name, type, hash, created_at)
             SELECT 'plan-tpl', 'fc', 'sha256:plan-other-' || g::text, now() - make_interval(secs => 300 + g)
             FROM generate_series(1, $1) AS g"
        ))
        .bind(i64::try_from(releases).unwrap())
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_items SET started = TRUE, attempts = 1, last_error = 'retry'
             WHERE campaign_id = $1 AND subject_id = $2"
        ))
        .bind(t_id)
        .bind(retry_id)
        .execute(pool)
        .await?;
        started_tpl = Some(retry_id);
    }
    let (tpl, mem) = ((t_id, tpl_cur, started_tpl), (m_id, mp[mp.len() - 3]));
    Ok(Fx { tpl, mem })
}

async fn seed_rows(
    p: &PgPool,
    (c, sk): (CampaignId, SubjectKind),
    group: u8,
    hn: usize,
    untouched: usize,
    dh: bool,
) -> TestResult<Vec<Uuid>> {
    let hist = if dh { "done" } else { "skipped" };
    let total = hn + untouched;
    let ids: Vec<Uuid> = (0..total).map(|s| uid(group, s)).collect();
    let ph: Vec<&str> = (0..total)
        .map(|i| if i < hn { hist } else { "pending" })
        .collect();
    let q = sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, started, attempts, last_error)
         SELECT $1, $2, u.id, u.p, (u.p = 'done'), CASE WHEN u.p = 'pending' THEN 0 ELSE 1 END,
                CASE WHEN u.p = 'skipped' THEN 'off source' ELSE NULL END
         FROM UNNEST($3::uuid[], $4::text[]) AS u(id, p)"
    );
    let _ = sqlx::query(q)
        .bind(c)
        .bind(sk.as_str())
        .bind(&ids)
        .bind(&ph)
        .execute(p)
        .await?;
    Ok(ids[hn..].to_vec())
}

async fn seed_other(
    p: &PgPool,
    (k, sk): (CampaignKind, SubjectKind),
    group: u8,
    sh: Uuid,
    n: usize,
) -> TestResult<()> {
    let other = seed_c(p, k, group, CampaignPhase::Rolling).await?;
    let mut ids: Vec<Uuid> = std::iter::once(sh)
        .chain((1..n).map(|s| uid(group, s)))
        .collect();
    ids.sort_unstable();
    let toks: Vec<Uuid> = (0..ids.len())
        .map(|s| uid(group.wrapping_add(80), s))
        .collect();
    let q = sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, started, attempts, lease_token, lease_expires_at)
         SELECT $1, $2, u.id, 'in_flight', FALSE, 1, u.tok, clock_timestamp() + interval '10 minutes'
         FROM UNNEST($3::uuid[], $4::uuid[]) AS u(id, tok)"
    );
    let _ = sqlx::query(q)
        .bind(other)
        .bind(sk.as_str())
        .bind(&ids)
        .bind(&toks)
        .execute(p)
        .await?;
    Ok(())
}
