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
};
use crate::items::receipts::{STARTED_HOLD_PREFIX, UNSTARTED_PREFIX};
use crate::nodeless_stranded::{
    PENDING_NODELESS_AFTER, PENDING_NODELESS_FIRST, pending_nodeless_subjects,
};
use crate::test_support::{CampaignSeed, insert_campaign};
use crate::{CampaignId, CampaignKind, CampaignPhase, ItemPhase, SubjectKind};

const ITEMS: usize = 240;
const SCALE: usize = 6;
const LIM: u32 = 8;

struct Measured(&'static str, &'static str, f64, String);

struct Fx {
    tpl: (CampaignId, Uuid),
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
    assert_bounded_growth(CampaignPhase::Rolling, 2.2).await
}

#[tokio::test]
async fn pending_nodeless_canary_avoids_nested_rescans() -> TestResult {
    assert_bounded_growth(CampaignPhase::Canary, 9.0).await
}

async fn assert_bounded_growth(phase: CampaignPhase, max_g: f64) -> TestResult {
    let (s, l) = tokio::try_join!(measure(ITEMS, phase), measure(ITEMS * SCALE, phase))?;
    let (Some(s), Some(l)) = (s, l) else {
        return Ok(());
    };
    for (s, l) in s.iter().zip(&l) {
        let g = l.2 / s.2.max(1.0);
        let pass = g <= max_g;
        eprintln!(
            "PLAN_PARITY | nodeless_growth | phase={phase:?} | label={} | mode={} | small_blocks={:.1} | large_blocks={:.1} | ratio={g:.2} | max={max_g:.2} | pass={pass}",
            s.0, s.1, s.2, l.2
        );
    }
    for (s, l) in s.iter().zip(&l) {
        let g = l.2 / s.2.max(1.0);
        assert!(g <= max_g, "{phase:?} {} ({}): {g:.2}x:{}", s.0, s.1, l.3);
    }
    Err(format!("PLAN_PARITY_PROBE (expected failure): {phase:?}; see stderr").into())
}

async fn measure(n: usize, phase: CampaignPhase) -> TestResult<Option<Vec<Measured>>> {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(None);
    };
    let pool = &db.pool;
    if n == ITEMS {
        let version: String = sqlx::query_scalar(sql!("SELECT version()"))
            .fetch_one(pool)
            .await?;
        let (datname, datcollate, datctype, datlocprovider, daticulocale): (
            String,
            String,
            String,
            String,
            String,
        ) = sqlx::query_as(sql!(
            "SELECT datname::text, datcollate::text, datctype::text, datlocprovider::text,
                    COALESCE(daticulocale, '')::text
               FROM pg_database
              WHERE datname = current_database()"
        ))
        .fetch_one(pool)
        .await?;
        eprintln!(
            "PLAN_PARITY | nodeless | phase={phase:?} | server | version={version} | datname={datname} | datcollate={datcollate} | datctype={datctype} | datlocprovider={datlocprovider} | daticulocale={daticulocale}"
        );
    }
    let fx = seed_fx(pool, n, phase).await?;
    let analyze = sql!("ANALYZE runtime_upgrade_campaigns, runtime_upgrade_items");
    sqlx::query(analyze).execute(pool).await?;
    let is_can = phase == CampaignPhase::Canary;
    let cap = (2 * (n / 4) + 160) as f64;
    let max_r = if is_can { cap } else { 160.0 };
    let mut out = Vec::new();
    for (label, prep, exec) in cases(&fx, is_can) {
        for mode in PLAN_CACHE_MODES {
            let plan = explain_prepared(pool, &prep, &exec, mode).await?;
            let (r, rep) = (plan.rows_handled(), plan.repeated_rows_handled());
            let outline = plan.outline();
            let seq = outline.contains("Seq Scan on runtime_upgrade_items");
            let blocks = plan.blocks_touched();
            let one_line = outline.replace('\n', " ; ");
            eprintln!(
                "PLAN_PARITY | nodeless | phase={phase:?} | n={n} | label={label} | mode={mode} | blocks={blocks:.1} | seq={seq} | rows={r:.1} | rep={rep:.1} | outline={one_line}"
            );
            assert!(!seq, "{label} ({mode}):{outline}");
            let ok = r > 0.0 && r <= max_r && (!is_can || rep <= 64.0);
            assert!(ok, "{label} ({mode}): {r}/{rep}:{outline}");
            out.push(Measured(label, mode, blocks, outline));
        }
    }
    if !is_can {
        let sk = SubjectKind::Sandbox;
        let p1 = pending_nodeless_subjects(pool, fx.mem.0, sk, None, LIM).await?;
        let p2 = pending_nodeless_subjects(pool, fx.mem.0, sk, Some(fx.mem.1), LIM).await?;
        let t = |p: &super::PendingNodelessPage| (p.gate_open, p.probed, p.subject_ids.len());
        assert_eq!((t(&p1), t(&p2)), ((true, 8, 7), (true, 2, 2)));
    }
    Ok(Some(out))
}

fn cases(fx: &Fx, is_can: bool) -> [(&'static str, String, String); 6] {
    let (ps, ifs) = (ItemPhase::Pending.as_str(), ItemPhase::InFlight.as_str());
    let (h, u) = (STARTED_HOLD_PREFIX, UNSTARTED_PREFIX);
    let pre = "uuid, text, text, text, text, text[], text, text, text, text, bigint";
    let pr = |s: &str, q: &str| format!("PREPARE plan_under_test({s}) AS {q}");
    let s1 = format!("{pre}, text[], text, text[]");
    let s2 = format!("{pre}, uuid, text[], text, text[]");
    let (pf, pa) = (
        pr(&s1, PENDING_NODELESS_FIRST),
        pr(&s2, PENDING_NODELESS_AFTER),
    );
    let m = format!(
        "'{ps}','{ifs}','completed',ARRAY['canary','rolling'],'canary','done','failed','{h}',{LIM}"
    );
    let ex = |a: String| format!("EXECUTE plan_under_test({a})");
    let ef = |id: Uuid, s: &str, k: &str, sk: &str| ex(format!("'{id}','{s}',{m},{k},'{u}',{sk}"));
    let ea = |id: Uuid, s: &str, c: Uuid, k: &str, sk: &str| {
        ex(format!("'{id}','{s}',{m},'{c}',{k},'{u}',{sk}"))
    };
    let tk = "ARRAY['templates']";
    let mk = "ARRAY['sandbox_memory_drops']";
    let sks = "ARRAY['sandboxes','sandbox_memory_drops']";
    let ((ti, tc), (mi, mc)) = (fx.tpl, fx.mem);
    let lp = "uuid, text, bigint, text, bigint";
    let lb = format!("'{mi}','{ps}',{LIM},'{ifs}'");
    let (ls1, ls2, ls3) = (
        format!("{lp}, text, text"),
        format!("{lp}, text, uuid, text"),
        format!("{lp}, uuid"),
    );
    let lf = if is_can {
        (
            pr(&ls1, NODELESS_CANARY_FIRST),
            ex(format!("{lb},1,'{u}','{h}'")),
        )
    } else {
        (pr(lp, NODELESS_ROLLING_FIRST), ex(format!("{lb},32")))
    };
    let la = if is_can {
        (
            pr(&ls2, NODELESS_CANARY_AFTER),
            ex(format!("{lb},1,'{u}','{mc}','{h}'")),
        )
    } else {
        (
            pr(&ls3, NODELESS_ROLLING_AFTER),
            ex(format!("{lb},32,'{mc}'")),
        )
    };
    let tr = "template_release";
    [
        ("tpl first", pf.clone(), ef(ti.0, tr, tk, tk)),
        ("tpl after", pa.clone(), ea(ti.0, tr, tc, tk, tk)),
        ("sbx first", pf, ef(mi.0, "sandbox", mk, sks)),
        ("sbx after", pa, ea(mi.0, "sandbox", mc, mk, sks)),
        ("lease first", lf.0, lf.1),
        ("lease after", la.0, la.1),
    ]
}

async fn seed_fx(pool: &PgPool, n: usize, phase: CampaignPhase) -> TestResult<Fx> {
    let (tk, mk) = (CampaignKind::Templates, CampaignKind::SandboxMemoryDrops);
    let (tr, sb) = (SubjectKind::TemplateRelease, SubjectKind::Sandbox);
    let t_id = seed_c(pool, tk, 1, phase).await?;
    let m_id = seed_c(pool, mk, 2, phase).await?;
    let dh = phase != CampaignPhase::Canary;
    let tp = seed_rows(pool, (t_id, tr), n, dh).await?;
    let mp = seed_rows(pool, (m_id, sb), n, dh).await?;
    seed_other(pool, (tk, tr), tp[0], n).await?;
    seed_other(pool, (CampaignKind::Sandboxes, sb), mp[0], n).await?;
    for bg in 0..4u8 {
        let ph = [CampaignPhase::Completed, CampaignPhase::Aborted][usize::from(bg % 2)];
        let c = seed_c(pool, mk, 100 + bg, ph).await?;
        seed_rows(pool, (c, sb), ITEMS, true).await?;
        let tc = seed_c(pool, tk, 120 + bg, ph).await?;
        seed_rows(pool, (tc, tr), ITEMS, true).await?;
    }
    let (tpl, mem) = ((t_id, tp[tp.len() - 3]), (m_id, mp[mp.len() - 3]));
    Ok(Fx { tpl, mem })
}

async fn seed_rows(
    p: &PgPool,
    (c, sk): (CampaignId, SubjectKind),
    n: usize,
    dh: bool,
) -> TestResult<Vec<Uuid>> {
    let (hn, hist) = ((n * 3) / 4, if dh { "done" } else { "skipped" });
    let mut ids: Vec<Uuid> = (0..n).map(|_| Uuid::now_v7()).collect();
    ids.sort_unstable();
    let ph: Vec<&str> = (0..n)
        .map(|i| if i < hn { hist } else { "pending" })
        .collect();
    let q = sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts, last_error)
         SELECT $1, $2, u.id, u.p, CASE WHEN u.p = 'pending' THEN 0 ELSE 1 END,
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
    sh: Uuid,
    n: usize,
) -> TestResult<()> {
    let other = seed_c(p, k, 25, CampaignPhase::Rolling).await?;
    let mut ids: Vec<Uuid> = std::iter::once(sh)
        .chain((1..n).map(|_| Uuid::now_v7()))
        .collect();
    ids.sort_unstable();
    let toks: Vec<Uuid> = (0..ids.len()).map(|_| Uuid::now_v7()).collect();
    let q = sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts, lease_token, lease_expires_at)
         SELECT $1, $2, u.id, 'in_flight', 1, u.tok, clock_timestamp() + interval '10 minutes'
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
