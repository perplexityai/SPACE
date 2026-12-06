//! Each retire write ends the active execution only while its guard still
//! matches, and a claim goes live only after the retire that precedes it.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{
    ExecutionFence, abandon_unmaterialized_create_claim, finish_active, finish_fenced,
    finish_generation, finish_generation_attempt, finish_generation_attempt_and_pod_uid,
    finish_generation_pod_uid, finish_missing_pod_generation_pod_uid,
};
use crate::k8s_executions::claim;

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

#[derive(Debug, Clone)]
struct Seed {
    generation: i64,
    state: &'static str,
    active: bool,
    pod_uid: Option<&'static str>,
    pod_ip: Option<&'static str>,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
    route_activation_id: Option<SandboxActivationAttemptId>,
}

impl Seed {
    fn active(generation: i64, state: &'static str) -> Self {
        Self {
            generation,
            state,
            active: true,
            pod_uid: None,
            pod_ip: None,
            activation_attempt_id: None,
            route_activation_id: None,
        }
    }
}

/// A sandbox holding the single execution `seed` describes.
async fn insert_with_execution(pool: &PgPool, seed: &Seed) -> TestResult<SandboxId> {
    let sandbox_id = insert_sandbox(pool).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active,
             pod_uid, pod_ip, activation_attempt_id, route_activation_id)
         VALUES ($1, $2, $3, 'space-sandboxes', $4, $5, $6, $7::INET, $8, $9)"
    ))
    .bind(sandbox_id)
    .bind(seed.generation)
    .bind(format!(
        "pod-{}-g{}",
        sandbox_id.as_uuid().simple(),
        seed.generation
    ))
    .bind(seed.state)
    .bind(seed.active)
    .bind(seed.pod_uid)
    .bind(seed.pod_ip)
    .bind(seed.activation_attempt_id)
    .bind(seed.route_activation_id)
    .execute(pool)
    .await?;
    Ok(sandbox_id)
}

/// Every execution row of the sandbox, oldest generation first: generation,
/// state, active, pod IP and whether it is terminated.
type Row = (i64, String, bool, Option<String>, bool);

async fn rows(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Vec<Row>> {
    Ok(sqlx::query_as::<_, Row>(sql!(
        "SELECT generation, state, active, host(pod_ip), terminated_at IS NOT NULL
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1
          ORDER BY generation"
    ))
    .bind(sandbox_id)
    .fetch_all(pool)
    .await?)
}

fn retired(generation: i64, state: &str) -> Vec<Row> {
    vec![(generation, state.to_string(), false, None, true)]
}

#[tokio::test(flavor = "current_thread")]
async fn finish_active_retires_only_an_active_execution() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let running = Seed {
        pod_ip: Some("10.0.0.5"),
        ..Seed::active(3, "running")
    };

    let inactive = insert_with_execution(
        pool,
        &Seed {
            active: false,
            ..running.clone()
        },
    )
    .await?;
    let before = rows(pool, inactive).await?;
    assert!(!finish_active(pool, inactive, "stopped").await?);
    assert_eq!(rows(pool, inactive).await?, before);

    let sandbox = insert_with_execution(pool, &running).await?;
    assert!(finish_active(pool, sandbox, "stopped").await?);
    assert_eq!(rows(pool, sandbox).await?, retired(3, "stopped"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finish_fenced_spares_an_execution_that_differs_in_any_fenced_field() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let attempt = SandboxActivationAttemptId::new();
    let route = SandboxActivationAttemptId::new();
    let seed = Seed {
        // A blank UID reads as `NULL`.
        pod_uid: Some(" "),
        pod_ip: Some("10.0.0.5"),
        activation_attempt_id: Some(attempt),
        route_activation_id: Some(route),
        ..Seed::active(2, "running")
    };
    let observed = ExecutionFence {
        generation: Some(2),
        activation_attempt_id: Some(attempt),
        pod_uid: None,
        route_activation_id: Some(route),
    };

    let sandbox = insert_with_execution(pool, &seed).await?;
    let before = rows(pool, sandbox).await?;
    let other = SandboxActivationAttemptId::new();
    for fence in [
        ExecutionFence {
            generation: Some(1),
            ..observed
        },
        ExecutionFence {
            generation: None,
            ..observed
        },
        ExecutionFence {
            activation_attempt_id: Some(other),
            ..observed
        },
        ExecutionFence {
            activation_attempt_id: None,
            ..observed
        },
        ExecutionFence {
            pod_uid: Some("uid-successor"),
            ..observed
        },
        ExecutionFence {
            route_activation_id: None,
            ..observed
        },
    ] {
        assert!(
            !finish_fenced(pool, sandbox, fence, "stopped").await?,
            "{fence:?}"
        );
        assert_eq!(rows(pool, sandbox).await?, before, "{fence:?}");
    }

    // A retired execution that matches every field is left as it is.
    let inactive = insert_with_execution(
        pool,
        &Seed {
            active: false,
            ..seed.clone()
        },
    )
    .await?;
    let inactive_before = rows(pool, inactive).await?;
    assert!(!finish_fenced(pool, inactive, observed, "stopped").await?);
    assert_eq!(rows(pool, inactive).await?, inactive_before);

    assert!(finish_fenced(pool, sandbox, observed, "stopped").await?);
    assert_eq!(rows(pool, sandbox).await?, retired(2, "stopped"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finish_generation_spares_another_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_with_execution(pool, &Seed::active(2, "running")).await?;
    let before = rows(pool, sandbox).await?;

    assert!(!finish_generation(pool, sandbox, 1, "replaced").await?);
    assert_eq!(rows(pool, sandbox).await?, before);

    // A retired execution at that generation is left as it is.
    let inactive = insert_with_execution(
        pool,
        &Seed {
            active: false,
            ..Seed::active(2, "running")
        },
    )
    .await?;
    let inactive_before = rows(pool, inactive).await?;
    assert!(!finish_generation(pool, inactive, 2, "replaced").await?);
    assert_eq!(rows(pool, inactive).await?, inactive_before);

    assert!(finish_generation(pool, sandbox, 2, "replaced").await?);
    assert_eq!(rows(pool, sandbox).await?, retired(2, "replaced"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finish_generation_attempt_spares_an_execution_another_attempt_holds() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let attempt = SandboxActivationAttemptId::new();
    let other = SandboxActivationAttemptId::new();

    // An execution holding no attempt matches none.
    let unheld = insert_with_execution(pool, &Seed::active(2, "creating")).await?;
    let before = rows(pool, unheld).await?;
    assert!(!finish_generation_attempt(pool, unheld, 2, attempt, "failed").await?);
    assert_eq!(rows(pool, unheld).await?, before);

    let sandbox = insert_with_execution(
        pool,
        &Seed {
            activation_attempt_id: Some(attempt),
            ..Seed::active(2, "creating")
        },
    )
    .await?;
    let before = rows(pool, sandbox).await?;
    assert!(!finish_generation_attempt(pool, sandbox, 2, other, "failed").await?);
    assert!(!finish_generation_attempt(pool, sandbox, 1, attempt, "failed").await?);
    assert_eq!(rows(pool, sandbox).await?, before);

    // A retired execution the attempt still holds is left as it is.
    let inactive = insert_with_execution(
        pool,
        &Seed {
            active: false,
            activation_attempt_id: Some(attempt),
            ..Seed::active(2, "creating")
        },
    )
    .await?;
    let inactive_before = rows(pool, inactive).await?;
    assert!(!finish_generation_attempt(pool, inactive, 2, attempt, "failed").await?);
    assert_eq!(rows(pool, inactive).await?, inactive_before);

    assert!(finish_generation_attempt(pool, sandbox, 2, attempt, "failed").await?);
    assert_eq!(rows(pool, sandbox).await?, retired(2, "failed"));
    macro_rules! step { [$($t:tt)*] => {{ let r: TestResult = async { $($t)* }.await; r }}; }
    step![macro_rules! ok { [$($e:expr);+ $(;)?] => { $(assert!($e);)+ }; } let Some(db) = try_pg_test_db().await? else { return Ok(()); }; use crate::k8s_executions::{activation_fence::give_up_attempt, materialize as mat, pod_placement::claim_pod_materialization as cm}; use mat::record_node_name_if_generation_compatible_pod_uid as rc_fn; let (p, oth, att, uq) = (&db.pool, SandboxActivationAttemptId::new(), SandboxActivationAttemptId::new(), sql!("SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = $2")); let (uts, ins_a) = (|s: SandboxId, g: i64| sqlx::query_scalar::<_, time::OffsetDateTime>(uq).bind(s).bind(g).fetch_one(p), |g, st, u, ip, a| { let mut sd = Seed::active(g, st); (sd.pod_uid, sd.pod_ip, sd.activation_attempt_id) = (u, ip, a); async move { insert_with_execution(p, &sd).await } }); let (ins, fin, fin_un) = (|g, st, u, ip| ins_a(g, st, u, ip, Some(att)), |s, g, a, u, t| finish_generation_attempt_and_pod_uid(p, s, g, a, u, t, "failed"), |s, g, t| super::finish_unrecorded_generation_attempt(p, s, g, att, t, "failed")); let rep = ins(2, "running", Some("u-s"), Some("10.0.0.9")).await?; let b0 = rows(p, rep).await?; ok![!fin(rep, 2, att, "o", None).await?; !fin(rep, 2, att, " ", None).await?; !fin(rep, 2, oth, "u-s", None).await?; !fin(rep, 1, att, "u-s", None).await?; rows(p, rep).await? == b0; fin(rep, 2, att, "u-s", None).await?; rows(p, rep).await? == retired(2, "failed")]; for u0 in [None, Some(" ")] { let s = ins(3, "creating", u0, None).await?; let (sb, ts, mut tx) = (rows(p, s).await?, uts(s, 3).await?, p.begin().await?); ok![!fin(s, 3, att, " ", None).await?; !fin(s, 3, att, "u-c", None).await?; rows(p, s).await? == sb]; let pts = rc_fn(&mut *tx, s, 3, Some("u-c"), Some(ts), "n-a").await?.unwrap(); tx.commit().await?; ok![pts > ts; !fin(s, 3, att, "u-other", Some(pts)).await?; fin(s, 3, att, "u-c", Some(ts)).await?; rows(p, s).await? == retired(3, "failed")]; } for (u0, st) in [(Some("u-1"), "created"), (None, "creating")] { let rm = ins(4, st, u0, None).await?; let (pre, mut tx) = (uts(rm, 4).await?, p.begin().await?); ok![if u0.is_some() { claim::reset_to_creating(&mut *tx, rm, 4, Some(att)).await? } else { cm(&mut *tx, rm, 4, Some(att)).await? }]; tx.commit().await?; let (post, rmb) = (uts(rm, 4).await?, rows(p, rm).await?); ok![post > pre; !fin(rm, 4, att, "u-1", None).await?; !fin(rm, 4, att, "u-1", Some(pre)).await?; rows(p, rm).await? == rmb; fin(rm, 4, att, "u-2", Some(post)).await?; rows(p, rm).await? == retired(4, "failed")]; } let (ru, rip) = (ins(5, "created", Some("u5"), None).await?, ins(5, "recovering", None, None).await?); let (ruts, rub, ip9, ip10, pre_ts) = (uts(ru, 5).await?, rows(p, ru).await?, "10.0.0.9", "10.0.0.10", uts(rip, 5).await?); ok![!fin_un(ru, 5, ruts).await?; rows(p, ru).await? == rub; mat::record_pod_metadata(p, rip, 5, None, Some(ip9)).await?]; let (ipts, ipb, fg5) = (uts(rip, 5).await?, rows(p, rip).await?, |ip, t| finish_generation_pod_uid(p, rip, 5, None, ip, Some(t), "forgotten")); ok![ipts > pre_ts; !fin_un(rip, 5, ipts).await?; !fin(rip, 5, att, "u-u", Some(ipts)).await?; !fg5(Some(ip9), ipts).await?; rows(p, rip).await? == ipb; give_up_attempt(p, rip, 5, att).await? == 1]; let rts = uts(rip, 5).await?; assert!(mat::record_pod_metadata(p, rip, 5, None, Some(ip10)).await?); let (cts, rrows) = (uts(rip, 5).await?, rows(p, rip).await?); ok![cts > rts; rts > ipts; !fg5(None, pre_ts).await?; !fg5(Some(ip9), ipts).await?; !fg5(Some(ip9), rts).await?; !fg5(Some(ip10), cts).await?; rows(p, rip).await? == rrows]; let (un, gu) = (ins(5, "creating", None, None).await?, ins(5, "creating", None, None).await?); let (ts, gb, mono, mut tx) = (uts(un, 5).await?, rows(p, gu).await?, ins(6, "creating", None, None).await?, p.begin().await?); ok![!fin(un, 5, att, "\u{00a0}", Some(ts)).await?; !fin_un(un, 5, ts - time::Duration::MICROSECOND).await?; give_up_attempt(p, gu, 5, att).await? == 1; !fin_un(gu, 5, uts(gu, 5).await?).await?; rows(p, gu).await? == gb; fin_un(un, 5, ts).await?; rows(p, un).await? == retired(5, "failed"); cm(&mut *tx, mono, 6, Some(att)).await?]; let cts: time::OffsetDateTime = sqlx::query_scalar(uq).bind(mono).bind(6_i64).fetch_one(&mut *tx).await?; assert!(super::finish_unrecorded_generation_attempt(&mut *tx, mono, 6, att, cts, "failed").await?); tx.commit().await?; let (ttl, us, us_d, ip5, ins_u) = (std::time::Duration::from_secs(300), Some("u-s"), time::Duration::MICROSECOND, Some("10.0.0.5"), |g, st, u, ip| ins_a(g, st, u, ip, None)); let (f_miss, f_uid, s) = (|s, g, u, t| finish_missing_pod_generation_pod_uid(p, s, g, u, None, t, ttl, "forgotten"), |s, g, u, ip, t| finish_generation_pod_uid(p, s, g, u, ip, t, "forgotten"), ins_u(2, "running", us, ip5).await?); let (b0, rts) = (rows(p, s).await?, uts(s, 2).await?); ok![uts(mono, 6).await? > cts; !f_miss(s, 2, Some("o"), None).await?; !f_miss(s, 2, None, None).await?; !f_miss(s, 2, Some(" "), None).await?; !f_miss(s, 1, us, None).await?; !f_uid(s, 2, Some("o"), ip5, Some(rts)).await?; !f_uid(s, 2, None, ip5, Some(rts)).await?; !f_uid(s, 2, us, None, Some(rts)).await?; !f_uid(s, 2, us, Some("10.0.0.6"), Some(rts)).await?; !f_miss(s, 2, us, Some(rts - us_d)).await?; !f_uid(s, 2, us, ip5, Some(rts - us_d)).await?; rows(p, s).await? == b0; f_miss(s, 2, us, Some(rts)).await?; rows(p, s).await? == retired(2, "forgotten")]; let (bl, cr, rc, age) = (ins_u(3, "created", Some(" "), None).await?, ins_u(4, "creating", None, None).await?, ins_u(5, "recovering", None, None).await?, sql!("UPDATE sandbox_k8s_executions SET updated_at = NOW() - INTERVAL '301s' WHERE sandbox_id = $1 AND generation = $2 AND active")); ok![!f_miss(bl, 3, Some("uid-1"), None).await?; f_miss(bl, 3, Some(" "), None).await?; rows(p, bl).await? == retired(3, "forgotten"); !f_miss(cr, 4, None, None).await?]; for (id, g) in [(cr, 4_i64), (rc, 5_i64)] { sqlx::query(age).bind(id).bind(g).execute(p).await?; } let rcb = rows(p, rc).await?; ok![f_miss(cr, 4, None, None).await?; rows(p, cr).await? == retired(4, "forgotten"); !f_miss(rc, 5, None, None).await?; rows(p, rc).await? == rcb]; for (i, st) in ["creating", "recovering", "created", "running"].into_iter().enumerate() { let (g, e) = (6 + i as i64, ins_u(6 + i as i64, st, None, None).await?); let t = uts(e, g).await?; ok![!f_uid(e, g, None, None, None).await?; !f_uid(e, g, None, None, Some(t - us_d)).await?; f_uid(e, g, None, None, Some(t)).await?; rows(p, e).await? == retired(g, "forgotten")]; } for (g, st, u) in [(10, "suspended", None), (11, "recovery_failed", us), (12, "recovering", us)] { let h = ins_u(g, st, u, None).await?; let t = u.is_none().then_some(uts(h, g).await?); ok![!f_miss(h, g, u, None).await?; f_uid(h, g, u, None, t).await?; rows(p, h).await? == retired(g, "forgotten")]; } let rl = ins_u(13, "recovering", Some("u-r"), None).await?; let rl_ts = uts(rl, 13).await?; sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_ip = '10.0.0.77'::INET WHERE sandbox_id = $1 AND generation = 13")).bind(rl).execute(p).await?; ok![!f_uid(rl, 13, Some("u-r"), None, Some(rl_ts)).await?; f_uid(rl, 13, Some("u-r"), Some("10.0.0.77"), Some(rl_ts)).await?; rows(p, rl).await? == retired(13, "forgotten")]; Ok(())]?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn abandoning_a_create_claim_spares_a_materialized_or_reowned_execution() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let attempt = SandboxActivationAttemptId::new();
    let claim = Seed {
        activation_attempt_id: Some(attempt),
        ..Seed::active(2, "creating")
    };

    for (seed, generation, activation_attempt_id) in [
        (
            Seed {
                pod_uid: Some("uid-2"),
                ..claim.clone()
            },
            2,
            Some(attempt),
        ),
        (
            Seed {
                pod_ip: Some("10.0.0.5"),
                ..claim.clone()
            },
            2,
            Some(attempt),
        ),
        (
            Seed {
                state: "created",
                ..claim.clone()
            },
            2,
            Some(attempt),
        ),
        (claim.clone(), 2, Some(SandboxActivationAttemptId::new())),
        (claim.clone(), 2, None),
        (claim.clone(), 1, Some(attempt)),
        (
            Seed {
                active: false,
                ..claim.clone()
            },
            2,
            Some(attempt),
        ),
    ] {
        let sandbox = insert_with_execution(pool, &seed).await?;
        let before = rows(pool, sandbox).await?;
        assert!(
            !abandon_unmaterialized_create_claim(pool, sandbox, generation, activation_attempt_id)
                .await?,
            "{seed:?} at {generation} under {activation_attempt_id:?}"
        );
        assert_eq!(rows(pool, sandbox).await?, before, "{seed:?}");
    }

    let sandbox = insert_with_execution(pool, &claim).await?;
    assert!(abandon_unmaterialized_create_claim(pool, sandbox, 2, Some(attempt)).await?);
    assert!(!abandon_unmaterialized_create_claim(pool, sandbox, 2, Some(attempt)).await?);
    assert_eq!(rows(pool, sandbox).await?, retired(2, "replaced"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_replacement_claim_goes_live_only_after_the_retire_before_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_with_execution(pool, &Seed::active(1, "running")).await?;

    // A retire that loses leaves the old execution live, and the
    // `(sandbox_id) WHERE active` unique index refuses the claim after it.
    let mut tx = pool.begin().await?;
    assert!(!finish_generation(&mut *tx, sandbox, 7, "replaced").await?);
    let generation = claim::mint_generation(&mut *tx, sandbox).await?;
    assert_eq!(
        claim::insert_creating_claim(&mut *tx, sandbox, generation, "pod-g2", "space-sandboxes")
            .await?,
        None
    );
    tx.rollback().await?;

    let mut tx = pool.begin().await?;
    assert!(finish_generation(&mut *tx, sandbox, 1, "replaced").await?);
    let generation = claim::mint_generation(&mut *tx, sandbox).await?;
    let claimed =
        claim::insert_creating_claim(&mut *tx, sandbox, generation, "pod-g2", "space-sandboxes")
            .await?;
    assert_eq!(claimed.map(|record| record.generation), Some(2));
    tx.commit().await?;
    assert_eq!(
        rows(pool, sandbox).await?,
        vec![
            (1, "replaced".to_string(), false, None, true),
            (2, "creating".to_string(), true, None, false),
        ]
    );
    Ok(())
}
