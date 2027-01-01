//! Differential coverage for [`sandbox_population`]: the five-cohort
//! `UNION ALL` statement must produce the same grouped counts as the
//! unpartitioned single-lateral formulation across every stored lifecycle,
//! substrate, and restore/repair boundary.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor, Tx};
use pplx_space_sandbox_portability::{
    failed_repair_revert_eligibility, no_newer_full_snapshot,
    restore_retry_source_snapshot_is_current, snapshot_is_current_local_artifact,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::types::Json;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{SandboxPopulationRow, sandbox_population};
use crate::StoredSandboxLifecycle;

const FIXTURE_NOW: OffsetDateTime = match OffsetDateTime::from_unix_timestamp(1_700_000_000) {
    Ok(ts) => ts,
    Err(_) => panic!("valid unix timestamp"),
};

/// Unpartitioned single-lateral formulation kept as an independent differential
/// oracle for [`sandbox_population`].
static REFERENCE_SANDBOX_POPULATION_QUERY: LazyLock<String> = LazyLock::new(|| {
    let marked = snapshot_is_current_local_artifact("sb", "sn");
    let retry_source = restore_retry_source_snapshot_is_current("sb", "sn");
    let newest_full = no_newer_full_snapshot("sb", "sn");
    let repair = failed_repair_revert_eligibility("sb");
    let (repairable, stale_marker) = (repair.eligible, repair.clear_marker);
    sql!(format!(
        "SELECT binding.metadata ->> 'environment' AS environment_ref, binding.recorded, sb.lifecycle,
                CASE WHEN sb.lifecycle = 'deleting' THEN FALSE
                     WHEN sb.lifecycle = 'failed'
                         THEN sos.sandbox_id IS NOT NULL
                              OR (sb.managed_by = $2 AND (live.execution OR {repairable}))
                     ELSE TRUE END AS runnable,
                (binding.metadata IS NOT NULL
                 AND (jsonb_typeof(binding.metadata) <> 'object'
                      OR (binding.metadata ? 'environment'
                          AND jsonb_typeof(binding.metadata -> 'environment') NOT IN ('string', 'null'))))
                    AS malformed,
                COUNT(*) AS sandboxes
         FROM sandboxes sb
         LEFT JOIN sandbox_observed_states sos ON sos.sandbox_id = sb.id
                AND (sb.lifecycle NOT IN ('suspended', 'restoring', 'failed')
                     OR (sb.lifecycle = 'failed'
                         AND (sos.status IS DISTINCT FROM 'failed'
                              OR sos.pid IS NOT NULL OR sb.active_node_id IS NOT NULL)))
         CROSS JOIN LATERAL (
             SELECT EXISTS (SELECT 1 FROM sandbox_k8s_executions e
                             WHERE e.sandbox_id = sb.id AND (e.active OR e.pod_ip IS NOT NULL)) AS execution
         ) live
         LEFT JOIN LATERAL (
             SELECT sn.id, sn.execution_metadata FROM snapshots sn
             WHERE sn.sandbox_id = sb.id AND sn.type = 'full'
               AND ((sb.lifecycle IN ('suspended', 'restoring')
                     AND ((sb.managed_by = $1 AND (sb.lifecycle = 'suspended' OR {retry_source}))
                          OR (sb.managed_by = $2 AND sn.state = 'ready'
                              AND EXISTS (SELECT 1 FROM snapshot_storage_locations ssl
                                          WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL)
                              AND ((sb.evacuation_restore_target IS NOT NULL
                                    AND ({marked} OR (sb.current_local_artifact_id IS NULL AND {newest_full})))
                                   OR (sb.evacuation_restore_target IS NULL AND sb.lifecycle = 'suspended'
                                       AND ({marked} OR (sb.current_local_artifact_id IS NULL
                                            AND (sb.placement_changed_at IS NULL
                                                 OR sn.timestamp >= sb.placement_changed_at))))
                                   OR (sb.evacuation_restore_target IS NULL AND sb.lifecycle = 'restoring'
                                       AND {retry_source})))))
                    OR (sb.lifecycle = 'failed' AND sb.managed_by = $2
                        AND sos.sandbox_id IS NULL AND NOT live.execution AND {repairable}
                        AND sn.state = 'ready'
                        AND EXISTS (SELECT 1 FROM snapshot_storage_locations ssl
                                    WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL)
                        AND ({marked} OR sb.current_local_artifact_id IS NULL OR {stale_marker})))
             ORDER BY sn.timestamp DESC, sn.id DESC LIMIT 1
         ) current_snapshot ON TRUE
         CROSS JOIN LATERAL (
             SELECT CASE WHEN current_snapshot.id IS NOT NULL THEN current_snapshot.execution_metadata
                         ELSE sos.execution_metadata END AS metadata,
                    (current_snapshot.id IS NOT NULL OR sos.sandbox_id IS NOT NULL) AS recorded
         ) binding
         WHERE sb.lifecycle <> 'deleted'
         GROUP BY 1, 2, 3, 4, 5"
    ))
});

const fn d(s: u64) -> Duration {
    Duration::from_secs(s)
}
#[derive(Clone, Copy, Default)]
enum Marker {
    #[default]
    None,
    Snap(usize),
    Stale,
}
type Obs = (Option<&'static str>, Option<i32>, Option<Value>);
type ExecSeed = (i64, bool, Option<&'static str>);
#[derive(Clone)]
struct Snap(&'static str, Duration, Option<Value>);

fn env_meta(env: &str) -> Option<Value> {
    Some(json!({ "environment": env }))
}
fn obs_env(status: Option<&'static str>, env: &str) -> Obs {
    (status, None, env_meta(env))
}
fn sn(spec: &'static str, age: Duration, env: &str) -> Snap {
    Snap(spec, age, env_meta(env))
}
fn sn_v(spec: &'static str, age: Duration, v: Value) -> Snap {
    Snap(spec, age, Some(v))
}
fn rs(age: Duration, env: &str) -> Snap {
    sn("full/ready/suspend/live", age, env)
}

struct Case<'a> {
    substrate: SubstrateKind,
    lifecycle: &'a str,
    on_node: bool,
    evac: Option<&'a str>,
    placed: Option<Duration>,
    last_cmd: Option<Duration>,
    obs: Option<Obs>,
    execs: &'a [ExecSeed],
    snaps: Vec<Snap>,
    marker: Marker,
    ties: &'a [(usize, usize)],
    expect: Option<SandboxPopulationRow>,
}

fn mk_row(
    lc: &str,
    env: Option<&str>,
    recorded: bool,
    runnable: bool,
    malformed: bool,
) -> SandboxPopulationRow {
    SandboxPopulationRow {
        environment_ref: env.map(str::to_owned),
        recorded,
        lifecycle: lc.to_owned(),
        runnable,
        malformed,
        sandboxes: 1,
    }
}

macro_rules! case {
    ($sub:expr, $lc:expr $(; $k:ident $(: $v:expr)?)*) => {{
        #[allow(unused_mut, reason = "only a `kubernetes` build changes the binding")]
        let mut c = Case {
            substrate: $sub, lifecycle: $lc, on_node: false, evac: None, placed: None,
            last_cmd: None, obs: None, execs: &[], snaps: Vec::new(),
            marker: Marker::None, ties: &[], expect: None,
        };
        $(case!(@set c, $k $(: $v)?);)*
        c
    }};
    (@set $c:ident, on_node) => { $c.on_node = true; };
    (@set $c:ident, evac: $v:expr) => { $c.evac = Some($v); };
    (@set $c:ident, placed: $v:expr) => { $c.placed = Some($v); };
    (@set $c:ident, last_cmd: $v:expr) => { $c.last_cmd = Some($v); };
    (@set $c:ident, obs: $v:expr) => { $c.obs = Some($v); };
    (@set $c:ident, execs: $v:expr) => { $c.execs = $v; };
    (@set $c:ident, snaps: $v:expr) => { $c.snaps = Vec::from($v); };
    (@set $c:ident, mark: $v:expr) => { $c.marker = $v; };
    (@set $c:ident, ties: $v:expr) => { $c.ties = $v; };
    (@set $c:ident, exp: $v:expr) => { $c.expect = Some(mk_row($c.lifecycle, Some($v), true, true, false)); };
    (@set $c:ident, unrec: $v:expr) => { $c.expect = Some(mk_row($c.lifecycle, None, false, $v, false)); };
    (@set $c:ident, row: $v:expr) => {{ let (e, r, rn, m) = $v; $c.expect = Some(mk_row($c.lifecycle, e, r, rn, m)); }};
}

async fn seed_cases(tx: &mut Tx<'_>, node: NodeId, cases: &[Case<'_>]) -> TestResult {
    let (mut sbs, mut obs, mut exs, mut sns) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for c in cases {
        let id = Uuid::now_v7();
        let mut parsed: Vec<_> = c
            .snaps
            .iter()
            .map(|Snap(spec, age, meta)| {
                let [kd, st, orig, lo] = spec.split('/').collect::<Vec<_>>()[..] else {
                    panic!("invalid snap spec: {spec}");
                };
                let origin = (orig != "-").then_some(orig);
                let lid = origin.filter(|v| *v != "fork").map(|_| Uuid::now_v7());
                let ts = (FIXTURE_NOW - *age).unix_timestamp();
                (Uuid::now_v7(), lid, kd, st, origin, lo, ts, meta)
            })
            .collect();
        for &(src, dst) in c.ties {
            assert!(parsed[dst].0 > parsed[src].0);
            parsed[dst].6 = parsed[src].6;
        }
        let mark = match c.marker {
            Marker::None => None,
            Marker::Snap(idx) => Some(parsed[idx].1.expect("tagged snapshot")),
            Marker::Stale => Some(Uuid::now_v7()),
        };
        sbs.push(json!({
            "id": id, "lc": c.lifecycle, "on": c.on_node,
            "k8s": c.substrate == SubstrateKind::Kubernetes, "ev": c.evac, "mk": mark,
            "pl": c.placed.map(|a| (FIXTURE_NOW - a).unix_timestamp()),
            "cm": c.last_cmd.map(|a| (FIXTURE_NOW - a).unix_timestamp()),
        }));
        if let Some((st, pid, ref mt)) = c.obs {
            obs.push(json!({ "sb": id, "st": st, "pid": pid, "has_mt": mt.is_some(), "mt": mt }));
        }
        for &(gn, ac, ip) in c.execs {
            exs.push(json!({ "sb": id, "gn": gn, "ac": ac, "ip": ip }));
        }
        for (sid, lid, kd, st, orig, lo, ts, mt) in parsed {
            sns.push(json!({
                "id": sid, "sb": id, "kd": kd, "st": st, "orig": orig, "lid": lid,
                "ts": ts, "has_mt": mt.is_some(), "mt": mt, "lo": lo,
            }));
        }
    }
    let payload = Json(json!({ "sbs": sbs, "obs": obs, "exs": exs, "sns": sns }));
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by, active_node_id,
             evacuation_restore_target, current_local_artifact_id, current_local_artifact_kind,
             current_local_artifact_origin, created_at, updated_at, lifecycle_changed_at,
             placement_changed_at, last_command_at, network_policy_generation
         )
         SELECT (e ->> 'id')::uuid, $1, $2, e ->> 'lc',
                CASE WHEN (e ->> 'on')::bool THEN 'placed' ELSE 'unplaced' END,
                CASE WHEN (e ->> 'k8s')::bool THEN $4 ELSE $3 END,
                CASE WHEN (e ->> 'on')::bool THEN $5 END,
                e ->> 'ev', (e ->> 'mk')::uuid,
                CASE WHEN e ->> 'mk' IS NOT NULL THEN 'full' END,
                CASE WHEN e ->> 'mk' IS NOT NULL THEN 'suspend' END,
                $6 - INTERVAL '3600 seconds', $6 - INTERVAL '100 seconds',
                $6 - INTERVAL '100 seconds',
                to_timestamp((e ->> 'pl')::float8), to_timestamp((e ->> 'cm')::float8), 1
           FROM jsonb_array_elements($7::jsonb -> 'sbs') AS e"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Space)
    .bind(SubstrateKind::Kubernetes)
    .bind(node)
    .bind(FIXTURE_NOW)
    .bind(&payload)
    .execute((&mut *tx).into_sqlx())
    .await?;

    sqlx::query(sql!(
        "WITH ins_obs AS (
             INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, pid, execution_metadata)
             SELECT (e ->> 'sb')::uuid, $1, e ->> 'st', (e ->> 'pid')::int4,
                    CASE WHEN (e ->> 'has_mt')::bool THEN e -> 'mt' END
               FROM jsonb_array_elements($2::jsonb -> 'obs') AS e
         ),
         ins_exs AS (
             INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, active, pod_ip)
             SELECT (e ->> 'sb')::uuid, (e ->> 'gn')::int8,
                    'pod-' || (e ->> 'sb') || '-' || (e ->> 'gn'), 'synthetic',
                    (e ->> 'ac')::bool, (e ->> 'ip')::inet
               FROM jsonb_array_elements($2::jsonb -> 'exs') AS e
         ),
         src_sn AS (
             SELECT (e ->> 'id')::uuid AS id, (e ->> 'sb')::uuid AS sb, e ->> 'kd' AS kd,
                    e ->> 'st' AS st, e ->> 'orig' AS orig, (e ->> 'lid')::uuid AS lid,
                    to_timestamp((e ->> 'ts')::float8) AS ts,
                    CASE WHEN (e ->> 'has_mt')::bool THEN e -> 'mt' END AS mt, e ->> 'lo' AS lo
               FROM jsonb_array_elements($2::jsonb -> 'sns') AS e
         ),
         ins_sn AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, artifact_origin,
                                    artifact_kind, local_artifact_id, timestamp, execution_metadata)
             SELECT id, sb, kd, st, orig, CASE WHEN orig IS NOT NULL THEN kd END, lid, ts, mt
               FROM src_sn RETURNING id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, orphaned_at)
         SELECT ins_sn.id, 's3://synthetic-bucket/' || ins_sn.id,
                CASE WHEN src_sn.lo = 'orph' THEN $3 END
           FROM ins_sn JOIN src_sn ON src_sn.id = ins_sn.id WHERE src_sn.lo <> 'none'"
    ))
    .bind(node)
    .bind(&payload)
    .bind(FIXTURE_NOW)
    .execute((&mut *tx).into_sqlx())
    .await?;
    Ok(())
}

async fn run_cases_and_verify(
    pool: &PgPool,
    node: NodeId,
    cases: Vec<Case<'_>>,
    included_envs: &str,
    excluded_envs: &str,
) -> TestResult {
    let db = Db::from(pool.clone());
    let mut tx = db.begin().await?;
    for c in &cases {
        if let Some(exp) = c.expect.as_ref().filter(|r| r.environment_ref.is_none()) {
            sqlx::query(sql!("SAVEPOINT single_case"))
                .execute((&mut tx).into_sqlx())
                .await?;
            seed_cases(&mut tx, node, std::slice::from_ref(c)).await?;
            let rows = sandbox_population(&mut tx).await?;
            assert_eq!(rows.as_slice(), std::slice::from_ref(exp));
            sqlx::query(sql!("ROLLBACK TO SAVEPOINT single_case"))
                .execute((&mut tx).into_sqlx())
                .await?;
        }
    }
    seed_cases(&mut tx, node, &cases).await?;
    tx.commit().await?;

    let ref_sql = sqlx::AssertSqlSafe(REFERENCE_SANDBOX_POPULATION_QUERY.as_str());
    let mut actual = sandbox_population(&db).await?;
    let mut expected: Vec<SandboxPopulationRow> = sqlx::query_as(ref_sql)
        .bind(SubstrateKind::Space)
        .bind(SubstrateKind::Kubernetes)
        .fetch_all(pool)
        .await?;
    let key = |r: &SandboxPopulationRow| {
        (
            r.lifecycle.clone(),
            r.environment_ref.clone(),
            (r.recorded, r.runnable, r.malformed, r.sandboxes),
        )
    };
    actual.sort_by_key(key);
    expected.sort_by_key(key);
    assert_eq!(actual, expected);

    for c in &cases {
        if let Some(exp) = c.expect.as_ref().filter(|r| r.environment_ref.is_some()) {
            assert!(actual.contains(exp), "missing expected row {exp:?}");
        }
    }
    let has_env = |e: &str| {
        actual
            .iter()
            .any(|r| r.environment_ref.as_deref() == Some(e))
    };
    for env in included_envs.split_whitespace() {
        assert!(has_env(env), "missing {env}");
    }
    for env in excluded_envs.split_whitespace() {
        assert!(!has_env(env), "unexpected {env}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn tombstones_alone_produce_no_population_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node = NodeId::new();
    insert_ready_worker_node(&db.pool, node).await?;
    // Only the census prune writes `deleted`, and it binds Direct rows, so no
    // Kubernetes row becomes a tombstone.
    let obs = (Some("running"), Some(11), env_meta("e0"));
    let cases = vec![case!(SubstrateKind::Space, "deleted"; obs: obs; snaps: [rs(d(20), "e1")])];
    run_cases_and_verify(&db.pool, node, cases, "", "e0 e1").await?;
    assert!(sandbox_population(&Db::from(db.pool)).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_population_matches_reference_across_all_cohorts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node = NodeId::new();
    let (sp, k8s) = (SubstrateKind::Space, SubstrateKind::Kubernetes);
    insert_ready_worker_node(&db.pool, node).await?;

    let mut cases = Vec::new();
    for &lc in StoredSandboxLifecycle::all() {
        for sub in [sp, k8s] {
            cases.push(case!(sub, lc.as_str()));
            cases.push(case!(sub, lc.as_str(); obs: obs_env(Some("running"), "env-obs"); snaps: [rs(d(200), "env-snap")]));
        }
    }
    cases.push(case!(k8s, "migrating_future"; obs: obs_env(Some("running"), "env-future")));
    for (lc, meta, rn, mf, ev) in [
        ("started", env_meta("env-a"), true, false, Some("env-a")),
        (
            "paused",
            Some(json!({"environment": null})),
            true,
            false,
            None,
        ),
        ("stopped", Some(json!({})), true, false, None),
        ("stopping", None, true, false, None),
        ("creating", Some(json!(null)), true, true, None),
        ("suspending", Some(json!(["bad"])), true, true, None),
        (
            "quarantined",
            Some(json!({"environment": 42})),
            true,
            true,
            Some("42"),
        ),
        ("deleting", env_meta("env-a"), false, false, Some("env-a")),
    ] {
        cases.push(case!(k8s, lc; obs: (Some("running"), None, meta); row: (ev, true, rn, mf)));
    }
    for (sub, lc, ev, pl, n) in [
        (sp, "suspended", None, d(300), 21),
        (k8s, "suspended", None, d(300), 22),
        (k8s, "restoring", None, d(50), 23),
        (k8s, "suspended", Some("started"), d(50), 24),
    ] {
        let s = n.to_string();
        for (meta, env_e, mf) in [
            (None, None, false),
            (Some(json!({"environment": null})), None, false),
            (Some(json!(["bad"])), None, true),
            (Some(json!({"environment": n})), Some(s.as_str()), true),
        ] {
            let mut c = case!(sub, lc; placed: pl; obs: obs_env(Some("running"), "obs-ign"); snaps: [Snap("full/ready/suspend/live", d(200), meta)]; row: (env_e, true, true, mf));
            c.evac = ev;
            cases.push(c);
        }
    }
    for (p_age, s_age, env) in [
        (d(60), d(300), "before-place"),
        (d(180), d(180), "at-place"),
        (d(300), d(60), "after-place"),
    ] {
        cases.push(case!(k8s, "suspended"; placed: p_age; snaps: [rs(s_age, env)]));
    }

    cases.extend([
        case!(k8s, "suspended"; obs: obs_env(Some("running"), "stale-obs");
              snaps: [sn("disk/ready/stop/live", d(50), "disk-ign"), sn("full/creating/suspend/live", d(40), "creating-ign"),
                      sn("full/ready/suspend/orph", d(30), "orphaned-ign"), sn_v("full/ready/suspend/none", d(20), json!({"environment": 43}))]; unrec: true),
        case!(k8s, "suspended"; snaps: [rs(d(200), "k8s-live-older"), sn("full/ready/suspend/orph", d(40), "k8s-orph-newer"),
                                        sn("full/ready/suspend/none", d(20), "k8s-unloc-newer")]; exp: "k8s-live-older"),
        case!(sp, "suspended"; snaps: [rs(d(120), "dir-tie-lo"), rs(d(120), "dir-tie-hi")]; ties: &[(0, 1)]),
        case!(k8s, "suspended"; snaps: [rs(d(120), "k8s-tie-lo"), rs(d(120), "k8s-tie-hi")]; ties: &[(0, 1)]),
        case!(sp, "suspended"; obs: obs_env(Some("running"), "dir-stale-obs"); snaps: [sn("disk/ready/stop/live", d(30), "dir-disk-ign")]; unrec: true),
        case!(sp, "suspended"; evac: "started"; snaps: [rs(d(300), "dir-older-ready"), sn("full/failed/suspend/none", d(20), "dir-newer-unloc")]),
        case!(k8s, "suspended"; placed: d(100); snaps: [rs(d(400), "env-marked"), rs(d(30), "env-unmarked")]; mark: Marker::Snap(0)),
        case!(k8s, "suspended"; snaps: [sn("full/ready/suspend/orph", d(300), "orph-marker")]; mark: Marker::Snap(0)),
        case!(k8s, "suspended"; evac: "started"; placed: d(60); snaps: [rs(d(300), "evac-tie-lo"), rs(d(300), "evac-tie-hi")]; ties: &[(0, 1)]),
        case!(k8s, "suspended"; evac: "started"; placed: d(60); snaps: [rs(d(300), "evac-unmk-ready"), sn("full/creating/suspend/none", d(10), "evac-uploading")]),
        case!(k8s, "suspended"; evac: "started"; placed: d(60); snaps: [rs(d(300), "evac-ready"), sn("full/creating/suspend/none", d(10), "evac-uploading")]; mark: Marker::Snap(0); exp: "evac-ready"),
        case!(k8s, "suspended"; evac: "started"; placed: d(60); snaps: [rs(d(300), "evac-marked-old"), rs(d(30), "evac-unmarked-new")]; mark: Marker::Snap(0)),
    ]);

    for (sub, pfx) in [(sp, "dir"), (k8s, "k8s")] {
        let pre_spec = if sub == sp {
            "full/failed/suspend/none"
        } else {
            "full/ready/suspend/live"
        };
        let mk_pre = |e: &str| sn(pre_spec, d(250), e);
        let [pre_e, mk_e, aft_e] = ["pre", "mk-pre", "aft-pre"].map(|s| format!("{pfx}-{s}"));
        cases.extend([
            case!(sub, "restoring"; placed: d(50); obs: obs_env(Some("running"), "obs-ign"); snaps: [mk_pre(&pre_e), rs(d(100), "at-claim"), rs(d(30), "post-claim")]; exp: &pre_e),
            case!(sub, "restoring"; placed: d(50); obs: obs_env(Some("running"), "obs-ign"); snaps: [mk_pre(&mk_e), sn("full/ready/-/live", d(120), &format!("{pfx}-unmk-pre")), rs(d(30), "post-claim")]; mark: Marker::Snap(0); exp: &mk_e),
            case!(sub, "restoring"; placed: d(50); evac: "paused"; snaps: [mk_pre(&format!("{pfx}-ev-old")), rs(d(30), &format!("{pfx}-ev-new"))]),
            case!(sub, "restoring"; placed: d(150); obs: obs_env(Some("running"), "obs-ign"); snaps: [rs(d(250), &format!("{pfx}-pre-stale"))]; unrec: true),
            case!(sub, "restoring"; placed: d(150); snaps: [rs(d(250), &format!("{pfx}-bef-pre")), rs(d(120), &aft_e)]; exp: &aft_e),
        ]);
        if sub == k8s {
            cases.push(case!(sub, "restoring"; placed: d(50); obs: obs_env(Some("running"), "obs-ign"); snaps: [rs(d(250), "superseded-ready"), sn("full/creating/suspend/none", d(120), "pre-claim-creating")]; unrec: true));
        }
        let bad = if sub == sp {
            vec![sn("disk/ready/stop/live", d(250), "dir-rest-disk-ign")]
        } else {
            vec![
                sn("disk/ready/stop/live", d(250), "k8s-rest-disk-ign"),
                sn("full/failed/suspend/live", d(250), "k8s-rest-fail-ign"),
                sn("full/ready/suspend/orph", d(250), "k8s-rest-orph-ign"),
                sn("full/ready/suspend/none", d(250), "k8s-rest-unloc-ign"),
            ]
        };
        for b in bad {
            cases.push(case!(sub, "restoring"; placed: d(50); obs: obs_env(Some("running"), "obs-ign"); snaps: [b, rs(d(20), "too-new")]));
        }
    }

    let e_ip_old: &[ExecSeed] = &[(1, false, Some("10.244.1.9")), (2, false, None)];
    let e_ip_act: &[ExecSeed] = &[(1, false, Some("10.244.1.8")), (2, true, None)];
    for (execs, snap_opt) in [
        (&[(1, true, None)][..], Some("exec-blocks")),
        (e_ip_old, Some("exec-blocks")),
        (e_ip_act, Some("exec-blocks")),
        (&[(1, false, None)], None),
    ] {
        let snaps: Vec<Snap> = snap_opt.into_iter().map(|e| rs(d(200), e)).collect();
        cases.push(case!(k8s, "failed"; obs: obs_env(Some("failed"), "stale-f"); execs: execs; snaps: snaps));
    }

    let rstop = |age: Duration, env: &str| sn("full/ready/stop/live", age, env);
    cases.extend([
        case!(k8s, "failed"; on_node; obs: obs_env(Some("failed"), "placed-failed"); execs: &[(1, true, None)]; exp: "placed-failed"),
        case!(k8s, "failed"; on_node; unrec: false),
        case!(k8s, "failed"; obs: (Some("failed"), Some(9001), env_meta("pid-failed"))),
        case!(k8s, "failed"; obs: obs_env(None, "null-status-failed"); snaps: [rs(d(200), "null-repair-ign")]; exp: "null-status-failed"),
        case!(k8s, "failed"; obs: obs_env(Some("failed"), "stale-f"); execs: &[(1, false, None)]; snaps: [rs(d(200), "repair-after-exec")]; exp: "repair-after-exec"),
        case!(k8s, "failed"; snaps: [rs(d(300), "exact-marker"), rs(d(300), "unmarked-hi"), rstop(d(300), "stop-hi")]; ties: &[(0, 1), (0, 2)]; mark: Marker::Snap(0); exp: "exact-marker"),
        case!(k8s, "failed"; snaps: [sn_v("full/ready/suspend/live", d(200), json!({"environment": 99}))]; row: (Some("99"), true, true, true)),
        case!(k8s, "failed"; placed: d(60); obs: obs_env(Some("failed"), "stale-ovr"); snaps: [rs(d(350), "stale-older"), Snap("full/ready/suspend/live", d(200), None)]; ties: &[(0, 1)]; mark: Marker::Stale; row: (None, true, true, false)),
        case!(k8s, "failed"; last_cmd: d(30); snaps: [rs(d(200), "stale-act")]),
        case!(k8s, "failed"; placed: d(60); snaps: [rs(d(200), "ready-with-upload"), sn("full/creating/suspend/none", d(20), "inflight-up")]; exp: "ready-with-upload"),
        case!(k8s, "failed"; snaps: [rstop(d(300), "tie-stop"), rs(d(300), "tie-susp")]; ties: &[(0, 1)]; unrec: false),
        case!(k8s, "failed"; snaps: [rs(d(200), "blocked-by-stop"), rstop(d(20), "stop-sup")]; mark: Marker::Snap(0)),
        case!(k8s, "failed"; snaps: [sn("full/ready/-/live", d(200), "legacy-null-orig"), sn("full/ready/suspend/orph", d(30), "f-orph-new"), sn("disk/ready/stop/live", d(25), "f-disk-new"), sn("full/failed/suspend/live", d(20), "f-state-new"), sn("full/ready/suspend/none", d(15), "f-unloc-new")]),
        case!(k8s, "failed"; snaps: [sn("full/ready/fork/live", d(200), "non-suspend")]),
        case!(sp, "failed"; obs: obs_env(Some("failed"), "dir-stale-f"); execs: &[(1, true, None)]; snaps: [rs(d(200), "dir-snap-ign")]; unrec: false),
    ]);

    let inc = "env-obs env-snap env-a env-future k8s-live-older dir-newer-unloc env-marked \
               at-place after-place dir-tie-hi k8s-tie-hi evac-tie-hi evac-ready \
               evac-marked-old dir-pre k8s-pre dir-mk-pre k8s-mk-pre dir-aft-pre k8s-aft-pre \
               dir-ev-old k8s-ev-new placed-failed pid-failed null-status-failed \
               repair-after-exec exact-marker ready-with-upload legacy-null-orig";
    let exc = "stale-obs dir-stale-obs disk-ign creating-ign orphaned-ign k8s-orph-newer \
               k8s-unloc-newer dir-disk-ign dir-older-ready env-unmarked orph-marker before-place \
               dir-tie-lo k8s-tie-lo evac-tie-lo evac-unmk-ready evac-uploading evac-unmarked-new \
               obs-ign stale-f stale-ovr dir-stale-f dir-snap-ign at-claim post-claim dir-unmk-pre \
               k8s-unmk-pre dir-pre-stale k8s-pre-stale dir-bef-pre k8s-bef-pre superseded-ready \
               pre-claim-creating dir-ev-new k8s-ev-old dir-rest-disk-ign k8s-rest-disk-ign \
               k8s-rest-fail-ign k8s-rest-orph-ign k8s-rest-unloc-ign too-new null-repair-ign \
               exec-blocks unmarked-hi stop-hi stale-older stale-act inflight-up tie-stop tie-susp \
               blocked-by-stop stop-sup f-orph-new f-disk-new f-state-new f-unloc-new non-suspend";
    run_cases_and_verify(&db.pool, node, cases, inc, exc).await
}
