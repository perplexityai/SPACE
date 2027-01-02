//! Concurrency, clock-skew, and mixed-reader agreement coverage for restore claims.
use super::{
    RestoreClaimError, SandboxId, SandboxLifecycle as Lc, SubstrateKind as Sub, Uuid,
    advance_fresh_restore_claim_cutoff as adv_cut, claim_evacuation_restore_checked as claim_e,
    claim_user_restore_checked as claim_u, complete_owned_user_restore as complete_u,
    lock_restore_claim as lock_cl, restore_revert_evidence,
    revert_restore_claim_lifecycle_preserving_window as rev_lc,
    revert_restore_claim_retiring_placement_preserving_window as rev_win, sql,
};
use crate::{direct, drain as dr, ingest as ig, pod_less_giveup as plg, quarantine as qrt};
use crate::{quarantine_publication as qp, ready_suspend_projection as pr, sweeper as sw};
use crate::{restore_dispatch_fence as rdf, restore_pin as rpin, restore_source as rs};
use pplx_space_db_test_fixtures::{self as fix, SEED_ORG_ID as ORG, SEED_USER_ID as USR};
use pplx_space_durations::PositiveDuration as PosDur;
use pplx_space_node_model::{NodeDrainMode as Dm, NodeDrainPhase as Dp};
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind};
use pplx_space_sandbox_model as sm;
use pplx_space_snapshot_model::{
    ArtifactKind as Ak, ArtifactOrigin as Ao, LocalArtifactId as LaId, SnapshotId as SnId,
};
use pplx_space_test_env::TestResult;
use rs::{RestoreSourceMode as Mode, RestoreSourcePlacement as Place};
use rs::{RestoreSourceSelection as Sel, SuspendRestoreSnapshot as SnapMode};
use {sqlx::PgExecutor as Ex, sqlx::PgPool, std::time::Duration};
#[derive(Clone, Copy)]
enum Snap<'a> {
    S(i64, f64, &'a str, Option<&'a str>),
    D(Uuid, f64, Option<&'a str>),
    N(f64, Option<&'a str>),
}
type Ts = time::OffsetDateTime;
type State = (String, Ts, Option<Uuid>, Option<Ts>, Option<String>);
type SnRes<T> = Result<T, sqlx::Error>;
async fn seed_sb(pool: &PgPool, kind: Option<u8>, disk: Option<Uuid>) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let sub = [Sub::Kubernetes, Sub::Space][usize::from(kind == Some(2))];
    let lc = ["suspended", "stopped"][usize::from(kind.is_none())];
    let tgt = (kind == Some(1))
        .then_some("started")
        .or(kind.is_none().then_some("stopped"));
    let (ak, ao) = disk.map(|_| ("disk", "stop")).unzip();
    let s = sql! { "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, template_id, network_policy_generation, evacuation_restore_target, current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin, lifecycle_changed_at, placement_changed_at) VALUES ($1, $2, $3, $4, $5, 'tmpl-rl', 1, $6, $7, $8, $9, NOW() - INTERVAL '10m', NOW() - INTERVAL '20m')" };
    let q = sqlx::query(s).bind(id).bind(USR).bind(ORG).bind(sub);
    let q = q.bind(lc).bind(tgt).bind(disk).bind(ak).bind(ao);
    Ok(q.execute(pool).await.map(|_| id)?)
}
async fn claim(pool: &PgPool, k: u8, id: SandboxId) -> Result<bool, RestoreClaimError> {
    let (tok, ls) = (Uuid::now_v7(), Some(Lc::Started));
    use direct::claim_restore_lease_checked as claim_d;
    match k {
        0 => Ok(claim_u(pool, id, 60, tok, 60, None).await?.is_some()),
        1 => Ok(claim_e(pool, id, 60, 60, ls).await?.is_some()),
        _ => Ok(claim_d(pool, id, 60, tok).await?.is_some()),
    }
}
async fn ins_snap(ex: impl Ex<'_>, id: SandboxId, sp: Snap<'_>) -> SnRes<(Uuid, Ts, Uuid)> {
    let u0 = Uuid::now_v7();
    let (art, ty, st, orig, g, secs, uri) = match sp {
        Snap::S(g, s, st, u) => (u0, "full", st, "suspend", Some(g), s, u),
        Snap::D(a, s, u) => (a, "disk", "ready", "stop", None, s, u),
        Snap::N(s, u) => (u0, "full", "ready", "snapshot", None, s, u),
    };
    let s = sql! { "WITH ins AS (INSERT INTO snapshots (id, sandbox_id, type, state, \"timestamp\", local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, generation, org_id) VALUES ($1, $2, $3, $11, clock_timestamp() + make_interval(secs => $7), $4, $3, $5, $8, $6, $9) RETURNING id, \"timestamp\", local_artifact_id), loc AS (INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) SELECT id, $10, $9 FROM ins WHERE $10::TEXT IS NOT NULL) SELECT id, \"timestamp\", local_artifact_id FROM ins" };
    let q = sqlx::query_as(s).bind(Uuid::now_v7()).bind(id);
    let q = q.bind(ty).bind(art).bind(orig).bind(g);
    let q = q.bind(secs).bind((orig == "snapshot").then_some("named"));
    q.bind(ORG).bind(uri).bind(st).fetch_one(ex).await
}
async fn ins_node(ex: impl Ex<'_>, sub: Sub) -> SnRes<pplx_space_accounts::NodeId> {
    let nid = pplx_space_accounts::NodeId::new();
    let s = sql! { "INSERT INTO nodes(id,role,managed_by)VALUES($1,'worker',$2)" };
    let q = sqlx::query(s).bind(nid).bind(sub);
    q.execute(ex).await.map(|_| nid)
}
async fn set_secs(pool: &PgPool, id: Uuid, is_snap: bool, secs: f64) -> TestResult {
    let a = sql! { "UPDATE snapshots SET \"timestamp\"=NOW()+INTERVAL '1s'*$2 WHERE id=$1" };
    let b = sql! { "UPDATE sandboxes SET placement_changed_at=NOW()+INTERVAL '1s'*$2 WHERE id=$1" };
    let q = sqlx::query(if is_snap { a } else { b }).bind(id);
    Ok(q.bind(secs).execute(pool).await.map(|_| ())?)
}
async fn row_state(ex: impl sqlx::PgExecutor<'_>, id: SandboxId) -> SnRes<State> {
    let s = sql! { "SELECT lifecycle,lifecycle_changed_at,restore_lease_token,restore_lease_expires_at,evacuation_restore_target FROM sandboxes WHERE id=$1" };
    sqlx::query_as(s).bind(id).fetch_one(ex).await
}
fn is_ahead(err: &RestoreClaimError, id: SandboxId) -> bool {
    matches!(err, RestoreClaimError::CaptureAheadOfClock { sandbox_id } if *sandbox_id == id)
}
fn mk(n: i64, g: i16, u: &str) -> Snap<'_> {
    let st = if g > 0 { "ready" } else { "failed" };
    Snap::S(n, -f64::from(g.abs() * 100), st, (g > 0).then_some(u))
}
async fn set_lc(pool: &PgPool, id: SandboxId, lc: &str) -> TestResult {
    let q1 = sql! { "UPDATE sandboxes SET lifecycle=$2 WHERE id=$1" };
    let q2 = sql! { "UPDATE sandboxes SET lifecycle_changed_at=NOW()-INTERVAL '10m' WHERE id=$1" };
    sqlx::query(q1).bind(id).bind(lc).execute(pool).await?;
    Ok(exec_sql(pool, q2, id).await?)
}
async fn pr_has(pool: &PgPool, m: Uuid, id: SandboxId) -> TestResult<bool> {
    set_lc(pool, id, "started").await?;
    let mut tx = pool.begin().await?;
    let rows = pr::lock_candidates(&mut *tx, SnId::from_uuid(m)).await?;
    Ok(rows.iter().any(|c| c.sandbox_id == id))
}
async fn exec_sql(ex: impl sqlx::PgExecutor<'_>, s: &'static str, id: SandboxId) -> SnRes<()> {
    sqlx::query(s).bind(id).execute(ex).await.map(|_| ())
}
#[tokio::test(flavor = "current_thread")]
async fn restore_claim_cutoff_and_clock_skew_guards() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let (pool, ok) = (&db.pool, "ready");
    let qb = sql! { "SELECT COUNT(*)>0 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))" };
    let qe = sql! { "UPDATE sandboxes SET restore_lease_expires_at = CASE WHEN restore_lease_token IS NULL THEN NULL ELSE NOW() - INTERVAL '1s' END, next_restore_attempt_at = NULL WHERE id = $1" };
    let q_ks = sql! { "SELECT pg_backend_pid() FROM sandboxes WHERE id=$1 FOR KEY SHARE" };
    for kind in 0..3u8 {
        let id = seed_sb(pool, Some(kind), None).await?;
        let (pre_u, post_u) = (format!("s3://t/pre-{id}"), format!("s3://t/post-{id}"));
        let mut ks = pool.begin().await?;
        let qk = sqlx::query_scalar(q_ks).bind(id);
        let pid: i32 = qk.fetch_one(&mut *ks).await?;
        let writer = async {
            let dl = tokio::time::Instant::now() + Duration::from_secs(5);
            while !sqlx::query_scalar(qb).bind(pid).fetch_one(pool).await? {
                assert!(tokio::time::Instant::now() <= dl);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
            let (_, pre_ts, _) = ins_snap(&mut *ks, id, Snap::S(5, 0.0, ok, Some(&pre_u))).await?;
            ks.commit().await?;
            TestResult::Ok(pre_ts)
        };
        let fut = async { tokio::join!(claim(pool, kind, id), writer) };
        let (won, pre_ts) = tokio::time::timeout(Duration::from_secs(10), fut).await?;
        let cutoff = row_state(pool, id).await?.1;
        assert!(won? && cutoff > pre_ts?);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let (_, post_ts, _) = ins_snap(pool, id, Snap::S(6, 0.0, ok, Some(&post_u))).await?;
        exec_sql(pool, qe, id).await?;
        let re = claim(pool, kind, id).await?;
        assert!(post_ts > cutoff && re && row_state(pool, id).await?.1 == cutoff);
        let sel = rs::select_restore_source(pool, id, Mode::Retry, Place::Any).await?;
        assert!(matches!(&sel, Sel::Selected(s) if s.storage_connection_string == pre_u));
    }
    let q_pin = sql! { "UPDATE sandboxes SET current_local_artifact_id = COALESCE((SELECT local_artifact_id FROM snapshots WHERE id = $2), $2), current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = $1" };
    for idx in 0..21u8 {
        let (case, kind) = (idx / 3, idx % 3);
        let id = seed_sb(pool, Some(kind), None).await?;
        let bu = format!("s3://t/b-{id}?region=us-east-1");
        let (base, _, _) = ins_snap(pool, id, Snap::S(4, 0.0, ok, Some(&bu))).await?;
        let mut newest = base;
        let s5 = Snap::S(5, 3600.0, ok, Some(&bu));
        match case {
            0 => _ = ins_snap(pool, id, Snap::D(Uuid::now_v7(), 3600.0, None)).await?,
            1 => set_secs(pool, id.as_uuid(), false, 3600.0).await?,
            4 => newest = ins_snap(pool, id, s5).await?.0,
            5 => {
                sqlx::query(q_pin)
                    .bind(id)
                    .bind(Uuid::now_v7())
                    .execute(pool)
                    .await?;
                ins_snap(pool, id, Snap::N(3600.0, None)).await?;
            }
            6 => {
                // Clock skew on a failed retry of the pin still blocks a
                // fresh claim even though its ready source is unchanged.
                sqlx::query(q_pin).bind(id).bind(base).execute(pool).await?;
                newest = Uuid::now_v7();
                sqlx::query(sql!(
                    "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                            artifact_kind, artifact_origin, generation, org_id)
                     SELECT $2, sandbox_id, type, 'failed', NOW() + INTERVAL '1 minute',
                            local_artifact_id, artifact_kind, artifact_origin, generation, org_id
                       FROM snapshots WHERE id = $1"
                ))
                .bind(base)
                .bind(newest)
                .execute(pool)
                .await?;
                assert!(!crate::durably_restorable(pool, id).await?);
            }
            _ => {
                sqlx::query(q_pin).bind(id).bind(base).execute(pool).await?;
                ins_snap(pool, id, Snap::N(3600.0, None)).await?;
                if case == 3 {
                    set_secs(pool, base, true, 3600.0).await?;
                }
            }
        }
        let before = row_state(pool, id).await?;
        if matches!(case, 0 | 2 | 5) {
            assert!(claim(pool, kind, id).await?);
            continue;
        }
        let mut tx = pool.begin().await?;
        let tx_err = adv_cut(&mut *tx, id).await.unwrap_err();
        assert!(is_ahead(&tx_err, id) && row_state(&mut *tx, id).await? == before);
        let db_err = DbError::from(tx_err);
        assert!(db_err.is_lock_contention() && db_err.kind() == DbErrorKind::LockNotAvailable);
        tx.rollback().await?;
        let cl_err = claim(pool, kind, id).await.unwrap_err();
        assert!(is_ahead(&cl_err, id) && row_state(pool, id).await? == before);
        if matches!(case, 1 | 6) {
            // Sample exactly at the placement or failed attempt, then one
            // database tick later. Neither boundary depends on wall time.
            let at = if case == 1 {
                "s.placement_changed_at"
            } else {
                "sn.timestamp"
            };
            let equal = super::fresh_restore_claim_blocked_by_clock("s", at);
            let later = super::fresh_restore_claim_blocked_by_clock(
                "s",
                &format!("{at} + INTERVAL '1 microsecond'"),
            );
            let check = sql!(format!(
                "SELECT {equal}, {later} FROM sandboxes s
                   JOIN snapshots sn ON sn.sandbox_id = s.id WHERE sn.id = $1"
            ));
            let blocked: (bool, bool) = sqlx::query_as(sqlx::AssertSqlSafe(check.as_str()))
                .bind(newest)
                .fetch_one(pool)
                .await?;
            assert_eq!(blocked, (true, false));
        }
        if case == 6 {
            set_secs(pool, newest, true, 0.0).await?;
            assert!(claim(pool, kind, id).await?);
            let cutoff = row_state(pool, id).await?.1;
            set_secs(pool, newest, true, 60.0).await?;
            exec_sql(pool, qe, id).await?;
            assert!(claim(pool, kind, id).await?);
            assert_eq!(row_state(pool, id).await?.1, cutoff);
            assert!(crate::durably_restorable(pool, id).await?);
        }
        if matches!(case, 1 | 4) {
            let (u, ts) = (id.as_uuid(), if case == 4 { 0.0 } else { -1800.0 });
            set_secs(pool, if case == 4 { newest } else { u }, case == 4, ts).await?;
            assert!(claim(pool, kind, id).await?);
        }
    }
    let disk_art = Uuid::now_v7();
    let sid = seed_sb(pool, None, Some(disk_art)).await?;
    let du = format!("s3://t/d-{sid}");
    ins_snap(pool, sid, Snap::D(disk_art, 0.0, Some(&du))).await?;
    ins_snap(pool, sid, Snap::N(3600.0, None)).await?;
    let cl_s = claim_e(pool, sid, 60, 60, Some(Lc::Stopped)).await?;
    let src_s = rs::stopped_evacuation_restore_source(pool, sid).await?;
    assert!(cl_s.unwrap().restore_lease_token.is_none());
    assert_eq!(src_s.unwrap().storage_connection_string, du);
    Ok(())
}
async fn run_revert_evidence_case(pool: &PgPool, idx: usize) -> TestResult {
    let (ok, bad) = ("ready", "failed");
    let q_pin = sql! { "UPDATE sandboxes SET current_local_artifact_id=$2,current_local_artifact_kind='full',current_local_artifact_origin='suspend' WHERE id=$1" };
    let q_exec = sql! { "INSERT INTO sandbox_k8s_executions(sandbox_id,generation,pod_name,pod_namespace,state,pod_ip)VALUES($1,1,'pod-'||$1::TEXT,'n','running','10.0.0.1'::inet)" };
    let q_inact = sql! { "UPDATE sandbox_k8s_executions SET active=FALSE WHERE sandbox_id=$1" };
    let q_dsn = sql! { "WITH d AS (DELETE FROM snapshot_storage_locations WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id=$1 AND generation<=$2)) DELETE FROM snapshots WHERE sandbox_id=$1 AND generation<=$2" };
    let q_art = sql! { "UPDATE snapshots SET local_artifact_id=$2 WHERE id=$1" };
    let q_ok = sql! { "WITH u AS (UPDATE snapshots SET state='ready' WHERE id=$1) INSERT INTO snapshot_storage_locations(snapshot_id,storage_connection_string,org_id) VALUES ($1,$2,$3)" };
    let q_np = sql! { "UPDATE sandboxes SET placement_changed_at=NULL WHERE id=$1" };
    let g4s = [-7i16, 9, 7, 9, 9, 0, 9, 9, 9, 7, 0, 0, 0];
    let g5s = [9i16, -7, -9, 7, 7, -8, 7, 7, 7, 9, 7, -8, -8];
    let pm = [0u8, 2, 2, 5, 19, 0, 35, 49, 67, 2, 82, 98, 116];
    let (g4, g5, post, mask) = (g4s[idx], g5s[idx], pm[idx] >> 4, pm[idx] & 7);
    let exp = (mask & 4 != 0, mask & 2 != 0, mask & 1 != 0);
    let id = seed_sb(pool, Some(0), None).await?;
    let (u4, u5) = (format!("s3://t/4-{id}"), format!("s3://t/5-{id}"));
    let (_, _, s5_art) = ins_snap(pool, id, mk(5, g5, &u5)).await?;
    if g4 != 0 {
        ins_snap(pool, id, mk(4, g4, &u4)).await?;
    }
    let tok = Uuid::now_v7();
    assert!(claim_u(pool, id, 60, tok, 60, None).await?.is_some());
    exec_sql(pool, q_exec, id).await?;
    if matches!(post, 3 | 4) {
        let qp = sqlx::query(q_pin).bind(id).bind(Uuid::now_v7());
        qp.execute(pool).await?;
    }
    if matches!(post, 1 | 2 | 4) {
        let pf = Snap::S(if post == 2 { 3 } else { 6 }, 1.0, bad, None);
        ins_snap(pool, id, pf).await?;
    } else if post == 5 {
        sqlx::query(q_dsn).bind(id).bind(5i64).execute(pool).await?;
        ins_snap(pool, id, Snap::S(5, 10.0, ok, Some(&u5))).await?;
        ins_snap(pool, id, Snap::S(4, 20.0, ok, Some(&u4))).await?;
    } else if post == 6 {
        ins_snap(pool, id, Snap::S(6, 10.0, "creating", None)).await?;
    } else if post == 7 {
        let (cid, _, _) = ins_snap(pool, id, Snap::S(5, 10.0, "creating", None)).await?;
        sqlx::query(q_art)
            .bind(cid)
            .bind(s5_art)
            .execute(pool)
            .await?;
        for (ps, want_fw) in [(None, false), (Some(-1200.0), false), (Some(5.0), true)] {
            match ps {
                Some(ps) => set_secs(pool, id.as_uuid(), false, ps).await?,
                None => exec_sql(pool, q_np, id).await?,
            }
            let mut tx_c = pool.begin().await?;
            let ev_c = restore_revert_evidence(&mut *tx_c, id, Some(tok), None).await?;
            let ret_c = qrt::rollback_restore_retirable(&mut *tx_c, id, 1).await?;
            assert!(
                !ret_c
                    && (
                        ev_c.source_proven,
                        ev_c.forfeits_window,
                        ev_c.forfeits_window_retaining_placement,
                        ev_c.retry_source_proven
                    ) == (false, want_fw, want_fw, false)
            );
        }
        ins_snap(pool, id, mk(4, 9, &u4)).await?;
        sqlx::query(q_ok)
            .bind(cid)
            .bind(&u5)
            .bind(ORG)
            .execute(pool)
            .await?;
        let mut tx_p = pool.begin().await?;
        sqlx::query(q_pin)
            .bind(id)
            .bind(s5_art)
            .execute(&mut *tx_p)
            .await?;
        let ev_p = restore_revert_evidence(&mut *tx_p, id, Some(tok), None).await?;
        assert!(
            ev_p.source_proven
                && !ev_p.forfeits_window
                && !ev_p.forfeits_window_retaining_placement
                && !ev_p.retry_source_proven
        );
        tx_p.rollback().await?;
    }
    let mut tx = pool.begin().await?;
    let ev = restore_revert_evidence(&mut *tx, id, Some(tok), None).await?;
    let ret = qrt::rollback_restore_retirable(&mut *tx, id, 1).await?;
    assert!(
        (
            ev.source_proven,
            ev.forfeits_window,
            ev.forfeits_window_retaining_placement,
            ev.retry_source_proven
        ) == (exp.0, exp.1, exp.1 || idx == 12, exp.2)
    );
    assert_eq!(ret, exp.0 || (exp.1 && exp.2));
    if idx == 6 {
        assert!(rdf::fence_unsent_user_restore(&mut *tx, id, tok, 30).await?);
        let rot = rev_lc(&mut *tx, id, true).await?;
        let rf = rdf::release_reverted_user_restore_fence(&mut *tx, id, tok, rot).await?;
        assert!(rot.is_some() && rot != Some(tok) && rf);
        tx.commit().await?;
        let (ntok, mut ttx) = (Uuid::now_v7(), pool.begin().await?);
        assert!(!complete_u(pool, id, tok).await? && !lock_cl(&mut *ttx, id, Some(tok)).await?);
        let taken = rdf::take_over_unsent_user_restore(&mut *ttx, id, 60, ntok).await?;
        assert_eq!(taken.unwrap().restore_lease_token, Some(ntok));

        // Both locks and owner completion must accept the same lifecycle
        // spellings as the claim, including mixed case with padding.
        let mut sp = sqlx::Acquire::begin(&mut *ttx).await?;
        let padded = sql!("UPDATE sandboxes SET lifecycle = ' Restoring ' WHERE id = $1");
        exec_sql(&mut *sp, padded, id).await?;
        assert!(lock_cl(&mut *sp, id, Some(ntok)).await?);
        assert!(lock_cl(&mut *sp, id, None).await?);
        assert!(complete_u(&mut *sp, id, ntok).await?);
        sp.rollback().await?;

        assert!(complete_u(&mut *ttx, id, ntok).await?);
    } else if idx == 3 {
        assert!(rdf::fence_unsent_user_restore(&mut *tx, id, tok, 30).await?);
        assert!(rdf::release_reverted_user_restore_fence(&mut *tx, id, tok, None).await?);
        rev_lc(&mut *tx, id, false).await?;
        ins_snap(&mut *tx, id, Snap::S(6, 3600.0, ok, None)).await?;
        let f = rdf::take_over_reverted_user_restore(&mut *tx, id, 60, Uuid::now_v7(), 30);
        let err = f.await.unwrap_err();
        assert!(err.is_lock_contention() && err.kind() == DbErrorKind::LockNotAvailable);
    } else if matches!(idx, 2 | 4 | 10 | 11 | 12) {
        let nid = ins_node(&mut *tx, Sub::Kubernetes).await?;
        let qa = sql! { "UPDATE sandboxes SET active_node_id=$2 WHERE id=$1" };
        let susp = sm::SandboxTransitionTargetState::Suspended;
        let want_lc = if matches!(idx, 2 | 12) {
            "suspended"
        } else {
            "restoring"
        };
        for c in [true, false] {
            let want_c_lc = if c && idx == 12 {
                "suspended"
            } else {
                "restoring"
            };
            let mut sp = sqlx::Acquire::begin(&mut *tx).await?;
            sqlx::query(qa).bind(id).bind(nid).execute(&mut *sp).await?;
            let f = qrt::converge_activation_rollback(&mut *sp, nid, id, susp, c);
            let (ok_c, st) = (f.await?, row_state(&mut *sp, id).await?);
            assert!(ok_c && st.0 == want_c_lc);
            if want_c_lc == "restoring" {
                assert!(st.2.is_none() && st.3.is_none());
            }
        }
        exec_sql(&mut *tx, q_inact, id).await?;
        if idx == 12 {
            let mut sp = sqlx::Acquire::begin(&mut *tx).await?;
            exec_sql(&mut *sp, q_np, id).await?;
            let (fid, _, _) = ins_snap(&mut *sp, id, Snap::S(5, 20.0, bad, None)).await?;
            sqlx::query(q_art)
                .bind(fid)
                .bind(s5_art)
                .execute(&mut *sp)
                .await?;
            let ev_r = restore_revert_evidence(&mut *sp, id, Some(tok), None).await?;
            assert!(
                !ev_r.source_proven
                    && !ev_r.forfeits_window
                    && !ev_r.forfeits_window_retaining_placement
                    && !ev_r.retry_source_proven
            );
            sqlx::query(q_dsn)
                .bind(id)
                .bind(4i64)
                .execute(&mut *sp)
                .await?;
            let (_, _, s4_art) = ins_snap(&mut *sp, id, mk(4, -9, &u4)).await?;
            let (f4_id, _, _) = ins_snap(&mut *sp, id, Snap::S(4, 25.0, bad, None)).await?;
            sqlx::query(q_art)
                .bind(f4_id)
                .bind(s4_art)
                .execute(&mut *sp)
                .await?;
            assert_ne!(s4_art, s5_art);
            let ev_r = restore_revert_evidence(&mut *sp, id, Some(tok), None).await?;
            assert!(
                !ev_r.source_proven
                    && !ev_r.forfeits_window
                    && !ev_r.forfeits_window_retaining_placement
                    && !ev_r.retry_source_proven
            );
            let mut sp_other = sqlx::Acquire::begin(&mut *sp).await?;
            let (r4_id, _, _) =
                ins_snap(&mut *sp_other, id, Snap::S(4, 30.0, ok, Some(&u4))).await?;
            sqlx::query(q_art)
                .bind(r4_id)
                .bind(s4_art)
                .execute(&mut *sp_other)
                .await?;
            let ev_o = restore_revert_evidence(&mut *sp_other, id, Some(tok), None).await?;
            assert!(ev_o.forfeits_window && ev_o.forfeits_window_retaining_placement);
            sp_other.rollback().await?;
            let mut sp_newer = sqlx::Acquire::begin(&mut *sp).await?;
            ins_snap(&mut *sp_newer, id, Snap::S(6, 30.0, bad, None)).await?;
            let ev_n = restore_revert_evidence(&mut *sp_newer, id, Some(tok), None).await?;
            assert!(ev_n.forfeits_window && ev_n.forfeits_window_retaining_placement);
            sp_newer.rollback().await?;
            let mut sp_q = sqlx::Acquire::begin(&mut *sp).await?;
            sqlx::query(qa)
                .bind(id)
                .bind(nid)
                .execute(&mut *sp_q)
                .await?;
            assert!(qrt::converge_activation_rollback(&mut *sp_q, nid, id, susp, false).await?);
            assert_eq!(row_state(&mut *sp_q, id).await?.0, "suspended");
            sp_q.rollback().await?;
            assert!(
                rev_lc(&mut *sp, id, ev_r.forfeits_window_retaining_placement)
                    .await?
                    .is_none()
            );
            assert_eq!(row_state(&mut *sp, id).await?.0, "suspended");
            assert_eq!(
                rs::suspend_restore_storage_uri(&mut *sp, id, SnapMode::PlacementFresh)
                    .await?
                    .as_deref(),
                Some(u5.as_str())
            );
            assert!(matches!(
                rs::select_restore_source(&mut *sp, id, Mode::PlacementFresh, Place::Any).await?,
                Sel::Selected(s) if s.storage_connection_string == u5
            ));
            sp.rollback().await?;
            let mut sp = sqlx::Acquire::begin(&mut *tx).await?;
            let rot = rev_lc(&mut *sp, id, ev.forfeits_window_retaining_placement).await?;
            assert!(
                rot.is_some()
                    && rot != Some(tok)
                    && row_state(&mut *sp, id).await?.0 == "restoring"
            );
            sp.rollback().await?;
            let mut sp = sqlx::Acquire::begin(&mut *tx).await?;
            let q_age = sql! { "UPDATE sandboxes SET lifecycle_changed_at=NOW()-INTERVAL '10m',restore_lease_expires_at=NOW()-INTERVAL '10m' WHERE id=$1" };
            exec_sql(&mut *sp, q_age, id).await?;
            let dur = PosDur::new_panic(Duration::from_secs(60));
            assert!(
                sw::revert_to_suspended_lifecycle_only(
                    &mut *sp,
                    id,
                    Sub::Kubernetes.as_str(),
                    Lc::Restoring,
                    dur,
                    Some(dur)
                )
                .await?
                .is_none()
            );
            sp.rollback().await?;
        }
        match idx {
            2 => {
                rev_lc(&mut *tx, id, ev.forfeits_window).await?;
                tx.commit().await?;
                let st = rpin::restore_pin_state(pool, id).await?.unwrap();
                let (db_h, a0) = (Db::from(pool.clone()), st.captures[0].local_artifact_id);
                let lc = st.lifecycle_changed_at.unwrap();
                assert!(rpin::pin_restore_source(&db_h, id, a0, lc, st.restore_node_id).await?);
                tx = pool.begin().await?;
                let ev2 = restore_revert_evidence(&mut *tx, id, Some(tok), None).await?;
                assert!(ev2.source_proven && !ev2.forfeits_window && ev2.retry_source_proven);
                rev_win(&mut *tx, id, ev2.forfeits_window).await?;
            }
            4 | 12 => rev_win(&mut *tx, id, ev.forfeits_window).await?,
            _ => _ = rev_lc(&mut *tx, id, ev.forfeits_window).await?,
        }
        tx.commit().await?;
        assert_eq!(row_state(pool, id).await?.0, want_lc);
        if matches!(idx, 2 | 4 | 12) {
            let b2 = usize::from(matches!(idx, 2 | 12));
            let sm = [SnapMode::RestoreRetrySource, SnapMode::PlacementFresh][b2];
            let exp_m = [Mode::Retry, Mode::PlacementFresh][b2];
            let exp_u = if idx == 2 { &u4 } else { &u5 };
            let got = rs::suspend_restore_storage_uri(pool, id, sm).await?;
            assert_eq!(got.as_deref(), Some(exp_u.as_str()));
            let sel = rs::select_restore_source(pool, id, exp_m, Place::Any).await?;
            assert!(matches!(&sel, Sel::Selected(s) if &s.storage_connection_string == exp_u));
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_revert_evidence_core_matrix_guards() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(6).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    tokio::try_join!(
        run_revert_evidence_case(pool, 0),
        run_revert_evidence_case(pool, 1),
        run_revert_evidence_case(pool, 3),
        run_revert_evidence_case(pool, 5)
    )?;
    tokio::try_join!(
        run_revert_evidence_case(pool, 6),
        run_revert_evidence_case(pool, 7),
        run_revert_evidence_case(pool, 8),
        run_revert_evidence_case(pool, 9)
    )?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_revert_evidence_rollback_and_retirement_guards() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(6).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    tokio::try_join!(
        run_revert_evidence_case(pool, 2),
        run_revert_evidence_case(pool, 4),
        run_revert_evidence_case(pool, 10),
        run_revert_evidence_case(pool, 11)
    )?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_revert_evidence_creating_and_same_artifact_guards() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    run_revert_evidence_case(pool, 12).await?;
    // Only an unfinished upload inside the original claim window blocks
    // the timestamp reader from falling back to an older ready source.
    for post_claim in [false, true] {
        let id = seed_sb(pool, Some(0), None).await?;
        let uri = format!("s3://t/{id}?region=us-east-1");
        ins_snap(pool, id, mk(5, 8, &uri)).await?;
        if post_claim {
            assert!(claim(pool, 0, id).await?);
        }
        ins_snap(pool, id, Snap::S(6, 0.0, "creating", None)).await?;
        if !post_claim {
            assert!(claim(pool, 0, id).await?);
        }
        assert_eq!(
            rs::suspend_restore_storage_uri(pool, id, SnapMode::RestoreRetrySource).await?,
            post_claim.then_some(uri)
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_revert_evidence_pinned_and_placement_fresh_guards() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let (pool, ok, bad) = (&db.pool, "ready", "failed");
    let q_pin = sql! { "UPDATE sandboxes SET current_local_artifact_id=$2,current_local_artifact_kind='full',current_local_artifact_origin='suspend' WHERE id=$1" };
    let q_exec = sql! { "INSERT INTO sandbox_k8s_executions(sandbox_id,generation,pod_name,pod_namespace,state,pod_ip)VALUES($1,1,'pod-'||$1::TEXT,'n','running','10.0.0.1'::inet)" };
    let q_inact = sql! { "UPDATE sandbox_k8s_executions SET active=FALSE WHERE sandbox_id=$1" };
    let q_art = sql! { "UPDATE snapshots SET local_artifact_id=$2 WHERE id=$1" };
    let q_lca =
        sql! { "UPDATE sandboxes SET lifecycle_changed_at=NOW()-INTERVAL '20s' WHERE id=$1" };
    for pre_ready in [false, true] {
        let id = seed_sb(pool, Some(0), None).await?;
        let (ua, ub) = (format!("s3://t/pa-{id}"), format!("s3://t/pb-{id}"));
        let pst = if pre_ready { ok } else { bad };
        let (_, _, a_art) =
            ins_snap(pool, id, Snap::S(5, -30.0, pst, pre_ready.then_some(&ua))).await?;
        sqlx::query(q_pin)
            .bind(id)
            .bind(a_art)
            .execute(pool)
            .await?;
        let tok = Uuid::now_v7();
        assert!(claim_u(pool, id, 60, tok, 60, None).await?.is_some());
        exec_sql(pool, q_lca, id).await?;
        exec_sql(pool, q_exec, id).await?;
        if pre_ready {
            set_secs(pool, id.as_uuid(), false, -10.0).await?;
            let mut ptx = pool.begin().await?;
            let ev_pf = restore_revert_evidence(&mut *ptx, id, Some(tok), None).await?;
            ptx.rollback().await?;
            assert!(
                ev_pf.source_proven
                    && !ev_pf.forfeits_window
                    && !ev_pf.forfeits_window_retaining_placement
                    && ev_pf.retry_source_proven
            );
            set_secs(pool, id.as_uuid(), false, -1200.0).await?;
        }
        if !pre_ready {
            let (aid, _, _) = ins_snap(pool, id, Snap::S(5, -10.0, ok, Some(&ua))).await?;
            sqlx::query(q_art)
                .bind(aid)
                .bind(a_art)
                .execute(pool)
                .await?;
            let mut sp = pool.begin().await?;
            let ev_ok = restore_revert_evidence(&mut *sp, id, Some(tok), None).await?;
            assert!(ev_ok.source_proven && qrt::rollback_restore_retirable(&mut *sp, id, 1).await?);
            exec_sql(&mut *sp, q_inact, id).await?;
            rev_win(&mut *sp, id, ev_ok.forfeits_window).await?;
            assert!(
                claim_u(&mut *sp, id, 60, Uuid::now_v7(), 60, None)
                    .await?
                    .is_some()
            );
            assert_eq!(
                rs::suspend_restore_storage_uri(&mut *sp, id, SnapMode::RestoreRetrySource)
                    .await?
                    .as_deref(),
                Some(ua.as_str())
            );
            sp.rollback().await?;
        }
        ins_snap(pool, id, Snap::S(6, -5.0, ok, Some(&ub))).await?;
        let mut tx = pool.begin().await?;
        let ev = restore_revert_evidence(&mut *tx, id, Some(tok), None).await?;
        let ret = qrt::rollback_restore_retirable(&mut *tx, id, 1).await?;
        assert!(
            !ev.source_proven
                && ev.forfeits_window
                && ev.forfeits_window_retaining_placement
                && ev.retry_source_proven == pre_ready
                && ret == pre_ready
        );
        if pre_ready {
            exec_sql(&mut *tx, q_inact, id).await?;
            rev_win(&mut *tx, id, ev.forfeits_window).await?;
            tx.commit().await?;
            assert!(
                claim_u(pool, id, 60, Uuid::now_v7(), 60, None)
                    .await?
                    .is_some()
            );
            assert_eq!(
                rs::suspend_restore_storage_uri(pool, id, SnapMode::RestoreRetrySource)
                    .await?
                    .as_deref(),
                Some(ua.as_str())
            );
            assert!(matches!(
                rs::select_restore_source(pool, id, Mode::Retry, Place::Any).await?,
                Sel::Selected(s) if s.storage_connection_string == ua
            ));
        }
    }
    let mid = seed_sb(pool, Some(0), None).await?;
    let mu = format!("s3://t/mp-{mid}");
    ins_snap(pool, mid, Snap::S(5, -30.0, ok, Some(&mu))).await?;
    let mtok = Uuid::now_v7();
    assert!(claim_u(pool, mid, 60, mtok, 60, None).await?.is_some());
    exec_sql(pool, q_lca, mid).await?;
    set_secs(pool, mid.as_uuid(), false, -10.0).await?;
    let mut mtx = pool.begin().await?;
    let mev = restore_revert_evidence(&mut *mtx, mid, Some(mtok), None).await?;
    assert!(
        mev.source_proven
            && !mev.forfeits_window
            && !mev.forfeits_window_retaining_placement
            && mev.retry_source_proven
    );
    assert!(
        rev_lc(&mut *mtx, mid, mev.forfeits_window_retaining_placement)
            .await?
            .is_none()
    );
    mtx.commit().await?;
    assert_eq!(row_state(pool, mid).await?.0, "suspended");
    assert!(
        rs::suspend_restore_storage_uri(pool, mid, SnapMode::PlacementFresh)
            .await?
            .is_none()
    );
    assert!(matches!(
        rs::select_restore_source(pool, mid, Mode::PlacementFresh, Place::Any).await?,
        Sel::Unavailable
    ));
    let fid = seed_sb(pool, Some(0), None).await?;
    let fnid = ins_node(pool, Sub::Kubernetes).await?;
    let (fsn, _, _) = ins_snap(pool, fid, Snap::S(2, -20.0, ok, Some("s3://t/fp"))).await?;
    let q_fin = sql! { "WITH a AS (UPDATE sandboxes SET placement='on_node',active_node_id=$2,target_node_id=$2,placement_changed_at=NOW()-INTERVAL '5s' WHERE id=$1) UPDATE snapshots SET source_node_id=$2 WHERE id=$3" };
    sqlx::query(q_fin)
        .bind(fid)
        .bind(fnid)
        .bind(fsn)
        .execute(pool)
        .await?;
    assert!(!pr_has(pool, fsn, fid).await?);
    set_secs(pool, fid.as_uuid(), false, -25.0).await?;
    assert!(pr_has(pool, fsn, fid).await?);
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn lifecycle_writers_and_pod_less_mixed_reader_guards() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let (pool, ok) = (&db.pool, "ready");
    let q_dsn = sql! { "WITH d AS (DELETE FROM snapshot_storage_locations WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id=$1 AND generation<=$2)) DELETE FROM snapshots WHERE sandbox_id=$1 AND generation<=$2" };
    let dur = PosDur::new_panic(Duration::from_secs(60));
    let nid = ins_node(pool, Sub::Space).await?;
    let m = seed_sb(pool, Some(2), None).await?;
    let (mu4, mu5) = (format!("s3://t/m4-{m}"), format!("s3://t/m5-{m}"));
    let (m5f, _, _) = ins_snap(pool, m, Snap::S(5, -300.0, ok, Some(&mu5))).await?;
    let (m5, _, m5_art) = ins_snap(pool, m, Snap::S(5, -300.0, ok, Some(&mu5))).await?;
    ins_snap(pool, m, Snap::S(4, -100.0, ok, Some(&mu4))).await?;
    let q_nd = sql! { "WITH a AS (UPDATE sandboxes SET active_node_id=$2,target_node_id=$2,placement='on_node' WHERE id=$1) UPDATE snapshots SET source_node_id=$2,local_artifact_id=CASE WHEN id=$3 THEN $4 ELSE local_artifact_id END WHERE sandbox_id=$1" };
    let q = sqlx::query(q_nd).bind(m).bind(nid);
    q.bind(m5f).bind(m5_art).execute(pool).await?;
    assert!(
        dr::adopt_remote_snapshot_for_drain(pool, m, nid, dur).await? == 0
            && !pr_has(pool, m5, m).await?
    );
    let q_qs = sql! { "WITH a AS (INSERT INTO sandbox_k8s_executions(sandbox_id,generation,pod_name,pod_namespace)VALUES($1,1,'p','n')) INSERT INTO sandbox_quarantine_state(sandbox_id,quarantine_id,entered_from_lifecycle,source,reason_code,next_action)VALUES($1,space_uuid_v7(),'restoring','sbx_manager','r','n') RETURNING quarantine_id" };
    let qid: Uuid = sqlx::query_scalar(q_qs).bind(m).fetch_one(pool).await?;
    set_lc(pool, m, "quarantined").await?;
    let qp_in = serde_json::json!([{"sandbox_id": m.as_uuid(), "published_lifecycle": "suspended", "transition_receipt_id": qid, "transition_receipt_kind": "quarantine_recovery", "transition_receipt_target_state": "suspended", "transition_receipt_execution_generation": 1, "transition_receipt_reason_code": "r", "transition_receipt_recovery_policy": "exact_or_pre_quarantine_suspend_artifact", "current_local_artifact_id": m5_art, "current_local_artifact_kind": "full", "current_local_artifact_origin": "suspend"}]);
    let qp_ml = serde_json::json!([{"sandbox_id": m.as_uuid(), "published_lifecycle": "suspended", "transition_receipt_id": qid, "transition_receipt_kind": "quarantine_recovery", "transition_receipt_target_state": "suspended", "transition_receipt_execution_generation": 1, "transition_receipt_reason_code": "r", "transition_receipt_recovery_policy": "exact_or_pre_quarantine_suspend_artifact"}]);
    let qp_b = qp::SuspendedProjectionBinds {
        recovery_receipt_kind: sm::SandboxTransitionReceiptKind::QuarantineRecovery,
        quarantine_source: sm::SandboxQuarantineSource::SbxManager,
        exact_policy: sm::SandboxQuarantineRecoveryPolicy::ExactSuspendArtifact,
        exact_or_pre_quarantine_policy:
            sm::SandboxQuarantineRecoveryPolicy::ExactOrPreQuarantineSuspendArtifact,
    };
    let q_ml = sql! { "UPDATE snapshots SET local_artifact_id=NULL,artifact_kind=NULL,artifact_origin=NULL,artifact_snapshot_name=NULL WHERE sandbox_id=$1 AND generation=5" };
    let q_chk =
        sql! { "SELECT placement_changed_at,current_local_artifact_id FROM sandboxes WHERE id=$1" };
    set_secs(pool, m.as_uuid(), false, -200.0).await?;
    for (reup, ml_ok) in [(false, false), (true, true)] {
        if reup {
            set_secs(pool, m5, true, -50.0).await?;
        }
        let mut qtx = pool.begin().await?;
        let rows = qp::lock_suspended_projection_candidates(&mut *qtx, nid, qp_in.clone(), qp_b);
        let row = rows.await?.pop().expect("stamped recovery candidate");
        assert_eq!(
            (row.6, row.7.as_deref(), row.8.as_deref()),
            (Some(m5_art), Some("full"), Some("suspend"))
        );
        let pub_art = Some(ig::PublishedSuspendArtifact {
            id: LaId::from_uuid(m5_art),
            kind: Ak::Full,
            origin: Ao::Suspend,
        });
        let cnd = [ig::SuspendedFinalizationCandidate {
            sandbox_id: m,
            clear_marker: row.1,
            published_artifact: pub_art,
            published_execution_identity: None,
        }];
        assert_eq!(ig::finalize_suspended(&mut *qtx, &cnd).await?, [(m, false)]);
        let post: (Option<Ts>, Option<Uuid>) =
            sqlx::query_as(q_chk).bind(m).fetch_one(&mut *qtx).await?;
        assert_eq!(post, (None, Some(m5_art)));
        let sel = rs::select_restore_source(&mut *qtx, m, Mode::PlacementFresh, Place::Any).await?;
        assert!(matches!(sel, Sel::Selected(sc) if sc.snapshot_id == SnId::from_uuid(m5)));
        qtx.rollback().await?;
        let mut qtx = pool.begin().await?;
        sqlx::query(q_ml).bind(m).execute(&mut *qtx).await?;
        let rows =
            qp::lock_suspended_projection_candidates(&mut *qtx, nid, qp_ml.clone(), qp_b).await?;
        assert_eq!(rows.len(), usize::from(ml_ok));
        if let Some(row) = rows.first() {
            assert_eq!((row.6, &row.7, &row.8), (None, &None, &None));
            let cnd = [ig::SuspendedFinalizationCandidate {
                sandbox_id: m,
                clear_marker: row.1,
                published_artifact: None,
                published_execution_identity: None,
            }];
            assert_eq!(ig::finalize_suspended(&mut *qtx, &cnd).await?, [(m, false)]);
            let post: (Option<Ts>, Option<Uuid>) =
                sqlx::query_as(q_chk).bind(m).fetch_one(&mut *qtx).await?;
            assert_eq!(post, (None, None));
            let sel =
                rs::select_restore_source(&mut *qtx, m, Mode::PlacementFresh, Place::Any).await?;
            assert!(matches!(sel, Sel::Selected(sc) if sc.snapshot_id == SnId::from_uuid(m5)));
        }
        qtx.rollback().await?;
    }
    sqlx::query(q_dsn).bind(m).bind(4i64).execute(pool).await?;
    assert!(!pr_has(pool, m5, m).await?);
    set_secs(pool, m.as_uuid(), false, -400.0).await?;
    assert!(pr_has(pool, m5, m).await?);
    set_lc(pool, m, "suspended").await?;
    assert_eq!(
        dr::adopt_remote_snapshot_for_drain(pool, m, nid, dur).await?,
        1
    );
    let (un, _, _) = ins_snap(pool, m, Snap::S(6, -10.0, ok, Some(&mu5))).await?;
    let qu = sql! { "UPDATE snapshots SET generation=NULL,source_node_id=$2 WHERE id=$1" };
    sqlx::query(qu).bind(un).bind(nid).execute(pool).await?;
    assert!(!pr_has(pool, un, m).await?);
    for (k, sub, unr) in [(0, Sub::Kubernetes, false), (2, Sub::Space, true)] {
        let (s, mb) = (seed_sb(pool, Some(k), None).await?, sub.as_str());
        set_lc(pool, s, "restoring").await?;
        ins_snap(pool, s, Snap::N(-900.0, Some("s3://t/nm"))).await?;
        let ls = sw::list_unrestorable_restoring(pool, mb, dur, 50).await?;
        let ok_f = sw::fail_unrestorable_restoring(pool, s, mb, dur).await?;
        assert!(ls.iter().any(|r| r.id == s) == unr && ok_f == unr);
    }
    let kn = ins_node(pool, Sub::Kubernetes).await?;
    let ps = seed_sb(pool, Some(0), None).await?;
    let (_, _, pn_a) = ins_snap(pool, ps, Snap::N(-600.0, Some("s3://t/pn"))).await?;
    let (ps_sn, _, _) = ins_snap(pool, ps, Snap::S(2, -300.0, ok, Some("s3://t/ps"))).await?;
    let (pn2, _, _) = ins_snap(pool, ps, Snap::N(-100.0, Some("s3://t/pn"))).await?;
    let qp_nd = sql! { "WITH a AS (UPDATE nodes SET drain_phase='draining',drain_mode='forced' WHERE id=$2), b AS (UPDATE sandboxes SET lifecycle='started',placement='on_node',active_node_id=$2,target_node_id=$2 WHERE id=$1) UPDATE snapshots SET local_artifact_id=$4 WHERE id=$3" };
    let q = sqlx::query(qp_nd).bind(ps).bind(kn);
    q.bind(pn2).bind(pn_a).execute(pool).await?;
    let gq = plg::PodLessGuardsQuery {
        sandbox_id: ps,
        source_node_id: kn,
        pre_lifecycle: Lc::Started,
        stale_secs: 60,
        managed_by: Sub::Kubernetes,
        drain_phase: Dp::Draining,
        drain_mode: Dm::Forced,
    };
    for (ok_r, s) in [(false, -300.0), (true, -50.0)] {
        set_secs(pool, ps_sn, true, s).await?;
        let mut ptx = pool.begin().await?;
        let g = plg::read_guards(pool, gq).await?.unwrap();
        let rv = dr::revert_pod_less_resident_to_suspended(&mut *ptx, ps).await?;
        assert!(g.restorable && g.revert_safe == ok_r && rv == ok_r);
        ptx.commit().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ready_suspend_projection_rechecks_capture_order_after_lock() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let nid = ins_node(pool, Sub::Kubernetes).await?;
    let id = seed_sb(pool, Some(0), None).await?;
    set_lc(pool, id, "started").await?;
    let q_setup = sql! {
        "WITH u AS (
             UPDATE sandboxes
                SET placement = 'on_node',
                    active_node_id = $2,
                    target_node_id = $2
              WHERE id = $1
         )
         INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, active)
         VALUES ($1, 5, 'pod-capture-race', 'default', TRUE)"
    };
    sqlx::query(q_setup)
        .bind(id)
        .bind(nid)
        .execute(pool)
        .await?;
    let uri = format!("s3://t/cap-a-{id}");
    let (sn_a, _, art_a) = ins_snap(pool, id, Snap::S(5, -60.0, "ready", Some(&uri))).await?;
    let q_src = sql! { "UPDATE snapshots SET source_node_id = $2 WHERE id = $1" };
    sqlx::query(q_src)
        .bind(sn_a)
        .bind(nid)
        .execute(pool)
        .await?;

    // Uncontended: pins capture A.
    let mut uncontended_tx = pool.begin().await?;
    let uncontended = pr::lock_candidates(&mut *uncontended_tx, SnId::from_uuid(sn_a)).await?;
    assert_eq!(uncontended.len(), 1);
    assert_eq!(
        uncontended[0].captured_artifact,
        Some(LaId::from_uuid(art_a))
    );
    uncontended_tx.rollback().await?;

    // Contended: a newer capture B registers under KEY SHARE while lock_candidates
    // waits for FOR UPDATE OF s; after lock acquisition, capture A must not be pinned.
    let q_ks = sql! { "SELECT pg_backend_pid() FROM sandboxes WHERE id = $1 FOR KEY SHARE" };
    let qb =
        sql! { "SELECT COUNT(*) > 0 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))" };
    let mut ks = pool.begin().await?;
    let pid: i32 = sqlx::query_scalar(q_ks)
        .bind(id)
        .fetch_one(&mut *ks)
        .await?;
    let reader = async {
        let mut tx = pool.begin().await?;
        let rows = pr::lock_candidates(&mut *tx, SnId::from_uuid(sn_a)).await?;
        tx.rollback().await?;
        TestResult::Ok(rows)
    };
    let writer = async {
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        while !sqlx::query_scalar(qb).bind(pid).fetch_one(pool).await? {
            assert!(tokio::time::Instant::now() <= dl);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        ins_snap(&mut *ks, id, Snap::S(6, 0.0, "creating", None)).await?;
        ks.commit().await?;
        TestResult::Ok(())
    };
    let (rows, written) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(reader, writer)
    })
    .await?;
    written?;
    let rows = rows?;
    assert!(
        rows.is_empty(),
        "stale capture A must not pin after newer capture B committed during lock wait: {rows:?}"
    );
    Ok(())
}
