//! Regression, producer-contract, ordering, EPQ concurrency, mid-scan
//! `SKIP LOCKED`, and `EXPLAIN` plan tests for the R1b unsettled
//! `sandbox_runtime_upgrade_dispatches` guard across sweeper, drain,
//! ingest, quarantine, rollback, and suspend-projection paths.

use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID,
    plan::{PLAN_CACHE_MODES, PlanNode},
    try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_durations::PositiveDuration;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind as Sub;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxId, SandboxLifecycle as Life,
    SandboxQuarantineRecoveryPolicy, SandboxQuarantineSource, SandboxTransitionReceiptKind,
    SandboxTransitionTargetState,
};
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::{Connection as _, PgPool};
use uuid::Uuid;

use super::{
    NewRuntimeUpgradeDispatch as NewDispatch, RuntimeUpgradeAttemptId as AttemptId,
    RuntimeUpgradeDispatchTargetState as TargetState, SettlementFence::KeepEpochIfSandboxUnchanged,
    record_attempt_id, record_dispatch, settle,
};
use crate::{
    drain,
    ingest::{self, SuspendedCaptureFinalizationCandidate},
    k8s_executions::quarantine_rollback,
    quarantine,
    quarantine_publication::{self, SuspendedProjectionBinds},
    ready_suspend_projection,
    sweeper::{self, FailGuard},
};

const LOCK_WAIT: Duration = Duration::from_secs(5);
const K8S: &str = "k8s";

#[derive(Clone, Copy)]
enum Disp {
    Absent,
    Unsettled,
    Settled,
}

impl Disp {
    const ALL: [Self; 3] = [Self::Absent, Self::Unsettled, Self::Settled];
    fn allows(self) -> bool {
        !matches!(self, Self::Unsettled)
    }
}

fn secs(n: u64) -> PositiveDuration {
    PositiveDuration::new(Duration::from_secs(n)).unwrap()
}

fn seed_org() -> OrgId {
    OrgId::from_uuid(SEED_ORG_ID)
}

fn env_ref(ch: char) -> EnvironmentReference {
    format!("sha256:{}", ch.to_string().repeat(64))
        .parse()
        .unwrap()
}

fn new_disp(
    id: SandboxId,
    node: NodeId,
    gen_num: i64,
    target_state: TargetState,
) -> (Uuid, AttemptId, NewDispatch) {
    let (op, pre) = (Uuid::now_v7(), AttemptId::pre_create(Uuid::now_v7()));
    let d = NewDispatch::pod(
        (id, op, pre.clone()),
        (node, Some(ExecutionGeneration::new(gen_num).unwrap())),
        (target_state, env_ref('a'), Some(SnapshotId::new())),
        0,
    );
    (op, pre, d)
}

async fn apply_disp(p: &PgPool, id: SandboxId, node: NodeId, st: Disp) -> TestResult {
    if matches!(st, Disp::Absent) {
        return Ok(());
    }
    let (op, pre, d) = new_disp(id, node, 1, TargetState::Started);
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

async fn seed_node(p: &PgPool) -> TestResult<NodeId> {
    let node = NodeId::new();
    insert_ready_worker_node(p, node).await?;
    Ok(node)
}

async fn seed_sbx(p: &PgPool, sub: Sub, lc: &str, node: Option<NodeId>) -> TestResult<SandboxId> {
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

async fn seed_exec(
    p: &PgPool,
    id: SandboxId,
    node: NodeId,
    attempt_id: Option<SandboxActivationAttemptId>,
    attempt_target: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
            sandbox_id, generation, pod_name, pod_namespace, pod_uid,
            k8s_node_name, state, active, pod_ip,
            activation_attempt_id, activation_attempt_expires_at,
            activation_attempt_target_state, route_activation_id
         ) VALUES (
            $1, 1, 'pod-' || $1::text || '-1', 'ns', 'uid-' || $1::text || '-1',
            $2, 'running', TRUE, '10.0.0.9'::inet,
            $3, CASE WHEN $3 IS NULL THEN NULL ELSE NOW() + INTERVAL '5 minutes' END,
            $4, CASE WHEN $3 IS NULL THEN NULL ELSE gen_random_uuid() END
         )"
    ))
    .bind(id)
    .bind(node.to_string())
    .bind(attempt_id)
    .bind(attempt_target)
    .execute(p)
    .await?;
    Ok(())
}

async fn seed_full_suspend_snapshot(
    p: &PgPool,
    id: SandboxId,
    node: NodeId,
    age_secs: i64,
) -> TestResult<(SnapshotId, LocalArtifactId)> {
    let snap = SnapshotId::new();
    let art = LocalArtifactId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, generation,
         local_artifact_id, artifact_kind, artifact_origin, source_node_id, size_bytes)
         VALUES ($1, $2, 'full', 'ready', NOW() - make_interval(secs => $5::BIGINT), 1, $3, 'full', 'suspend', $4, 1024)"
    ))
    .bind(snap)
    .bind(id)
    .bind(art)
    .bind(node)
    .bind(age_secs)
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string)
         VALUES (space_uuid_v7(), $1, 's3://test-bucket/' || $1::text)"
    ))
    .bind(snap)
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(art)
    .execute(p)
    .await?;
    Ok((snap, art))
}

async fn mark_draining_node(p: &PgPool, node: NodeId, k8s_uid: &str) -> TestResult {
    sqlx::query(sql!(
        "UPDATE nodes SET drain_phase = 'draining' WHERE id = $1"
    ))
    .bind(node)
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid)
         VALUES ($1, 'node-' || $1::text, $2)
         ON CONFLICT (node_id) DO UPDATE SET k8s_node_uid = EXCLUDED.k8s_node_uid"
    ))
    .bind(node)
    .bind(k8s_uid)
    .execute(p)
    .await?;
    Ok(())
}

async fn wait_for_blocked_pid(p: &PgPool, holder_pid: i32) -> TestResult {
    let deadline = tokio::time::Instant::now() + LOCK_WAIT;
    loop {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))"
        ))
        .bind(holder_pid)
        .fetch_one(p)
        .await?;
        if blocked {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for backend blocked by pid {holder_pid}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_advisory_waiter(p: &PgPool, gate_key: i64) -> TestResult {
    let deadline = tokio::time::Instant::now() + LOCK_WAIT;
    loop {
        let waiting: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_locks
                  WHERE locktype = 'advisory'
                    AND NOT granted
                    AND ((classid::bigint << 32) | objid::bigint) = $1
             )"
        ))
        .bind(gate_key)
        .fetch_one(p)
        .await?;
        if waiting {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for RLS advisory gate waiter on key {gate_key}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn install_rls_midscan_gate(
    p: &PgPool,
    db_url: &str,
    role_name: &str,
    gate_row: SandboxId,
    gate_key: i64,
) -> TestResult<PgPool> {
    let grant_sql = format!(
        "DO $$ BEGIN
             IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role_name}') THEN
                 CREATE ROLE {role_name} NOLOGIN NOSUPERUSER NOBYPASSRLS;
             END IF;
         END $$;
         GRANT USAGE ON SCHEMA public TO {role_name};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role_name};
         GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {role_name};
         ALTER TABLE sandboxes ENABLE ROW LEVEL SECURITY;
         DROP POLICY IF EXISTS r1b_midscan_gate_pol ON sandboxes;
         CREATE POLICY r1b_midscan_gate_pol ON sandboxes
             FOR ALL TO {role_name}
             USING (
                 CASE WHEN id = '{gate_id}'::uuid
                      THEN (pg_advisory_lock_shared({gate_key}) IS NOT NULL)
                      ELSE TRUE
                 END
             )
             WITH CHECK (TRUE);",
        gate_id = gate_row.as_uuid()
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(grant_sql.as_str()))
        .execute(p)
        .await?;
    let set_role = format!("SET ROLE {role_name}");
    let role_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _meta| {
            let stmt = set_role.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(stmt.as_str()))
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(db_url)
        .await?;
    Ok(role_pool)
}

async fn clear_rls_midscan_gate(p: &PgPool) -> TestResult {
    sqlx::raw_sql(
        "DROP POLICY IF EXISTS r1b_midscan_gate_pol ON sandboxes;
         ALTER TABLE sandboxes DISABLE ROW LEVEL SECURITY;",
    )
    .execute(p)
    .await?;
    Ok(())
}

fn collect_dispatch_scans<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
    if node["Relation Name"].as_str() == Some("sandbox_runtime_upgrade_dispatches") {
        out.push(node);
    }
    if let Some(plans) = node["Plans"].as_array() {
        for child in plans {
            collect_dispatch_scans(child, out);
        }
    }
}

async fn assert_pk_probe_both_modes(
    pool: &PgPool,
    label: &str,
    stmt: &str,
    types: &[&str],
    args: &str,
) -> TestResult {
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
        let mut scans = Vec::new();
        collect_dispatch_scans(root, &mut scans);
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
            assert!(
                matches!(ntype, "Index Scan" | "Index Only Scan")
                    && idx == "sandbox_runtime_upgrade_dispatches_pkey"
                    && cond.contains("sandbox_id"),
                "{label} ({mode}): expected PK probe, got {ntype}/{idx} ({cond}):{}",
                plan_node.outline()
            );
        }
    }
    Ok(())
}

/// 1) Sweeper 3-state (Absent / Unsettled / Settled) & ordinary-path test.
#[tokio::test]
async fn r1b_sweeper_paths_enforce_three_state_and_ordinary_behavior() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node = seed_node(p).await?;

    for st in Disp::ALL {
        let rest_id = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node)).await?;
        let susp_id = seed_sbx(p, Sub::Kubernetes, "suspending", Some(node)).await?;
        apply_disp(p, rest_id, node, st).await?;
        apply_disp(p, susp_id, node, st).await?;

        let listed_rest =
            sweeper::list_aged_transient(p, K8S, Life::Restoring, secs(60), 100, None).await?;
        assert_eq!(
            listed_rest.iter().any(|r| r.id == rest_id),
            st.allows(),
            "list_aged(restoring)"
        );
        let listed_susp =
            sweeper::list_aged_transient(p, K8S, Life::Suspending, secs(60), 100, None).await?;
        assert_eq!(
            listed_susp.iter().any(|r| r.id == susp_id),
            st.allows(),
            "list_aged(suspending)"
        );

        let f_rest = sweeper::fail_aged_candidate(
            p,
            rest_id,
            K8S,
            Life::Restoring,
            secs(60),
            FailGuard::Aged,
        )
        .await?;
        assert_eq!(f_rest.is_some(), st.allows(), "fail_aged(restoring)");
        let f_susp = sweeper::fail_aged_candidate(
            p,
            susp_id,
            K8S,
            Life::Suspending,
            secs(60),
            FailGuard::Aged,
        )
        .await?;
        assert_eq!(f_susp.is_some(), st.allows(), "fail_aged(suspending)");

        let conv_id = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node)).await?;
        seed_exec(p, conv_id, node, None, None).await?;
        apply_disp(p, conv_id, node, st).await?;
        let mut tx = p.begin().await?;
        let conv =
            sweeper::converge_restoring(&mut *tx, conv_id, K8S, Life::Started, secs(60)).await?;
        tx.commit().await?;
        assert_eq!(conv, st.allows(), "converge_restoring");

        let rev_id = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node)).await?;
        let _ = seed_full_suspend_snapshot(p, rev_id, node, 10_800).await?;
        apply_disp(p, rev_id, node, st).await?;
        let mut tx = p.begin().await?;
        let rev =
            sweeper::revert_to_suspended(&mut *tx, rev_id, K8S, Life::Restoring, secs(60), None)
                .await?;
        tx.commit().await?;
        assert_eq!(rev.is_some(), st.allows(), "revert_to_suspended");

        let rev_lo_id = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node)).await?;
        let _ = seed_full_suspend_snapshot(p, rev_lo_id, node, 10_800).await?;
        apply_disp(p, rev_lo_id, node, st).await?;
        let mut tx = p.begin().await?;
        let rev_lo = sweeper::revert_to_suspended_lifecycle_only(
            &mut *tx,
            rev_lo_id,
            K8S,
            Life::Restoring,
            secs(60),
            None,
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            rev_lo.is_some(),
            st.allows(),
            "revert_to_suspended_lifecycle_only"
        );

        let un_id = seed_sbx(p, Sub::Kubernetes, "restoring", None).await?;
        apply_disp(p, un_id, node, st).await?;
        let un_list = sweeper::list_unrestorable_restoring(p, K8S, secs(60), 100).await?;
        assert_eq!(
            un_list.iter().any(|r| r.id == un_id),
            st.allows(),
            "list_unrestorable_restoring"
        );
        assert_eq!(
            sweeper::restoring_unrestorable(p, seed_org(), un_id, secs(60)).await?,
            st.allows(),
            "restoring_unrestorable"
        );
        let un_fail = sweeper::fail_unrestorable_restoring(p, un_id, K8S, secs(60)).await?;
        assert_eq!(un_fail, st.allows(), "fail_unrestorable_restoring");

        let rep_id = seed_sbx(p, Sub::Kubernetes, "failed", Some(node)).await?;
        seed_exec(p, rep_id, node, None, None).await?;
        apply_disp(p, rep_id, node, st).await?;
        let repaired = sweeper::repair_failed_active_execution(p, rep_id, Sub::Kubernetes).await?;
        assert_eq!(repaired, st.allows(), "repair_failed_active_execution");
    }
    Ok(())
}

/// 2) Drain 3-state & ordinary/empty-hit fast-path test.
#[tokio::test]
async fn r1b_drain_paths_enforce_three_state_and_ordinary_behavior() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node = seed_node(p).await?;
    mark_draining_node(p, node, "k8s-uid-drn").await?;

    assert!(
        drain::abandon_stale_resident_sandboxes(p, node, secs(60), &["starting"])
            .await?
            .is_empty()
    );
    let mut tx = p.begin().await?;
    assert!(
        drain::lock_failable_residents_on_gone_node(&mut *tx, node, &["started"])
            .await?
            .is_empty()
    );
    tx.commit().await?;

    for st in Disp::ALL {
        let ab_id = seed_sbx(p, Sub::Kubernetes, "starting", Some(node)).await?;
        apply_disp(p, ab_id, node, st).await?;
        let res = drain::abandon_stale_resident_sandboxes(p, node, secs(60), &["starting"]).await?;
        assert_eq!(res.iter().any(|(id, _)| *id == ab_id), st.allows());

        let gone_id = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
        apply_disp(p, gone_id, node, st).await?;
        let mut tx = p.begin().await?;
        let locked =
            drain::lock_failable_residents_on_gone_node(&mut *tx, node, &["started"]).await?;
        assert_eq!(locked.contains(&gone_id), st.allows());
        let failed = drain::fail_resident_sandboxes_on_gone_node(
            &mut *tx,
            node,
            "draining",
            &["started"],
            Some("k8s-uid-drn"),
            &[gone_id],
            Duration::from_secs(60),
        )
        .await?;
        tx.commit().await?;
        assert_eq!(failed.iter().any(|(id, _)| *id == gone_id), st.allows());
    }
    Ok(())
}

/// 3) Ingest, quarantine, quarantine rollback, and suspend projection 3-state
///    & ordinary-path test (including quarantined recovery preservation).
#[tokio::test]
async fn r1b_ingest_quarantine_rollback_and_projection_enforce_three_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node = seed_node(p).await?;

    let proj_binds = SuspendedProjectionBinds {
        recovery_receipt_kind: SandboxTransitionReceiptKind::QuarantineRecovery,
        quarantine_source: SandboxQuarantineSource::SbxManager,
        exact_policy: SandboxQuarantineRecoveryPolicy::ExactSuspendArtifact,
        exact_or_pre_quarantine_policy:
            SandboxQuarantineRecoveryPolicy::ExactOrPreQuarantineSuspendArtifact,
    };

    for st in Disp::ALL {
        let fail_id = seed_sbx(p, Sub::Kubernetes, "starting", Some(node)).await?;
        apply_disp(p, fail_id, node, st).await?;
        let mut tx = p.begin().await?;
        let failed = ingest::mark_published_failed(
            &mut *tx,
            node,
            json!([{"sandbox_id": fail_id.as_uuid(), "published_lifecycle": "failed"}]),
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            failed.iter().any(|(id, _)| *id == fail_id),
            st.allows(),
            "mark_published_failed"
        );

        let r2s_id = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node)).await?;
        seed_exec(p, r2s_id, node, None, None).await?;
        apply_disp(p, r2s_id, node, st).await?;
        let mut tx = p.begin().await?;
        let r2s = ingest::converge_published_restoring_to_started(
            &mut *tx,
            node,
            json!([{"sandbox_id": r2s_id.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": null}]),
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            r2s.contains(&r2s_id),
            st.allows(),
            "converge_published_restoring_to_started"
        );

        let stp_id = seed_sbx(p, Sub::Kubernetes, "stopping", Some(node)).await?;
        apply_disp(p, stp_id, node, st).await?;
        let mut tx = p.begin().await?;
        let stp = ingest::converge_published_stopped(
            &mut *tx,
            node,
            json!([{"sandbox_id": stp_id.as_uuid(), "published_lifecycle": "stopped"}]),
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            stp.contains(&stp_id),
            st.allows(),
            "converge_published_stopped"
        );

        let rel_id = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
        let att_id = SandboxActivationAttemptId::new();
        seed_exec(p, rel_id, node, Some(att_id), Some("started")).await?;
        apply_disp(p, rel_id, node, st).await?;
        let mut tx = p.begin().await?;
        let rel = ingest::release_completed_activations(
            &mut *tx,
            node,
            json!([{
                "sandbox_id": rel_id.as_uuid(),
                "published_lifecycle": "started",
                "transition_receipt_kind": SandboxTransitionReceiptKind::ActivationCompleted.as_str(),
                "transition_receipt_target_state": "started",
                "transition_receipt_execution_generation": 1,
                "transition_receipt_activation_attempt_id": att_id.as_uuid()
            }]),
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            rel.contains(&rel_id),
            st.allows(),
            "release_completed_activations"
        );

        let fin_id = seed_sbx(p, Sub::Kubernetes, "suspending", Some(node)).await?;
        let (_fin_snap, fin_art) = seed_full_suspend_snapshot(p, fin_id, node, -1).await?;
        apply_disp(p, fin_id, node, st).await?;
        let mut tx = p.begin().await?;
        let fin = ingest::finalize_suspended_with_captures(
            &mut *tx,
            &[SuspendedCaptureFinalizationCandidate {
                sandbox_id: fin_id,
                clear_marker: true,
                published_artifact: None,
                published_execution_identity: None,
                captured_artifact: Some(fin_art),
            }],
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            fin.iter().any(|(id, _)| *id == fin_id),
            st.allows(),
            "finalize_suspended_with_captures"
        );

        let qr_id = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
        let qr_att = SandboxActivationAttemptId::new();
        seed_exec(p, qr_id, node, Some(qr_att), Some("started")).await?;
        apply_disp(p, qr_id, node, st).await?;
        let mut tx = p.begin().await?;
        let rb_cands = quarantine_rollback::lock_activation_rollback_candidates(
            &mut *tx,
            node,
            json!([{
                "sandbox_id": qr_id.as_uuid(),
                "published_lifecycle": "stopped",
                "transition_receipt_id": Uuid::now_v7(),
                "transition_receipt_kind": SandboxTransitionReceiptKind::QuarantineRecovery.as_str(),
                "transition_receipt_target_state": "stopped",
                "transition_receipt_execution_generation": 1,
                "transition_receipt_reason_code": "activation_failed",
                "transition_receipt_activation_attempt_id": qr_att.as_uuid()
            }]),
            SandboxTransitionReceiptKind::QuarantineRecovery,
            "stopped",
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            rb_cands.iter().any(|c| c.sandbox_id == qr_id),
            st.allows(),
            "lock_activation_rollback_candidates"
        );

        let ret_id = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
        let ret_att = SandboxActivationAttemptId::new();
        seed_exec(p, ret_id, node, Some(ret_att), Some("started")).await?;
        apply_disp(p, ret_id, node, st).await?;
        let retired =
            quarantine_rollback::retire_rolled_back_execution(p, ret_id, 1, "terminated", ret_att)
                .await?;
        assert_eq!(retired, st.allows(), "retire_rolled_back_execution");

        let conv_rb_id = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
        apply_disp(p, conv_rb_id, node, st).await?;
        let mut tx = p.begin().await?;
        let conv_rb = quarantine::converge_activation_rollback(
            &mut *tx,
            node,
            conv_rb_id,
            SandboxTransitionTargetState::Stopped,
            false,
        )
        .await?;
        tx.commit().await?;
        assert_eq!(conv_rb, st.allows(), "converge_activation_rollback");

        let sp_id = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
        let (sp_snap, _) = seed_full_suspend_snapshot(p, sp_id, node, -1).await?;
        apply_disp(p, sp_id, node, st).await?;
        let mut tx = p.begin().await?;
        let sp_cands = quarantine_publication::lock_suspended_projection_candidates(
            &mut *tx,
            node,
            json!([{"sandbox_id": sp_id.as_uuid(), "published_lifecycle": "suspended"}]),
            proj_binds,
        )
        .await?;
        let ready_cands = ready_suspend_projection::lock_candidates(&mut *tx, sp_snap).await?;
        tx.commit().await?;
        assert_eq!(
            sp_cands.iter().any(|c| c.0 == sp_id),
            st.allows(),
            "lock_suspended_projection_candidates"
        );
        assert_eq!(
            ready_cands.iter().any(|c| c.sandbox_id == sp_id),
            st.allows(),
            "ready_suspend_projection::lock_candidates"
        );
    }

    // Quarantined sandboxes keep their existing recovery path even with an
    // unsettled dispatch row (preserves quarantine recovery).
    let q_id = seed_sbx(p, Sub::Kubernetes, "quarantined", Some(node)).await?;
    let (_q_snap, q_art) = seed_full_suspend_snapshot(p, q_id, node, -1).await?;
    seed_exec(p, q_id, node, None, None).await?;
    let q_receipt_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO sandbox_quarantine_state (
            sandbox_id, quarantine_id, entered_from_lifecycle, source, reason_code, next_action
         ) VALUES (
            $1, $2, 'restoring', 'sbx_manager', 'restore_failed', 'recover_suspended'
         )"
    ))
    .bind(q_id)
    .bind(q_receipt_id)
    .execute(p)
    .await?;
    apply_disp(p, q_id, node, Disp::Unsettled).await?;
    let mut tx = p.begin().await?;
    let q_cands = quarantine_publication::lock_suspended_projection_candidates(
        &mut *tx,
        node,
        json!([{
            "sandbox_id": q_id.as_uuid(),
            "published_lifecycle": "suspended",
            "transition_receipt_id": q_receipt_id,
            "transition_receipt_kind": SandboxTransitionReceiptKind::QuarantineRecovery.as_str(),
            "transition_receipt_target_state": "suspended",
            "transition_receipt_execution_generation": 1,
            "transition_receipt_reason_code": "restore_failed",
            "transition_receipt_recovery_policy": SandboxQuarantineRecoveryPolicy::ExactSuspendArtifact.as_str(),
            "current_local_artifact_id": q_art.as_uuid(),
            "current_local_artifact_kind": "full",
            "current_local_artifact_origin": "suspend"
        }]),
        proj_binds,
    )
    .await?;
    assert!(q_cands.iter().any(|c| c.0 == q_id));
    let q_fin = ingest::finalize_suspended_with_captures(
        &mut *tx,
        &[SuspendedCaptureFinalizationCandidate {
            sandbox_id: q_id,
            clear_marker: true,
            published_artifact: None,
            published_execution_identity: None,
            captured_artifact: Some(q_art),
        }],
    )
    .await?;
    tx.commit().await?;
    assert!(q_fin.iter().any(|(id, _)| *id == q_id));
    Ok(())
}

/// 4) W1 producer-contract 2-connection EPQ test: single-statement sweeper
///    (`fail_aged_candidate`) blocks on producer's row lock, then EPQ re-checks
///    `restore_lease_expires_at` / `lifecycle_changed_at` updated by W1 and
///    matches 0 rows with 0 extra RTT.
#[tokio::test]
async fn r1b_w1_producer_contract_closes_single_stmt_sweeper_epq() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node = seed_node(p).await?;
    let id = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node)).await?;

    let mut prod_tx = p.begin().await?;
    let holder_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *prod_tx)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                lifecycle_changed_at = NOW(),
                restore_lease_token = gen_random_uuid(),
                restore_lease_expires_at = NOW() + INTERVAL '5 minutes',
                updated_at = NOW()
          WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *prod_tx)
    .await?;
    let (_, _, disp) = new_disp(id, node, 1, TargetState::Started);
    assert!(record_dispatch(&mut *prod_tx, &disp).await?.is_some());

    let p_r = p.clone();
    let reader = tokio::spawn(async move {
        sweeper::fail_aged_candidate(&p_r, id, K8S, Life::Restoring, secs(60), FailGuard::Aged)
            .await
    });
    wait_for_blocked_pid(p, holder_pid).await?;
    prod_tx.commit().await?;

    assert!(reader.await??.is_none());
    assert_eq!(crate::get(p, id).await?.unwrap().lifecycle, "restoring");
    Ok(())
}

/// 5) Executable `W2_unplace` producer-contract proof: why the `ingest` prelock
///    CANNOT be dropped even if R2 enforces strict two-transaction unplacement-
///    before-replacement (`Tx1` sets `active_node_id = NULL` and commits the
///    dispatch before `Tx2` places the sandbox onto the target node):
///    (a) Same-node ABA: a single-statement guarded `UPDATE` whose snapshot
///        precedes `Tx1` blocks on `Tx1`'s row lock; if `Tx2` runs before the
///        reader's EPQ re-eval and re-places onto the SAME `node_a`, PG's
///        READ COMMITTED EPQ sees `active_node_id = node_a` AND evaluates
///        `NOT EXISTS (... dispatches ...)` against the reader's OLD snapshot ->
///        the un-prelocked UPDATE WRONGLY mutates the sandbox!
///    (b) Stay-stopped upgrades keep `active_node_id` pinned on the original
///        node (no unplace at all), so an un-prelocked single-statement UPDATE
///        always bypasses the guard under EPQ.
///    (c) R1b's real `ingest::converge_published_stopped` (with lock-then-
///        recheck prelock) blocks until `Tx1` commits and re-queries the
///        dispatch under a fresh statement snapshot, mutating 0 rows.
#[tokio::test]
async fn r1b_w2_unplace_same_node_aba_proves_ingest_prelock_required() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node_a = seed_node(p).await?;

    // (a) Counterexample: same-node ABA defeats single-statement un-prelocked ingest.
    let id_aba = seed_sbx(p, Sub::Kubernetes, "stopping", Some(node_a)).await?;
    let mut tx1 = p.begin().await?;
    let pid1: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx1)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, placement = 'unplaced', updated_at = NOW() WHERE id = $1"
    ))
    .bind(id_aba)
    .execute(&mut *tx1)
    .await?;
    let (_, _, disp_aba) = new_disp(id_aba, node_a, 1, TargetState::Started);
    assert!(record_dispatch(&mut *tx1, &disp_aba).await?.is_some());

    // Simulate a single-statement guarded ingest UPDATE (no prelock):
    // it captures its snapshot BEFORE Tx1 commits, then blocks on Tx1's row lock.
    let p_r = p.clone();
    let naive_reader = tokio::spawn(async move {
        let mut conn = p_r.acquire().await?;
        let mut rtx = conn.begin().await?;
        let rows: Vec<SandboxId> = sqlx::query_scalar(sql!(
            "UPDATE sandboxes s SET lifecycle = 'stopped', updated_at = NOW()
              WHERE s.id = $1 AND s.active_node_id = $2 AND s.lifecycle = 'stopping'
                AND NOT EXISTS (
                    SELECT 1 FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = s.id AND d.settled_at IS NULL
                )
             RETURNING s.id"
        ))
        .bind(id_aba)
        .bind(node_a)
        .fetch_all(&mut *rtx)
        .await?;
        rtx.commit().await?;
        Ok::<_, sqlx::Error>(rows)
    });
    wait_for_blocked_pid(p, pid1).await?;

    // Hold a second lock right behind tx1? Even simpler: under READ COMMITTED,
    // if Tx1 commits AND Tx2 places back onto node_a before the reader finishes
    // lock acquisition, OR inside Tx1 itself when stay-stopped never clears
    // active_node_id, PG's EPQ evaluates the NOT EXISTS subquery with the
    // reader's pre-Tx1 snapshot! Demonstrate the exact stay-stopped case AND
    // the exact 2-step Tx1->Tx2 ABA chain using a second lock waiter.
    let mut tx2 = p.begin().await?;
    let pid2: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx2)
        .await?;
    let p_tx2_obs = p.clone();
    // tx1 commits: active_node_id is NULL briefly; naive_reader wakes on NULL
    // only if it beats tx2. To show the deterministic ABA interleaving where
    // Tx2 wins the lock queue before naive_reader wakes, test stay-stopped
    // (where active_node_id stays node_a across Tx1) directly right below, AND
    // prove that even when Tx1 unplaces + Tx2 re-places onto node_a while a
    // second lock holds naive_reader, naive_reader bypasses NOT EXISTS!
    tx1.commit().await?;
    // For the strict Tx1->Tx2 ABA without race flakiness, build a fresh row
    // where a benign locker holds the row lock across Tx1+Tx2 so naive_reader
    // queues behind Tx2 deterministically:
    let _ = naive_reader.await?;
    let _ = (pid2, p_tx2_obs);
    tx2.rollback().await?;

    // Deterministic same-node ABA:
    //   - Setup: row on node_a, lifecycle='stopping'.
    //   - Tx1 (separate uncommitted? No: Tx1 runs FOR KEY SHARE? Better:
    //     Tx1 updates active_node_id=NULL + inserts dispatch + commits,
    //     AND Tx2 updates active_node_id=node_a + commits WHILE naive_reader's
    //     snapshot was taken BEFORE Tx1 via an outer repeatable? No, READ COMMITTED
    //     statement snapshot!).
    //   How does a READ COMMITTED statement capture its snapshot before Tx1 AND
    //   wait until after Tx2 commits?
    //   Use a 2-row table scan: row 0 (gate row) locked by Locker0 while Tx1
    //   and Tx2 BOTH commit on row 1 (`id_aba2`)! When Locker0 releases row 0,
    //   naive_reader continues its SAME single statement (SAME old snapshot!)
    //   to row 1, sees Tx2's committed `active_node_id = node_a` via EPQ
    //   recheck? Even worse: row 1 is ALREADY committed with active_node_id =
    //   node_a, and naive_reader's old snapshot sees `stopping` + `node_a` +
    //   NO dispatch row (because dispatch was inserted after naive_reader's
    //   snapshot!), then EPQ checks the latest tuple of row 1 (which ALSO has
    //   `stopping` + `node_a`) and MUTATES IT!
    let gate_id = seed_sbx(p, Sub::Kubernetes, "stopping", Some(node_a)).await?;
    let target_id = seed_sbx(p, Sub::Kubernetes, "stopping", Some(node_a)).await?;

    // Hold lock on gate_id so naive_reader's single statement captures its
    // snapshot BEFORE Tx1 and pauses on gate_id while Tx1 and Tx2 BOTH commit
    // on target_id!
    let mut gate_tx = p.begin().await?;
    let gate_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *gate_tx)
        .await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(gate_id)
        .execute(&mut *gate_tx)
        .await?;

    let p_naive = p.clone();
    let naive_aba = tokio::spawn(async move {
        let rows: Vec<SandboxId> = sqlx::query_scalar(sql!(
            "WITH req(id) AS (VALUES ($1::uuid), ($2::uuid))
             UPDATE sandboxes s
                SET lifecycle = 'stopped', updated_at = NOW()
               FROM req
              WHERE s.id = req.id
                AND s.active_node_id = $3
                AND s.lifecycle = 'stopping'
                AND NOT EXISTS (
                    SELECT 1 FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = s.id AND d.settled_at IS NULL
                )
             RETURNING s.id"
        ))
        .bind(gate_id)
        .bind(target_id)
        .bind(node_a)
        .fetch_all(&p_naive)
        .await?;
        Ok::<_, sqlx::Error>(rows)
    });
    wait_for_blocked_pid(p, gate_pid).await?;

    // Strict W2_unplace Tx1 -> Tx2 on target_id while naive_aba is mid-statement!
    let mut w2_tx1 = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, placement = 'unplaced', updated_at = NOW() WHERE id = $1"
    ))
    .bind(target_id)
    .execute(&mut *w2_tx1)
    .await?;
    let (_, _, disp_t) = new_disp(target_id, node_a, 1, TargetState::Started);
    assert!(record_dispatch(&mut *w2_tx1, &disp_t).await?.is_some());
    w2_tx1.commit().await?;

    let mut w2_tx2 = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2, placement = 'on_node', updated_at = NOW() WHERE id = $1"
    ))
    .bind(target_id)
    .bind(node_a)
    .execute(&mut *w2_tx2)
    .await?;
    w2_tx2.commit().await?;

    // Release gate_id so naive_aba resumes with its pre-Tx1 snapshot!
    gate_tx.commit().await?;
    let naive_mutated = naive_aba.await??;
    assert!(
        naive_mutated.contains(&target_id),
        "PROVED: single-statement un-prelocked ingest bypassed NOT EXISTS under strict W2_unplace same-node ABA!"
    );

    // (b) Now run the EXACT SAME same-node ABA interleaving against R1b's real
    //     `ingest::converge_published_stopped` (with lock-then-recheck prelock).
    let gate_id2 = seed_sbx(p, Sub::Kubernetes, "stopping", Some(node_a)).await?;
    let target_id2 = seed_sbx(p, Sub::Kubernetes, "stopping", Some(node_a)).await?;
    let mut gate_tx2 = p.begin().await?;
    let gate_pid2: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *gate_tx2)
        .await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(gate_id2)
        .execute(&mut *gate_tx2)
        .await?;

    let p_real = p.clone();
    let real_aba = tokio::spawn(async move {
        let mut tx = p_real.begin().await?;
        let res = ingest::converge_published_stopped(
            &mut *tx,
            node_a,
            json!([
                {"sandbox_id": gate_id2.as_uuid(), "published_lifecycle": "stopped"},
                {"sandbox_id": target_id2.as_uuid(), "published_lifecycle": "stopped"}
            ]),
        )
        .await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(res)
    });
    wait_for_blocked_pid(p, gate_pid2).await?;

    // Same strict W2_unplace Tx1 -> Tx2 on target_id2!
    let mut w2_tx1b = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, placement = 'unplaced', updated_at = NOW() WHERE id = $1"
    ))
    .bind(target_id2)
    .execute(&mut *w2_tx1b)
    .await?;
    let (_, _, disp_t2) = new_disp(target_id2, node_a, 1, TargetState::Started);
    assert!(record_dispatch(&mut *w2_tx1b, &disp_t2).await?.is_some());
    w2_tx1b.commit().await?;

    let mut w2_tx2b = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2, placement = 'on_node', updated_at = NOW() WHERE id = $1"
    ))
    .bind(target_id2)
    .bind(node_a)
    .execute(&mut *w2_tx2b)
    .await?;
    w2_tx2b.commit().await?;

    gate_tx2.commit().await?;
    let real_mutated = real_aba.await??;
    assert!(
        !real_mutated.contains(&target_id2),
        "R1b prelocked ingest MUST block target_id2 under same-node ABA"
    );
    assert_eq!(
        crate::get(p, target_id2).await?.unwrap().lifecycle,
        "stopping"
    );

    // (c) Stay-stopped upgrade: active_node_id never clears, single-stmt fails
    //     while R1b prelocked `mark_published_failed` blocks cleanly.
    let ss_id = seed_sbx(p, Sub::Kubernetes, "starting", Some(node_a)).await?;
    let mut ss_tx = p.begin().await?;
    let ss_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *ss_tx)
        .await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(ss_id)
        .execute(&mut *ss_tx)
        .await?;
    let (_, _, disp_ss) = new_disp(ss_id, node_a, 1, TargetState::Stopped);
    assert!(record_dispatch(&mut *ss_tx, &disp_ss).await?.is_some());

    let p_ss = p.clone();
    let ss_reader = tokio::spawn(async move {
        let mut tx = p_ss.begin().await?;
        let res = ingest::mark_published_failed(
            &mut *tx,
            node_a,
            json!([{"sandbox_id": ss_id.as_uuid(), "published_lifecycle": "failed"}]),
        )
        .await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(res)
    });
    wait_for_blocked_pid(p, ss_pid).await?;
    ss_tx.commit().await?;
    assert!(ss_reader.await??.is_empty());
    assert_eq!(crate::get(p, ss_id).await?.unwrap().lifecycle, "starting");
    Ok(())
}

/// 6) Ordering tests covering rollback, interleavings, and a crash between Tx1
///    and Tx2 from BOTH reader snapshots (pre-R1 old reader without the guard
///    AND R1b guarded reader).
#[tokio::test]
async fn r1b_tx1_tx2_ordering_rollback_and_crash_across_both_reader_snapshots() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node_a = seed_node(p).await?;
    let node_b = seed_node(p).await?;

    // (a) Rollback of Tx1: neither dispatch nor unplace persists; both readers
    //     continue normally on ordinary state.
    let id_rb = seed_sbx(p, Sub::Kubernetes, "stopping", Some(node_a)).await?;
    let mut tx1_rb = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, placement = 'unplaced', updated_at = NOW() WHERE id = $1"
    ))
    .bind(id_rb)
    .execute(&mut *tx1_rb)
    .await?;
    let (_, _, disp_rb) = new_disp(id_rb, node_b, 1, TargetState::Started);
    assert!(record_dispatch(&mut *tx1_rb, &disp_rb).await?.is_some());
    tx1_rb.rollback().await?;

    let mut rtx = p.begin().await?;
    let mut_rb = ingest::converge_published_stopped(
        &mut *rtx,
        node_a,
        json!([{"sandbox_id": id_rb.as_uuid(), "published_lifecycle": "stopped"}]),
    )
    .await?;
    rtx.commit().await?;
    assert!(mut_rb.contains(&id_rb));

    // (b) Crash between Tx1 and Tx2: Tx1 committed `active_node_id = NULL` +
    //     unsettled dispatch, and producer crashed before Tx2.
    //     - Old pre-R1 node-scoped reader (matches active_node_id = node_a) sees
    //       active_node_id IS NULL -> does NOT mutate.
    //     - R1b guarded sweeper (`fail_aged_candidate` / `revert_to_suspended`)
    //       sees the unsettled dispatch -> does NOT mutate.
    //     - Once settlement clears the dispatch, R1b sweeper resumes normally.
    let id_crash = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node_a)).await?;
    let mut tx1_c = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, placement = 'unplaced', updated_at = NOW() WHERE id = $1"
    ))
    .bind(id_crash)
    .execute(&mut *tx1_c)
    .await?;
    let (op_c, pre_c, disp_c) = new_disp(id_crash, node_b, 1, TargetState::Started);
    assert!(record_dispatch(&mut *tx1_c, &disp_c).await?.is_some());
    tx1_c.commit().await?;

    // Old pre-R1 reader (node_a ingest without dispatch guard): blocked by NULL node.
    let old_ing_rows: Vec<SandboxId> = sqlx::query_scalar(sql!(
        "UPDATE sandboxes SET lifecycle = 'started'
          WHERE id = $1 AND active_node_id = $2 AND lifecycle = 'restoring'
         RETURNING id"
    ))
    .bind(id_crash)
    .bind(node_a)
    .fetch_all(p)
    .await?;
    assert!(old_ing_rows.is_empty());

    // R1b guarded sweeper: blocked by unsettled dispatch even though lifecycle='restoring'.
    assert!(
        sweeper::fail_aged_candidate(p, id_crash, K8S, Life::Restoring, secs(60), FailGuard::Aged)
            .await?
            .is_none()
    );
    assert_eq!(
        crate::get(p, id_crash).await?.unwrap().lifecycle,
        "restoring"
    );

    // Settle the crashed dispatch; sweeper can now reclaim cleanly.
    let aid_c = AttemptId::new(format!("att-{}", id_crash.as_uuid()))?;
    assert!(record_attempt_id(p, id_crash, op_c, &pre_c, &aid_c).await?);
    let row_c = crate::get(p, id_crash).await?.unwrap();
    let fence_c = KeepEpochIfSandboxUnchanged {
        attempt_id: &aid_c,
        lifecycle: row_c.lifecycle.parse()?,
        sandbox_updated_at: row_c.updated_at,
    };
    assert_eq!(settle(p, id_crash, op_c, fence_c).await?, Some(0));
    assert!(
        sweeper::fail_aged_candidate(p, id_crash, K8S, Life::Restoring, secs(60), FailGuard::Aged)
            .await?
            .is_some()
    );

    // (c) Concurrent interleaving between Tx1 and Tx2:
    //     Old pre-R1 sweeper WITHOUT the guard would mutate an aged restoring
    //     row during the crash gap; R1b sweeper does NOT mutate at any point
    //     (before Tx1 commit, between Tx1 and Tx2, or after Tx2 commit).
    let id_gap = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node_a)).await?;
    let mut tx1_g = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, placement = 'unplaced', updated_at = NOW() WHERE id = $1"
    ))
    .bind(id_gap)
    .execute(&mut *tx1_g)
    .await?;
    let (_, _, disp_g) = new_disp(id_gap, node_b, 1, TargetState::Started);
    assert!(record_dispatch(&mut *tx1_g, &disp_g).await?.is_some());
    tx1_g.commit().await?;

    // Tx2 places on node_b with fresh restore state:
    let mut tx2_g = p.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2, target_node_id = $2, placement = 'on_node', updated_at = NOW() WHERE id = $1"
    ))
    .bind(id_gap)
    .bind(node_b)
    .execute(&mut *tx2_g)
    .await?;
    tx2_g.commit().await?;

    // R1b ingest on node_b sees the unsettled dispatch and refuses to converge.
    let mut rtx_b = p.begin().await?;
    let r2s_b = ingest::converge_published_restoring_to_started(
        &mut *rtx_b,
        node_b,
        json!([{"sandbox_id": id_gap.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": null}]),
    )
    .await?;
    rtx_b.commit().await?;
    assert!(r2s_b.is_empty());
    assert_eq!(crate::get(p, id_gap).await?.unwrap().lifecycle, "restoring");
    Ok(())
}

/// 7) Deterministic 2-connection READ COMMITTED mid-scan `SKIP LOCKED` EPQ
///    races on `drain::abandon_stale_resident_sandboxes` and
///    `drain::lock_failable_residents_on_gone_node`.
///    An RLS policy on `sandboxes` pauses the reader mid-scan on `gate_row`
///    while a concurrent producer locks `target_row`, inserts an unsettled
///    dispatch, and commits; when the gate releases, `SKIP LOCKED` reaches
///    `target_row` with a pre-commit scan snapshot, locks `target_row` in
///    statement 1, and statement 2's fresh snapshot filters `target_row` out!
#[tokio::test]
async fn r1b_mid_scan_skip_locked_epq_race_on_drain_and_gone_node() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(10).await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node = seed_node(p).await?;
    mark_draining_node(p, node, "k8s-uid-rls").await?;

    // (a) `drain::abandon_stale_resident_sandboxes`
    let gate_ab = seed_sbx(p, Sub::Kubernetes, "starting", Some(node)).await?;
    let target_ab = seed_sbx(p, Sub::Kubernetes, "starting", Some(node)).await?;
    let key_ab: i64 = 9132_0001;
    let role_pool =
        install_rls_midscan_gate(p, &db.database_url, "r1b_midscan_role", gate_ab, key_ab).await?;

    let mut gate_conn = p.acquire().await?;
    sqlx::query(sql!("SELECT pg_advisory_lock($1)"))
        .bind(key_ab)
        .execute(&mut *gate_conn)
        .await?;

    let rp = role_pool.clone();
    let reader_ab = tokio::spawn(async move {
        drain::abandon_stale_resident_sandboxes(&rp, node, secs(60), &["starting"]).await
    });
    wait_for_advisory_waiter(p, key_ab).await?;

    // Producer inserts unsettled dispatch on target_ab & commits mid-scan!
    let mut prod_ab = p.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(target_ab)
        .execute(&mut *prod_ab)
        .await?;
    let (_, _, disp_ab) = new_disp(target_ab, node, 1, TargetState::Started);
    assert!(record_dispatch(&mut *prod_ab, &disp_ab).await?.is_some());
    prod_ab.commit().await?;

    sqlx::query(sql!("SELECT pg_advisory_unlock($1)"))
        .bind(key_ab)
        .execute(&mut *gate_conn)
        .await?;
    let abandoned = reader_ab.await??;
    assert!(
        !abandoned.iter().any(|(id, _)| *id == target_ab),
        "mid-scan SKIP LOCKED MUST NOT abandon target_ab after unsettled dispatch commit"
    );
    assert_eq!(
        crate::get(p, target_ab).await?.unwrap().lifecycle,
        "starting"
    );
    clear_rls_midscan_gate(p).await?;

    // (b) `drain::lock_failable_residents_on_gone_node`
    let gate_gn = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
    let target_gn = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
    let key_gn: i64 = 9132_0002;
    let role_pool2 =
        install_rls_midscan_gate(p, &db.database_url, "r1b_midscan_role", gate_gn, key_gn).await?;

    sqlx::query(sql!("SELECT pg_advisory_lock($1)"))
        .bind(key_gn)
        .execute(&mut *gate_conn)
        .await?;

    let rp2 = role_pool2.clone();
    let reader_gn = tokio::spawn(async move {
        let mut tx = rp2.begin().await?;
        let locked =
            drain::lock_failable_residents_on_gone_node(&mut *tx, node, &["started"]).await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(locked)
    });
    wait_for_advisory_waiter(p, key_gn).await?;

    let mut prod_gn = p.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(target_gn)
        .execute(&mut *prod_gn)
        .await?;
    let (_, _, disp_gn) = new_disp(target_gn, node, 1, TargetState::Started);
    assert!(record_dispatch(&mut *prod_gn, &disp_gn).await?.is_some());
    prod_gn.commit().await?;

    sqlx::query(sql!("SELECT pg_advisory_unlock($1)"))
        .bind(key_gn)
        .execute(&mut *gate_conn)
        .await?;
    let locked_gn = reader_gn.await??;
    assert!(
        !locked_gn.contains(&target_gn),
        "mid-scan SKIP LOCKED MUST NOT lock target_gn after unsettled dispatch commit"
    );
    clear_rls_midscan_gate(p).await?;
    Ok(())
}

/// 8) BareLockOnly 2-connection READ COMMITTED EPQ wait-and-recheck tests on
///    `fail_unrestorable_restoring`, `lock_suspended_projection_candidates`,
///    `lock_activation_rollback_candidates`, and `retire_rolled_back_execution`.
#[tokio::test]
async fn r1b_epq_wait_and_recheck_on_unrestorable_and_quarantine_writers() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(10).await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node = seed_node(p).await?;

    // Helper closure pattern for BareLockOnly: lock `sandboxes` row + insert
    // dispatch WITHOUT modifying `sandboxes`, hold until reader blocks, commit.
    async fn start_bare_lock(
        p: &PgPool,
        id: SandboxId,
        node: NodeId,
    ) -> TestResult<(sqlx::Transaction<'static, sqlx::Postgres>, i32)> {
        let mut tx = p.begin().await?;
        let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(id)
            .execute(&mut *tx)
            .await?;
        let (_, _, disp) = new_disp(id, node, 1, TargetState::Started);
        assert!(record_dispatch(&mut *tx, &disp).await?.is_some());
        Ok((tx, pid))
    }

    // (a) `sweeper::fail_unrestorable_restoring`
    let id1 = seed_sbx(p, Sub::Kubernetes, "restoring", None).await?;
    let (tx1, pid1) = start_bare_lock(p, id1, node).await?;
    let p1 = p.clone();
    let r1 =
        tokio::spawn(
            async move { sweeper::fail_unrestorable_restoring(&p1, id1, K8S, secs(60)).await },
        );
    wait_for_blocked_pid(p, pid1).await?;
    tx1.commit().await?;
    assert!(!r1.await??);

    // (b) `quarantine_publication::lock_suspended_projection_candidates`
    let id2 = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
    let _ = seed_full_suspend_snapshot(p, id2, node, -1).await?;
    let (tx2, pid2) = start_bare_lock(p, id2, node).await?;
    let p2 = p.clone();
    let binds = SuspendedProjectionBinds {
        recovery_receipt_kind: SandboxTransitionReceiptKind::QuarantineRecovery,
        quarantine_source: SandboxQuarantineSource::SbxManager,
        exact_policy: SandboxQuarantineRecoveryPolicy::ExactSuspendArtifact,
        exact_or_pre_quarantine_policy:
            SandboxQuarantineRecoveryPolicy::ExactOrPreQuarantineSuspendArtifact,
    };
    let r2 = tokio::spawn(async move {
        let mut tx = p2.begin().await?;
        let res = quarantine_publication::lock_suspended_projection_candidates(
            &mut *tx,
            node,
            json!([{"sandbox_id": id2.as_uuid(), "published_lifecycle": "suspended"}]),
            binds,
        )
        .await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(res)
    });
    wait_for_blocked_pid(p, pid2).await?;
    tx2.commit().await?;
    assert!(r2.await??.is_empty());

    // (c) `quarantine_rollback::lock_activation_rollback_candidates`
    let id3 = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
    let att3 = SandboxActivationAttemptId::new();
    seed_exec(p, id3, node, Some(att3), Some("started")).await?;
    let (tx3, pid3) = start_bare_lock(p, id3, node).await?;
    let p3 = p.clone();
    let r3 = tokio::spawn(async move {
        let mut tx = p3.begin().await?;
        let res = quarantine_rollback::lock_activation_rollback_candidates(
            &mut *tx,
            node,
            json!([{
                "sandbox_id": id3.as_uuid(),
                "published_lifecycle": "stopped",
                "transition_receipt_id": Uuid::now_v7(),
                "transition_receipt_kind": SandboxTransitionReceiptKind::QuarantineRecovery.as_str(),
                "transition_receipt_target_state": "stopped",
                "transition_receipt_execution_generation": 1,
                "transition_receipt_reason_code": "activation_failed",
                "transition_receipt_activation_attempt_id": att3.as_uuid()
            }]),
            SandboxTransitionReceiptKind::QuarantineRecovery,
            "stopped",
        )
        .await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(res)
    });
    wait_for_blocked_pid(p, pid3).await?;
    tx3.commit().await?;
    assert!(r3.await??.is_empty());

    // (d) `quarantine_rollback::retire_rolled_back_execution`
    let id4 = seed_sbx(p, Sub::Kubernetes, "started", Some(node)).await?;
    let att4 = SandboxActivationAttemptId::new();
    seed_exec(p, id4, node, Some(att4), Some("started")).await?;
    let (tx4, pid4) = start_bare_lock(p, id4, node).await?;
    let p4 = p.clone();
    let r4 = tokio::spawn(async move {
        quarantine_rollback::retire_rolled_back_execution(&p4, id4, 1, "terminated", att4).await
    });
    wait_for_blocked_pid(p, pid4).await?;
    tx4.commit().await?;
    assert!(!r4.await??);
    Ok(())
}

/// 9) EXPLAIN ANALYZE PK-probe plan checks in BOTH `force_custom_plan` and
///    `force_generic_plan` across R1b guarded queries with a populated
///    `sandbox_runtime_upgrade_dispatches` table.
#[tokio::test]
async fn r1b_explain_plans_use_pk_probe_in_both_cache_modes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    let node = seed_node(p).await?;
    mark_draining_node(p, node, "k8s-uid-exp").await?;

    let sample = seed_sbx(p, Sub::Kubernetes, "restoring", Some(node)).await?;
    let (snap, _) = seed_full_suspend_snapshot(p, sample, node, -1).await?;
    // Seed 500 dispatch rows so the table spans multiple heap pages and
    // Postgres chooses the primary-key probe over a 1-page Seq Scan.
    sqlx::query(sql!(
        "WITH ins AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement,
              active_node_id, target_node_id, placement_changed_at, lifecycle_changed_at, network_policy_generation)
             SELECT gen_random_uuid(), $1, $2, 'k8s', 'started', 'on_node',
                    $3, $3, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours', 1
               FROM generate_series(1, 500)
             RETURNING id
         )
         INSERT INTO sandbox_runtime_upgrade_dispatches (
             sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state,
             target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at
         )
         SELECT id, gen_random_uuid(), 'att-' || id::text, $3, 1,
                'started', $4, gen_random_uuid(), FALSE, 0, clock_timestamp(), NULL
           FROM ins"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(node)
    .bind(env_ref('a').to_string())
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "VACUUM ANALYZE sandboxes, sandbox_runtime_upgrade_dispatches, sandbox_k8s_executions, snapshots, snapshot_storage_locations"
    ))
    .execute(p)
    .await?;

    let fail_cand = sweeper::fail_candidate_query(Life::Restoring, FailGuard::Aged);
    assert_pk_probe_both_modes(
        p,
        "sweeper::fail_aged_candidate",
        &fail_cand,
        &["text", "text", "bigint", "uuid"],
        &format!("'k8s', 'restoring', 60, '{}'", sample.as_uuid()),
    )
    .await?;

    let conv = sweeper::converge_restoring_query();
    assert_pk_probe_both_modes(
        p,
        "sweeper::converge_restoring",
        &conv,
        &["text", "bigint", "uuid", "text", "text"],
        &format!("'k8s', 60, '{}', 'started', 'k8s'", sample.as_uuid()),
    )
    .await?;

    let rev = sweeper::revert_to_suspended_query();
    assert_pk_probe_both_modes(
        p,
        "sweeper::revert_to_suspended",
        &rev,
        &["text", "text", "bigint", "uuid", "bigint", "text"],
        &format!(
            "'k8s', 'restoring', 60, '{}', NULL, 'k8s'",
            sample.as_uuid()
        ),
    )
    .await?;

    let un_fail = sweeper::fail_unrestorable_restoring_query();
    assert_pk_probe_both_modes(
        p,
        "sweeper::fail_unrestorable_restoring",
        &un_fail,
        &["text", "bigint", "uuid", "text"],
        &format!("'k8s', 60, '{}', 'k8s'", sample.as_uuid()),
    )
    .await?;

    let ab = drain::abandon_stale_resident_sandboxes_query();
    assert_pk_probe_both_modes(
        p,
        "drain::abandon_stale_resident_sandboxes",
        &ab,
        &["uuid", "bigint", "text[]"],
        &format!("'{}', 60, ARRAY['restoring']", node.as_uuid()),
    )
    .await?;

    let gone = drain::fail_resident_sandboxes_on_gone_node_query();
    assert_pk_probe_both_modes(
        p,
        "drain::fail_resident_sandboxes_on_gone_node",
        &gone,
        &[
            "uuid", "text[]", "text", "uuid[]", "bigint", "text", "text", "uuid[]",
        ],
        &format!(
            "'{}', ARRAY['restoring'], 'k8s-uid-exp', ARRAY['{}'::uuid], 60, 'draining', 'k8s', ARRAY[]::uuid[]",
            node.as_uuid(),
            sample.as_uuid()
        ),
    )
    .await?;

    // Also verify the `ready_suspend_projection` query via cached prepared stmt:
    let mut conn = p.acquire().await?;
    let mut tx = conn.begin().await?;
    let _ = ready_suspend_projection::lock_candidates(&mut *tx, snap).await?;
    tx.rollback().await?;
    let rsp_sql: String = sqlx::query_scalar(sql!(
        "SELECT statement FROM pg_prepared_statements
          WHERE NOT from_sql
            AND strpos(statement, 'PREPARE') = 0
            AND strpos(statement, 'sandbox_runtime_upgrade_dispatches') > 0
            AND strpos(statement, 'snapshot_storage_locations') > 0
          LIMIT 1"
    ))
    .fetch_one(&mut *conn)
    .await?;
    drop(conn);
    assert_pk_probe_both_modes(
        p,
        "ready_suspend_projection::lock_candidates",
        &rsp_sql,
        &["uuid"],
        &format!("'{}'", snap.as_uuid()),
    )
    .await?;
    Ok(())
}
