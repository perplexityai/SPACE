use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;

use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_pool_slot_receipt, pg_test_db, pool_slot_receipt_state,
    publish_ready_disk_artifact, try_pg_test_db,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use super::{
    DEAD_UPLOAD_SETTLE, lock_unrecoverable_candidates, mark_unrecoverable_sandboxes_lost,
    release_created_residents_on_gone_node as rel_created_raw, write_off_lost_sandboxes,
};
use crate::drain::{fail_resident_sandboxes_on_gone_node, lock_failable_residents_on_gone_node};
use crate::k8s_executions::materialize::record_node_name;

async fn lock_residents(tx: &mut PgConnection, node: NodeId) -> TestResult<Vec<SandboxId>> {
    let lcs = pplx_space_sandbox_residency::gone_node_failable_resident_lifecycle_strs(true);
    Ok(lock_failable_residents_on_gone_node(tx, node, &lcs).await?)
}

async fn mark_residents(
    tx: &mut PgConnection,
    n: NodeId,
    u: Option<&str>,
    ids: &[SandboxId],
) -> TestResult<Vec<(SandboxId, String)>> {
    let lcs = pplx_space_sandbox_residency::gone_node_failable_resident_lifecycle_strs(true);
    let rows =
        fail_resident_sandboxes_on_gone_node(tx, n, "drained", &lcs, u, ids, DEAD_UPLOAD_SETTLE);
    Ok(rows.await?)
}

async fn rel_created(tx: &mut PgConnection, n: NodeId, u: &str) -> TestResult<Vec<SandboxId>> {
    Ok(rel_created_raw(tx, n, "drained", Some(u)).await?.0)
}

/// A `failed` sandbox still placed on `node_id`: a flip's output before the
/// write-off.
async fn insert_failed_on_node(pool: &PgPool, node_id: NodeId) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement,
             active_node_id, target_node_id, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, $4, 'failed', 'on_node', $5, $5, 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(node_id)
    .execute(pool)
    .await?;
    Ok(id)
}

/// An execution with a pod IP; an inactive one already carries its
/// `terminated_at`.
async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
    active: bool,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (id, sandbox_id, generation, pod_name, pod_namespace, pod_ip, state,
             active, terminated_at)
         VALUES ($1, $2, $3, $4, 'space-sandboxes', '10.0.0.5'::INET,
                 $5, $6, CASE WHEN $6 THEN NULL ELSE NOW() - INTERVAL '1 day' END)"
    ))
    .bind(id)
    .bind(sandbox_id)
    .bind(generation)
    .bind(format!("sbx-test-{id}"))
    .bind(state)
    .bind(active)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn insert_queue_row(pool: &PgPool, node_id: NodeId, sandbox_id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO node_local_backup_pending
            (node_id, sandbox_id, artifact_id, artifact_kind)
         VALUES ($1, $2, $3, 'full')"
    ))
    .bind(node_id)
    .bind(sandbox_id)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    Ok(())
}

/// A `creating` full upload from `node_id`, created twice
/// [`DEAD_UPLOAD_SETTLE`] ago and never heartbeated.
async fn insert_quiet_upload(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, source_node_id)
         VALUES ($1, $2, 'full', 'creating', NOW() - make_interval(secs => $3), $4)"
    ))
    .bind(id)
    .bind(sandbox_id)
    .bind(DEAD_UPLOAD_SETTLE.as_secs_f64() * 2.0)
    .bind(node_id)
    .execute(pool)
    .await?;
    Ok(id)
}

type Placement = (String, Option<NodeId>, Option<NodeId>);

async fn placement(pool: &PgPool, id: SandboxId) -> TestResult<Placement> {
    Ok(sqlx::query_as(sql!(
        "SELECT placement, active_node_id, target_node_id FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// `(active, state, pod_ip IS NULL, terminated_at)`.
type ExecutionState = (bool, String, bool, Option<time::OffsetDateTime>);

async fn execution(pool: &PgPool, id: Uuid) -> TestResult<ExecutionState> {
    Ok(sqlx::query_as(sql!(
        "SELECT active, state, pod_ip IS NULL, terminated_at
           FROM sandbox_k8s_executions WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

async fn queued(pool: &PgPool, node_id: NodeId, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
            SELECT 1 FROM node_local_backup_pending
             WHERE node_id = $1 AND sandbox_id = $2
         )"
    ))
    .bind(node_id)
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

async fn snapshot_state(pool: &PgPool, id: Uuid) -> TestResult<String> {
    Ok(
        sqlx::query_scalar(sql!("SELECT state FROM snapshots WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

/// The write-off deletes the gone node's queue rows for the given sandboxes,
/// retires their active execution, and unplaces them. A queue row on another
/// node, an inactive execution, a sandbox not in the list and the node's
/// uploads are left alone.
#[tokio::test(flavor = "current_thread")]
async fn write_off_lost_sandboxes_clears_only_the_gone_nodes_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let gone = NodeId::new();
    let live = NodeId::new();
    let lost = insert_failed_on_node(pool, gone).await?;
    let bystander = insert_failed_on_node(pool, gone).await?;

    let lost_active = insert_execution(pool, lost, 2, "running", true).await?;
    let lost_inactive = insert_execution(pool, lost, 1, "terminated", false).await?;
    let bystander_active = insert_execution(pool, bystander, 1, "running", true).await?;
    insert_queue_row(pool, gone, lost).await?;
    insert_queue_row(pool, live, lost).await?;
    insert_queue_row(pool, gone, bystander).await?;
    let upload = insert_quiet_upload(pool, lost, gone).await?;
    let inactive_before = execution(pool, lost_inactive).await?;

    let mut tx = pool.begin().await?;
    write_off_lost_sandboxes(&mut *tx, gone, &[lost]).await?;
    tx.commit().await?;

    assert_eq!(
        placement(pool, lost).await?,
        ("unplaced".to_owned(), None, Some(gone)),
        "the lost sandbox is unplaced and keeps its last target"
    );
    assert_eq!(
        placement(pool, bystander).await?,
        ("on_node".to_owned(), Some(gone), Some(gone))
    );

    let (active, state, pod_ip_cleared, terminated_at) = execution(pool, lost_active).await?;
    assert!(!active);
    assert_eq!(state, "forgotten");
    assert!(pod_ip_cleared);
    assert!(terminated_at.is_some());
    assert_eq!(execution(pool, lost_inactive).await?, inactive_before);
    let (active, state, pod_ip_cleared, terminated_at) = execution(pool, bystander_active).await?;
    assert!(active);
    assert_eq!(state, "running");
    assert!(!pod_ip_cleared);
    assert!(terminated_at.is_none());

    assert!(!queued(pool, gone, lost).await?);
    assert!(
        queued(pool, live, lost).await?,
        "a live node's queue row is its pending work"
    );
    assert!(queued(pool, gone, bystander).await?);

    assert_eq!(
        snapshot_state(pool, upload).await?,
        "creating",
        "dead uploads are the snapshot store's write"
    );
    Ok(())
}

async fn insert_resident(
    pool: &PgPool,
    node: NodeId,
    lc: &str,
    m: Option<&str>,
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id, target_node_id, evacuation_restore_target, placement_changed_at, network_policy_generation) VALUES ($1, $2::UUID, $3::UUID, $4, $5, 'on_node', $6, $6, $7, NOW() - INTERVAL '1 hour', 1)"
    ))
    .bind(id).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(SubstrateKind::Kubernetes)
    .bind(lc).bind(node).bind(m).execute(pool).await?;
    Ok(id)
}

async fn insert_creating_disk_upload(
    pool: &PgPool,
    sbx: SandboxId,
    src: NodeId,
    age: f64,
    hb: Option<f64>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, last_attempt_at, source_node_id) VALUES ($1, $2, 'disk', 'creating', NOW() - make_interval(secs => $3), CASE WHEN $5::FLOAT8 IS NOT NULL THEN NOW() - make_interval(secs => $5) END, $4)"
    ))
    .bind(Uuid::now_v7()).bind(sbx).bind(age).bind(src).bind(hb).execute(pool).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn gone_node_drained_residents_fail_or_release_with_durability_settle_and_identity()
-> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let (gone, other_node) = (NodeId::new(), NodeId::new());
    let quiet_secs = DEAD_UPLOAD_SETTLE.as_secs_f64() * 2.0;
    sqlx::query(sql!(
        "WITH n AS (INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_started_at) VALUES ($1, '192.0.2.51'::INET, 'worker', $2, 'ready', 'drained', NOW())) INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1, 'w51.synthetic', 'uid-gone')"
    ))
    .bind(gone).bind(SubstrateKind::Kubernetes).execute(pool).await?;

    let created = insert_resident(pool, gone, "created", None).await?;
    let mut sp_ids = Vec::new();
    for i in 0..9 {
        let m = (i >= 5).then_some("stopped");
        sp_ids.push(insert_resident(pool, gone, "stopped", m).await?);
    }
    let [sp, sp_durable, sp_superseded, so, uc, su, sd, sd_late, sf] = sp_ids.try_into().unwrap();
    for id in [sp_durable, sd, sd_late] {
        publish_ready_disk_artifact(pool, id, LocalArtifactId::new(), "s3://b/d").await?;
    }
    sqlx::query(sql!("WITH ins AS (INSERT INTO snapshots (id, sandbox_id, type, state, source_node_id, timestamp) VALUES (space_uuid_v7(), $1, 'full', 'ready', $2, NOW() - INTERVAL '1 hour') RETURNING id), loc AS (INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string) SELECT id, 's3://b/sup.full' FROM ins) UPDATE sandboxes SET current_local_artifact_id = $3, current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop' WHERE id = $1")).bind(sp_superseded).bind(gone).bind(LocalArtifactId::new()).execute(pool).await?;
    sqlx::query(sql!("UPDATE snapshots SET state = 'creating', timestamp = NOW() - make_interval(secs => $2) WHERE sandbox_id = $1")).bind(sd_late).bind(quiet_secs).execute(pool).await?;
    for (id, (src, hb)) in
        [su, sf, so]
            .into_iter()
            .zip([(gone, None), (gone, Some(30.0)), (other_node, None)])
    {
        insert_creating_disk_upload(pool, id, src, quiet_secs, hb).await?;
    }

    let mut held_tx = pool.begin().await?;
    let q_lock = sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE");
    sqlx::query(q_lock).bind(uc).execute(&mut *held_tx).await?;
    let mut tx = pool.begin().await?;
    let c1 = lock_residents(&mut tx, gone).await?;
    let mut exp_c = vec![sp, su, sd_late, sf, so];
    exp_c.sort_by_key(|id| id.as_uuid());
    assert_eq!(c1, exp_c);
    held_tx.rollback().await?;
    for bad_uid in [Some("uid-replacement"), None] {
        let bad = mark_residents(&mut tx, gone, bad_uid, &c1).await?;
        assert!(bad.is_empty());
    }
    tx.rollback().await?;

    let q_ph = sql!("UPDATE nodes SET drain_phase = $2 WHERE id = $1");
    sqlx::query(q_ph)
        .bind(gone)
        .bind("draining")
        .execute(pool)
        .await?;
    let mut dtx = pool.begin().await?;
    let mut c2 = lock_residents(&mut dtx, gone).await?;
    c2.retain(|id| *id != uc);
    let md = mark_residents(&mut dtx, gone, Some("uid-gone"), &c2).await?;
    assert!(md.is_empty());
    dtx.rollback().await?;
    sqlx::query(q_ph)
        .bind(gone)
        .bind("drained")
        .execute(pool)
        .await?;

    let mut tx = pool.begin().await?;
    let mut c3 = lock_residents(&mut tx, gone).await?;
    let spared = [sp_durable, sp_superseded, created];
    assert!(c3.contains(&sd_late) && !spared.iter().any(|x| c3.contains(x)));
    c3.retain(|id| *id != uc);
    let q_rdy = sql!("UPDATE snapshots SET state = 'ready' WHERE sandbox_id = $1");
    sqlx::query(q_rdy).bind(sd_late).execute(pool).await?;
    c3.push(created);
    let mut flipped = mark_residents(&mut tx, gone, Some("uid-gone"), &c3).await?;
    tx.commit().await?;

    flipped.sort_by_key(|(id, _)| id.as_uuid());
    let mut exp_f = vec![(sp, "stopped"), (su, "stopped")];
    exp_f.sort_by_key(|(id, _)| id.as_uuid());
    let got_f: Vec<_> = flipped.iter().map(|(id, lc)| (*id, lc.as_str())).collect();
    assert_eq!(got_f, exp_f);

    let q_lc = sql!("SELECT lifecycle, evacuation_restore_target FROM sandboxes WHERE id = $1");
    let exp_rows = [
        (created, "created", None),
        (sp, "failed", None),
        (sp_durable, "stopped", None),
        (sp_superseded, "stopped", None),
        (su, "failed", None),
        (sd, "stopped", Some("stopped")),
        (sd_late, "stopped", Some("stopped")),
        (sf, "stopped", Some("stopped")),
        (so, "stopped", None),
        (uc, "stopped", None),
    ];
    for (id, exp_lc, exp_m) in exp_rows {
        let (lc, m): (String, Option<String>) =
            sqlx::query_as(q_lc).bind(id).fetch_one(pool).await?;
        assert_eq!((lc.as_str(), m.as_deref()), (exp_lc, exp_m), "{id}");
    }

    let created_null_exp = insert_resident(pool, gone, "created", None).await?;
    let created_inflight = insert_resident(pool, gone, "created", None).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, state, active, activation_attempt_id, activation_attempt_expires_at, activation_attempt_target_state) VALUES ($1, 1, 'sbx-created', 'default', 'created', TRUE, space_uuid_v7(), NOW() + INTERVAL '5 minutes', 'created'), ($2, 1, 'sbx-null-exp', 'default', 'creating', TRUE, space_uuid_v7(), NULL, 'started'), ($3, 1, 'sbx-starting', 'default', 'creating', TRUE, space_uuid_v7(), NOW() + INTERVAL '5 minutes', 'started')"
    ))
    .bind(created).bind(created_null_exp).bind(created_inflight).execute(pool).await?;
    for id in [created, created_null_exp, created_inflight] {
        insert_queue_row(pool, gone, id).await?;
        insert_pool_slot_receipt(pool, id, "bound").await?;
    }

    let mut rtx = pool.begin().await?;
    let mut released = rel_created(&mut rtx, gone, "uid-gone").await?;
    rtx.commit().await?;
    released.sort_unstable();
    let mut expected_released = vec![created, created_null_exp];
    expected_released.sort_unstable();
    assert_eq!(released, expected_released);
    for id in [created, created_null_exp] {
        assert_eq!(pool_slot_receipt_state(pool, id).await?, None);
    }
    let rcpt = pool_slot_receipt_state(pool, created_inflight).await?;
    assert_eq!(rcpt.as_deref(), Some("bound"));
    let pr: (String, Option<NodeId>, Option<String>, String, bool, bool) = sqlx::query_as(sql!(
        "SELECT s.placement, s.active_node_id, s.evacuation_restore_target, e.state, e.active, EXISTS (SELECT 1 FROM node_local_backup_pending WHERE node_id = $2 AND sandbox_id = $1) FROM sandboxes s JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id WHERE s.id = $1"
    ))
    .bind(created).bind(gone).fetch_one(pool).await?;
    assert_eq!(
        (&*pr.0, pr.1, pr.2.as_deref(), &*pr.3, pr.4, pr.5),
        ("unplaced", None, None, "forgotten", false, false)
    );
    for id in [sp_durable, sp_superseded, sd, sd_late, created_inflight] {
        assert_eq!(placement(pool, id).await?.1, Some(gone), "{id}");
    }
    Ok(())
}

/// Cross-worker placements/executions are spared by gone-node give-ups and `write_off_lost_sandboxes`.
#[tokio::test]
async fn active_execution_bound_to_other_worker_is_spared_and_never_forgotten() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let [draining_gone, drained_gone, other_worker] = std::array::from_fn(|_| NodeId::new());
    let [dns1, dns2, dns_live] = ["n1.synthetic", "n2.synthetic", "live.synthetic"];
    let n_ids = [draining_gone, drained_gone, other_worker].map(|n| n.as_uuid());
    let n_phases = [Some("draining"), Some("drained"), None];
    sqlx::query(sql!(
        "WITH n AS (INSERT INTO nodes (id, address, role, managed_by, state, drain_phase) SELECT t.i, '192.0.2.9'::INET, 'worker', $5, 'ready', t.p FROM UNNEST($1::uuid[], $2::text[]) AS t(i, p)) INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) SELECT t.i, t.d, t.u FROM UNNEST($1::uuid[], $3::text[], $4::text[]) AS t(i, d, u)"
    ))
    .bind(&n_ids[..]).bind(&n_phases[..]).bind(&[dns1, dns2, dns_live][..])
    .bind(&["uid-d1", "uid-d2", "uid-live"][..]).bind(SubstrateKind::Kubernetes).execute(pool).await?;
    let seed_exec = |sbx: SandboxId, pod: &'static str, n: Option<&'static str>| {
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active) VALUES ($1, 1, $2, 'default', $3, 'running', TRUE)"
        ))
        .bind(sbx).bind(pod).bind(n).execute(pool)
    };
    let ins = |n, lc| insert_resident(pool, n, lc, None);
    type FailRows = Result<Vec<(SandboxId, String)>, pplx_space_postgres_pool::DbError>;
    async fn fail_d(tx: &mut PgConnection, node: NodeId, ids: &[SandboxId]) -> FailRows {
        let (lcs, s) = (["starting"], DEAD_UPLOAD_SETTLE);
        fail_resident_sandboxes_on_gone_node(tx, node, "draining", &lcs, Some("uid-d1"), ids, s)
            .await
    }

    let d_else = ins(draining_gone, "starting").await?;
    let d_same = ins(draining_gone, "starting").await?;
    seed_exec(d_else, "pod-de", Some(dns_live)).await?;
    seed_exec(d_same, "pod-ds", Some(dns1)).await?;
    let mut tx = pool.begin().await?;
    let locked_d =
        lock_failable_residents_on_gone_node(&mut *tx, draining_gone, &["starting"]).await?;
    assert_eq!(locked_d, vec![d_same]);
    let df = fail_d(&mut tx, draining_gone, &[d_else, d_same]).await?;
    tx.commit().await?;
    assert_eq!(df.iter().map(|r| r.0).collect::<Vec<_>>(), vec![d_same]);

    let drained_else = ins(drained_gone, "created").await?;
    let sp_else = ins(drained_gone, "stopped").await?;
    let susp_moved = ins(other_worker, "suspended").await?;
    let susp_exec_else = ins(drained_gone, "suspended").await?;
    sqlx::query(sql!("UPDATE sandboxes SET target_node_id = $1, placement = CASE WHEN id = $3 THEN 'unplaced' ELSE placement END, active_node_id = CASE WHEN id = $3 THEN NULL ELSE active_node_id END WHERE id IN ($2, $3)")).bind(drained_gone).bind(susp_moved).bind(susp_exec_else).execute(pool).await?;
    let lost_same = insert_failed_on_node(pool, drained_gone).await?;
    let lost_null = insert_failed_on_node(pool, drained_gone).await?;
    let lost_else = insert_failed_on_node(pool, drained_gone).await?;
    let lost_moved = insert_failed_on_node(pool, other_worker).await?;
    for (sbx, pod, n) in [
        (drained_else, "pod-ce", Some(dns_live)),
        (sp_else, "pod-se", Some(dns_live)),
        (susp_exec_else, "pod-sue", Some(dns_live)),
        (lost_same, "pod-ls", Some(dns2)),
        (lost_null, "pod-ln", None),
        (lost_else, "pod-le", Some(dns_live)),
    ] {
        seed_exec(sbx, pod, n).await?;
    }
    let lost_ids = [lost_same, lost_null, lost_else, lost_moved];
    for id in lost_ids {
        insert_pool_slot_receipt(pool, id, "bound").await?;
    }

    let mut tx2 = pool.begin().await?;
    let (sc, u2) = ([susp_moved, susp_exec_else], Some("uid-d2"));
    let cand2 = lock_unrecoverable_candidates(&mut *tx2, drained_gone).await?;
    assert!(cand2.is_empty());
    let sm =
        mark_unrecoverable_sandboxes_lost(&mut *tx2, drained_gone, u2, &sc, DEAD_UPLOAD_SETTLE);
    assert!(sm.await?.is_empty());
    assert!(lock_residents(&mut tx2, drained_gone).await?.is_empty());
    let mr2 = mark_residents(&mut tx2, drained_gone, u2, &[drained_else, sp_else]).await?;
    let rc2 = rel_created(&mut tx2, drained_gone, "uid-d2").await?;
    assert!(mr2.is_empty() && rc2.is_empty());
    write_off_lost_sandboxes(&mut *tx2, drained_gone, &lost_ids).await?;
    tx2.commit().await?;
    let q_ex = sql!("SELECT active, state FROM sandbox_k8s_executions WHERE sandbox_id = $1");
    for (id, exp_rcpt, exp_ex) in [
        (lost_same, None, Some((false, "forgotten"))),
        (lost_null, None, Some((false, "forgotten"))),
        (lost_else, Some("bound"), Some((true, "running"))),
        (lost_moved, Some("bound"), None),
    ] {
        let rcpt = pool_slot_receipt_state(pool, id).await?;
        assert_eq!(rcpt.as_deref(), exp_rcpt);
        if let Some(exp) = exp_ex {
            let (a, s): (bool, String) = sqlx::query_as(q_ex).bind(id).fetch_one(pool).await?;
            assert_eq!((a, s.as_str()), exp);
        }
    }
    assert_eq!(placement(pool, lost_moved).await?.1, Some(other_worker));

    let cr = ins(drained_gone, "created").await?;
    let st_race = ins(draining_gone, "starting").await?;
    seed_exec(cr, "pod-race", None).await?;
    seed_exec(st_race, "pod-st-race", None).await?;
    let mut bind_tx = Some(pool.begin().await?);
    for id in [cr, st_race] {
        assert!(record_node_name(&mut **bind_tx.as_mut().unwrap(), id, dns_live).await?);
    }
    for commit_first in [false, true] {
        if commit_first && let Some(btx) = bind_tx.take() {
            btx.commit().await?;
        }
        let mut rtx = pool.begin().await?;
        let out = rel_created_raw(&mut *rtx, drained_gone, "drained", u2).await?;
        let fd = fail_d(&mut rtx, draining_gone, &[st_race]).await?;
        assert!(out == (vec![], commit_first) && fd.is_empty());
        rtx.commit().await?;
    }
    assert_eq!(placement(pool, st_race).await?.1, Some(draining_gone));
    let q_nn =
        sql!("SELECT active, k8s_node_name FROM sandbox_k8s_executions WHERE sandbox_id = $1");
    let (a, nn): (bool, Option<String>) = sqlx::query_as(q_nn).bind(cr).fetch_one(pool).await?;
    assert_eq!((a, nn.as_deref()), (true, Some(dns_live)));
    Ok(())
}
