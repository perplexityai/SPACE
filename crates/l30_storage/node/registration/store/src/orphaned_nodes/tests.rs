//! The orphaned-nodes sweep against Postgres: which rows the scans list, and
//! that both guarded writes (`delete_if_orphan` and `start_forced_drain_if_gone`)
//! refuse every row whose preconditions do not hold, writing nothing.

use std::time::Duration;

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDbResult, pg_test_db};
use sqlx::PgPool;
use uuid::Uuid;

use super::*;

const SYNTHETIC_INSTANCE_ID: &str = "i-0123456789abcdef0";

/// Wait (well within the 4s test budget) until a session on this database is
/// blocked by `holder_pid` (`pg_blocking_pids`).
async fn wait_until_blocked_by_pid(pool: &PgPool, holder_pid: i32) {
    assert!(
        becomes_blocked_by_pid(pool, holder_pid).await,
        "timed out waiting for a session to block on holder pid {holder_pid}"
    );
}

/// Whether, within two seconds, a session on this database is blocked by
/// `holder_pid` (`pg_blocking_pids`).
async fn becomes_blocked_by_pid(pool: &PgPool, holder_pid: i32) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND $1 = ANY(pg_blocking_pids(pid))
             )"
        ))
        .bind(holder_pid)
        .fetch_one(pool)
        .await
        .expect("pg_blocking_pids query must succeed");
        if blocked {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A Kubernetes node row registered under uid `uid`, instance
/// [`SYNTHETIC_INSTANCE_ID`], and `engine` with no phase.
async fn node(pool: &PgPool, engine: Option<&str>) -> TestDbResult<NodeId> {
    node_with_role_and_substrate(pool, engine, NodeRole::Worker, SubstrateKind::Kubernetes).await
}

/// A node row under `managed_by` registered under uid `uid`, under `engine`
/// with no phase.
async fn node_managed_by(
    pool: &PgPool,
    engine: Option<&str>,
    managed_by: SubstrateKind,
) -> TestDbResult<NodeId> {
    node_with_role_and_substrate(pool, engine, NodeRole::Worker, managed_by).await
}

async fn node_with_role_and_substrate(
    pool: &PgPool,
    engine: Option<&str>,
    role: NodeRole,
    managed_by: SubstrateKind,
) -> TestDbResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state, drain_engine, drain_status)
         VALUES ($1, '10.0.0.83', $4, $3, 'ready', $2,
                 CASE WHEN $2::TEXT IS NOT NULL
                      THEN '{\"generation\": 1, \"deadline_at\": 0}'::JSONB END)"
    ))
    .bind(node_id)
    .bind(engine)
    .bind(managed_by)
    .bind(role.as_str())
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid, instance_id)
         VALUES ($1, $2, 'uid', $3)"
    ))
    .bind(node_id)
    .bind(format!(
        "worker-{}.synthetic.internal",
        node_id.as_uuid().simple()
    ))
    .bind(SYNTHETIC_INSTANCE_ID)
    .execute(pool)
    .await?;
    Ok(node_id)
}

/// A sandbox row in `lifecycle` naming `node_id` through `active_node_id`
/// (`active`) or `target_node_id`.
async fn sandbox(
    pool: &PgPool,
    node_id: NodeId,
    lifecycle: &str,
    active: bool,
) -> TestDbResult<Uuid> {
    let sandbox_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             active_node_id, target_node_id, network_policy_generation
         )
         VALUES ($1, $2, $3, $4, 'on_node', 'k8s',
                 CASE WHEN $6 THEN $5::UUID END,
                 CASE WHEN $6 THEN NULL ELSE $5::UUID END, 1)"
    ))
    .bind(sandbox_id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(lifecycle)
    .bind(node_id)
    .bind(active)
    .execute(pool)
    .await?;
    Ok(sandbox_id)
}

async fn exists(pool: &PgPool, node_id: NodeId) -> TestDbResult<bool> {
    Ok(
        sqlx::query_scalar(sql!("SELECT EXISTS (SELECT 1 FROM nodes WHERE id = $1)"))
            .bind(node_id)
            .fetch_one(pool)
            .await?,
    )
}

async fn listed(pool: &PgPool) -> TestDbResult<Vec<NodeId>> {
    Ok(candidates(pool, None, 100)
        .await?
        .into_iter()
        .map(|c| c.node_id)
        .collect())
}

async fn listed_pinned_page(
    pool: &PgPool,
    after: Option<NodeId>,
    limit: i64,
    live_names: &[String],
) -> TestDbResult<Vec<NodeId>> {
    let rows = pinned_candidates(pool, after, limit, live_names).await?;
    Ok(rows.into_iter().map(|c| c.node_id).collect())
}

async fn listed_pinned(pool: &PgPool, live_names: &[String]) -> TestDbResult<Vec<NodeId>> {
    listed_pinned_page(pool, None, 100, live_names).await
}

async fn reap(pool: &PgPool, node_id: NodeId, uid: Option<&str>) -> TestDbResult<bool> {
    let mut tx = pool.begin().await?;
    let deleted = delete_if_orphan(&mut *tx, node_id, uid).await?;
    if deleted {
        tx.commit().await?;
    }
    Ok(deleted)
}

async fn insert_ready_durable_snapshot(
    pool: &PgPool,
    sandbox_id: Uuid,
    source_node_id: NodeId,
) -> TestDbResult<Uuid> {
    let snapshot_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, source_node_id, timestamp)
         VALUES ($1, $2, $3, 'full', 'ready', $4, NOW())"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(SEED_ORG_ID)
    .bind(source_node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string)
         VALUES ($1, $2)"
    ))
    .bind(snapshot_id)
    .bind(format!("s3://test-bucket/{snapshot_id}"))
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

async fn insert_creating_snapshot(
    pool: &PgPool,
    sandbox_id: Uuid,
    source_node_id: NodeId,
) -> TestDbResult<Uuid> {
    let snapshot_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, source_node_id, timestamp)
         VALUES ($1, $2, $3, 'full', 'creating', $4, NOW())"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(SEED_ORG_ID)
    .bind(source_node_id)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

/// A row under an engine is never an orphan candidate and its DELETE
/// refuses it, with no phase: a v2 drain's cancel pending, or a drain under
/// an engine this build doesn't know. A row with no drain is both.
#[tokio::test]
async fn a_row_under_an_engine_is_never_an_orphan() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    for (engine, orphan) in [(None, true), (Some("v2"), false), (Some("v9"), false)] {
        let node_id = node(&db.pool, engine).await?;
        let candidates = listed(&db.pool).await?;
        assert_eq!(
            candidates.contains(&node_id),
            orphan,
            "{engine:?}: {candidates:?}"
        );
        assert_eq!(
            reap(&db.pool, node_id, Some("uid")).await?,
            orphan,
            "{engine:?}"
        );
        assert_eq!(exists(&db.pool, node_id).await?, !orphan, "{engine:?}");
    }
    Ok(())
}

/// A non-terminal sandbox naming the node, through either column, keeps it off
/// the list and refuses its delete; a `failed` or `deleted` one doesn't. A
/// moved uid refuses too, and so do a v1 drain's row in a phase and a Direct
/// row, neither of which the scan lists. A refused delete leaves the row.
#[tokio::test]
async fn the_delete_refuses_a_referenced_node_or_a_moved_uid() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    for active in [true, false] {
        let held = node(pool, None).await?;
        sandbox(pool, held, "suspended", active).await?;
        assert!(!listed(pool).await?.contains(&held), "active={active}");
        assert!(!reap(pool, held, Some("uid")).await?, "active={active}");
        assert!(exists(pool, held).await?, "active={active}");
    }

    let moved = node(pool, None).await?;
    assert!(!reap(pool, moved, Some("uid-replaced")).await?);
    assert!(!reap(pool, moved, None).await?);
    assert!(exists(pool, moved).await?);

    let draining = node(pool, None).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_phase = 'draining', drain_started_at = NOW() WHERE id = $1"
    ))
    .bind(draining)
    .execute(pool)
    .await?;
    assert!(!listed(pool).await?.contains(&draining));
    assert!(!reap(pool, draining, Some("uid")).await?);
    assert!(exists(pool, draining).await?);

    let direct = node_managed_by(pool, None, SubstrateKind::Space).await?;
    assert!(!listed(pool).await?.contains(&direct));
    assert!(!reap(pool, direct, Some("uid")).await?);
    assert!(exists(pool, direct).await?);

    let terminal = node(pool, None).await?;
    sandbox(pool, terminal, "failed", true).await?;
    sandbox(pool, terminal, "deleted", false).await?;
    assert!(listed(pool).await?.contains(&terminal));
    assert!(reap(pool, terminal, Some("uid")).await?);
    assert!(!exists(pool, terminal).await?);
    Ok(())
}

/// `candidates` / `delete_if_orphan` and `pinned_candidates` partition releasable
/// undrained workers from empty orphans while parking workers held by sandboxes v1
/// spares or can't release (`quarantined`, `stopped`, or recoverable marked `suspending`).
#[tokio::test]
async fn candidates_and_pinned_candidates_partition_empty_from_held_workers() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;

    let empty = node(pool, None).await?;
    let suspended_target = node(pool, None).await?;
    sandbox(pool, suspended_target, "suspended", false).await?;
    let active_worker = node(pool, None).await?;
    sandbox(pool, active_worker, "started", true).await?;
    let paused_worker = node(pool, None).await?;
    sandbox(pool, paused_worker, "paused", true).await?;
    let quarantined_target = node(pool, None).await?;
    sandbox(pool, quarantined_target, "quarantined", false).await?;
    let quarantined_active = node(pool, None).await?;
    sandbox(pool, quarantined_active, "quarantined", true).await?;
    let stopped_active = node(pool, None).await?;
    sandbox(pool, stopped_active, "stopped", true).await?;
    let spared_suspending = node(pool, None).await?;
    spared_evac_suspending(pool, spared_suspending).await?;
    let live_worker = node(pool, None).await?;
    sandbox(pool, live_worker, "started", true).await?;

    let live_name = crate::lookup::k8s_node_name(pool, live_worker)
        .await?
        .expect("live_worker has k8s_node_name");
    let live = std::slice::from_ref(&live_name);
    let unheld = listed(pool).await?;
    let pinned = listed_pinned(pool, live).await?;
    assert!(unheld.contains(&empty));
    assert!(!pinned.contains(&empty));
    assert!(!pinned.contains(&live_worker));
    let mut expected = [suspended_target, active_worker, paused_worker];
    expected.sort_by_key(|id| id.as_uuid());
    assert_eq!(pinned, expected);
    for releasable in expected {
        assert!(!unheld.contains(&releasable));
        assert!(!reap(pool, releasable, Some("uid")).await?);
    }
    for parked in [
        quarantined_target,
        quarantined_active,
        stopped_active,
        spared_suspending,
    ] {
        assert!(!unheld.contains(&parked));
        assert!(!reap(pool, parked, Some("uid")).await?);
        assert!(!pinned.contains(&parked));
        assert!(!handoff(pool, parked, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);
    }

    let p1 = listed_pinned_page(pool, None, 2, live).await?;
    assert_eq!(p1, expected[..2]);
    let p2 = listed_pinned_page(pool, Some(p1[1]), 2, live).await?;
    assert_eq!(p2, expected[2..]);
    assert!(handoff(pool, active_worker, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);
    Ok(())
}

async fn spared_evac_suspending(pool: &PgPool, node_id: NodeId) -> TestDbResult<()> {
    let sb = Uuid::now_v7();
    let ins_sb = sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by, active_node_id, target_node_id, evacuation_restore_target, network_policy_generation)
         VALUES ($1, $2, $3, 'suspending', 'on_node', 'k8s', $4, $4, 'started', 1)"
    ));
    ins_sb
        .bind(sb)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(node_id)
        .execute(pool)
        .await?;
    let ins_sn = sqlx::query(sql!(
        "INSERT INTO snapshots (sandbox_id, org_id, type, state, source_node_id) VALUES ($1, $2, 'full', 'ready', $3)"
    ));
    ins_sn
        .bind(sb)
        .bind(SEED_ORG_ID)
        .bind(node_id)
        .execute(pool)
        .await?;
    Ok(())
}

async fn handoff(
    pool: &PgPool,
    node_id: NodeId,
    uid: Option<&str>,
    instance_id: &str,
) -> TestDbResult<bool> {
    let mut tx = pool.begin().await?;
    let started = start_forced_drain_if_gone(&mut *tx, node_id, uid, instance_id).await?;
    if started {
        tx.commit().await?;
    }
    Ok(started)
}

/// `start_forced_drain_if_gone` transitions a pinned undrained v1 worker into
/// `forced` `draining` (`drain_last_error` cleared, `terminate_decrement_capacity = false`)
/// and refuses every losing guard (including `instance_id` NULL/mismatch and a
/// concurrent replacement UID or `instance_id` bump).
#[tokio::test]
async fn start_forced_drain_if_gone_guards_uid_instance_id_phase_engine_role_substrate_and_occupancy()
-> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;

    let winner = node(pool, None).await?;
    sandbox(pool, winner, "started", true).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_last_error = 'err' WHERE id = $1"
    ))
    .bind(winner)
    .execute(pool)
    .await?;

    assert!(!handoff(pool, winner, Some("uid-new"), SYNTHETIC_INSTANCE_ID).await?);
    assert!(!handoff(pool, winner, None, SYNTHETIC_INSTANCE_ID).await?);
    assert!(!handoff(pool, winner, Some("uid"), "i-99999999999999999").await?);
    assert!(!handoff(pool, winner, Some("uid"), "").await?);
    assert!(handoff(pool, winner, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);
    let rq = sqlx::query_as(sql!(
        "SELECT drain_phase, drain_mode, drain_started_at IS NOT NULL, drain_last_error, terminate_decrement_capacity FROM nodes WHERE id = $1"
    ));
    let r: (Option<String>, Option<String>, bool, Option<String>, bool) =
        rq.bind(winner).fetch_one(pool).await?;
    let obs = (r.0.as_deref(), r.1.as_deref(), r.2, r.3, r.4);
    assert_eq!(obs, (Some("draining"), Some("forced"), true, None, false));
    assert!(!handoff(pool, winner, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);

    let null_instance = node(pool, None).await?;
    sandbox(pool, null_instance, "started", true).await?;
    sqlx::query(sql!(
        "UPDATE node_k8s SET instance_id = NULL WHERE node_id = $1"
    ))
    .bind(null_instance)
    .execute(pool)
    .await?;
    assert!(!handoff(pool, null_instance, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);

    let v2 = node(pool, Some("v2")).await?;
    let unknown_engine = node(pool, Some("v9")).await?;
    let k8s = SubstrateKind::Kubernetes;
    let builder = node_with_role_and_substrate(pool, None, NodeRole::Builder, k8s).await?;
    let direct = node_managed_by(pool, None, SubstrateKind::Space).await?;
    for ineligible in [v2, unknown_engine, builder, direct] {
        sandbox(pool, ineligible, "started", true).await?;
        assert!(!listed_pinned(pool, &[]).await?.contains(&ineligible));
        assert!(!handoff(pool, ineligible, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);
    }

    let mut mk = Vec::with_capacity(5);
    for _ in 0..5 {
        mk.push(node(pool, None).await?);
    }
    let [empty, terminal, q_mixed, spared_mixed, target_held] = mk.try_into().unwrap();
    sandbox(pool, terminal, "failed", true).await?;
    sandbox(pool, terminal, "deleted", false).await?;
    sandbox(pool, q_mixed, "started", true).await?;
    sandbox(pool, q_mixed, "quarantined", true).await?;
    sandbox(pool, spared_mixed, "started", true).await?;
    spared_evac_suspending(pool, spared_mixed).await?;
    sandbox(pool, target_held, "suspended", false).await?;
    for refused in [empty, terminal, q_mixed, spared_mixed] {
        assert!(!handoff(pool, refused, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);
    }
    assert!(handoff(pool, target_held, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);

    let replaced = node(pool, None).await?;
    sandbox(pool, replaced, "started", true).await?;
    let mut tx_reg = pool.begin().await?;
    let holder_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx_reg)
        .await?;
    assert!(crate::locks::lock_node_for_no_key_update(&mut *tx_reg, replaced).await?);
    sqlx::query(sql!(
        "UPDATE node_k8s
            SET k8s_node_uid = 'uid-replacement',
                instance_id = 'i-fedcba98765432100'
          WHERE node_id = $1"
    ))
    .bind(replaced)
    .execute(&mut *tx_reg)
    .await?;
    let p = pool.clone();
    let task =
        tokio::spawn(
            async move { handoff(&p, replaced, Some("uid"), SYNTHETIC_INSTANCE_ID).await },
        );
    wait_until_blocked_by_pid(pool, holder_pid).await;
    tx_reg.commit().await?;
    assert!(!task.await.unwrap()?);
    let pq = sqlx::query_scalar(sql!("SELECT drain_phase FROM nodes WHERE id = $1"));
    let phase: Option<Option<String>> = pq.bind(replaced).fetch_optional(pool).await?;
    assert_eq!(phase, Some(None));
    Ok(())
}

/// Durable-suspended-only workers are listed by `candidates` (not `pinned_candidates`)
/// and reaped by `delete_if_orphan`, while local-only suspended, active, uploading
/// (target-pinned or source-node-only), and `node_k8s`-less rows are refused.
#[tokio::test]
async fn durable_suspended_orphans_reap_while_local_uploading_active_and_unregistered_refuse()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;

    // Durable suspended on target_node_id (no active_node_id, no creating upload): reaps.
    let durable_only = node(pool, None).await?;
    let sb_durable = sandbox(pool, durable_only, "suspended", false).await?;
    insert_ready_durable_snapshot(pool, sb_durable, durable_only).await?;
    assert!(listed(pool).await?.contains(&durable_only));
    assert!(!listed_pinned(pool, &[]).await?.contains(&durable_only));
    assert!(reap(pool, durable_only, Some("uid")).await?);
    assert!(!exists(pool, durable_only).await?);

    // Local-only suspended (no durable ready snapshot): refuses.
    let local_only = node(pool, None).await?;
    sandbox(pool, local_only, "suspended", false).await?;
    assert!(!listed(pool).await?.contains(&local_only));
    assert!(!reap(pool, local_only, Some("uid")).await?);
    assert!(exists(pool, local_only).await?);

    // Durable suspended WITH an in-flight creating upload from another node: Probe 2's
    // `NOT inflight_suspend_upload_exists` refuses even though Probe 3 doesn't match.
    let uploading_target = node(pool, None).await?;
    let uploader_other = node(pool, None).await?;
    let sb_uploading = sandbox(pool, uploading_target, "suspended", false).await?;
    insert_ready_durable_snapshot(pool, sb_uploading, uploading_target).await?;
    insert_creating_snapshot(pool, sb_uploading, uploader_other).await?;
    assert!(!listed(pool).await?.contains(&uploading_target));
    assert!(!reap(pool, uploading_target, Some("uid")).await?);
    assert!(exists(pool, uploading_target).await?);

    // In-flight creating upload sourced from a node that is no longer target_node_id: refuses.
    let uploading_source = node(pool, None).await?;
    let other_target = node(pool, None).await?;
    let sb_other = sandbox(pool, other_target, "suspended", false).await?;
    insert_ready_durable_snapshot(pool, sb_other, other_target).await?;
    insert_creating_snapshot(pool, sb_other, uploading_source).await?;
    assert!(!listed(pool).await?.contains(&uploading_source));
    assert!(!reap(pool, uploading_source, Some("uid")).await?);
    assert!(exists(pool, uploading_source).await?);

    // Suspended with active_node_id still set (even with durable snapshot): refuses.
    let active_suspended = node(pool, None).await?;
    let sb_active_susp = sandbox(pool, active_suspended, "suspended", true).await?;
    insert_ready_durable_snapshot(pool, sb_active_susp, active_suspended).await?;
    assert!(!listed(pool).await?.contains(&active_suspended));
    assert!(!reap(pool, active_suspended, Some("uid")).await?);
    assert!(exists(pool, active_suspended).await?);

    // Missing node_k8s row: share_lock_k8s_registration_with_uid refuses even for expected_uid=None.
    let no_k8s_row = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '10.0.0.99', 'worker', 'k8s', 'ready')"
    ))
    .bind(no_k8s_row)
    .execute(pool)
    .await?;
    assert!(!reap(pool, no_k8s_row, None).await?);
    assert!(exists(pool, no_k8s_row).await?);
    Ok(())
}

/// Binds a new volume to `sandbox_id`, with its bytes on `node_id`, by the rows
/// a reserved mount leaves.
async fn bind_volume(
    executor: impl sqlx::PgExecutor<'_>,
    sandbox_id: Uuid,
    node_id: NodeId,
) -> TestDbResult<()> {
    sqlx::query(sql!(
        "WITH volume AS (
             INSERT INTO volumes (
                 id, org_id, user_id, limit_mib, bind_state, bound_sandbox_id, node_id
             ) VALUES (gen_random_uuid(), $1, $2, 1, 'attached', $3, $4)
             RETURNING id, bound_sandbox_id
         )
         INSERT INTO volume_device_slots (sandbox_id, slot, volume_id)
         SELECT bound_sandbox_id, 0, id FROM volume"
    ))
    .bind(SEED_ORG_ID)
    .bind(SEED_USER_ID)
    .bind(sandbox_id)
    .bind(node_id)
    .execute(executor)
    .await?;
    Ok(())
}

/// Releases every volume bound to `sandbox_id`, as the rows of a free volume
/// are.
async fn release_volumes(pool: &PgPool, sandbox_id: Uuid) -> TestDbResult<()> {
    sqlx::query(sql!(
        "DELETE FROM volume_device_slots WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'available', bound_sandbox_id = NULL
          WHERE bound_sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// A gone worker that holds the bytes of a bound volume is not an orphan and
/// its delete refuses, though no placement column of the durably suspended
/// sandbox names it; with the volume released the same worker is an orphan
/// again and reaps. A worker with a `started` resident, which the handoff
/// takes, is not handed to a forced drain while that resident has a volume on
/// it: no drain moves the sandbox.
#[tokio::test]
async fn a_bound_volume_keeps_a_gone_worker_out_of_the_reap_and_the_handoff() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;

    let home = node(pool, None).await?;
    let holder = node(pool, None).await?;
    let sandbox_id = sandbox(pool, home, "suspended", false).await?;
    insert_ready_durable_snapshot(pool, sandbox_id, home).await?;
    assert!(
        listed(pool).await?.contains(&holder),
        "empty before the bind"
    );

    bind_volume(pool, sandbox_id, holder).await?;
    assert!(!listed(pool).await?.contains(&holder));
    assert!(!reap(pool, holder, Some("uid")).await?);
    assert!(exists(pool, holder).await?);
    // The volume is on `holder` alone: the sandbox's own node is unheld.
    assert!(listed(pool).await?.contains(&home));

    release_volumes(pool, sandbox_id).await?;
    assert!(listed(pool).await?.contains(&holder));
    assert!(reap(pool, holder, Some("uid")).await?);
    assert!(!exists(pool, holder).await?);

    let pinned = node(pool, None).await?;
    let resident = sandbox(pool, pinned, "started", true).await?;
    assert!(listed_pinned(pool, &[]).await?.contains(&pinned));
    bind_volume(pool, resident, pinned).await?;
    assert!(!listed_pinned(pool, &[]).await?.contains(&pinned));
    assert!(!handoff(pool, pinned, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);
    assert_eq!(
        sqlx::query_scalar::<_, Option<String>>(sql!(
            "SELECT drain_phase FROM nodes WHERE id = $1"
        ))
        .bind(pinned)
        .fetch_one(pool)
        .await?,
        None,
        "the refused handoff starts no drain"
    );
    release_volumes(pool, resident).await?;
    assert!(handoff(pool, pinned, Some("uid"), SYNTHETIC_INSTANCE_ID).await?);
    Ok(())
}

/// `delete_if_orphan` locks `nodes` `FOR UPDATE` then `node_k8s` `FOR SHARE`
/// matching `expected_uid`, serializing against concurrent UID replacements on
/// either table.
#[tokio::test]
async fn delete_if_orphan_serializes_under_node_and_k8s_row_locks() -> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;

    // 1. Concurrent writer locks `nodes` and bumps `node_k8s.k8s_node_uid`.
    let replaced_node_lock = node(pool, None).await?;
    let mut tx_node = pool.begin().await?;
    let pid_node: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx_node)
        .await?;
    assert!(crate::locks::lock_node_for_update(&mut *tx_node, replaced_node_lock).await?);
    sqlx::query(sql!(
        "UPDATE node_k8s SET k8s_node_uid = 'uid-replacement' WHERE node_id = $1"
    ))
    .bind(replaced_node_lock)
    .execute(&mut *tx_node)
    .await?;
    let p1 = pool.clone();
    let t1 = tokio::spawn(async move { reap(&p1, replaced_node_lock, Some("uid")).await });
    wait_until_blocked_by_pid(pool, pid_node).await;
    tx_node.commit().await?;
    assert!(!t1.await.unwrap()?);
    assert!(exists(pool, replaced_node_lock).await?);

    // 2. Concurrent writer locks only `node_k8s` and bumps `k8s_node_uid`.
    let replaced_k8s_lock = node(pool, None).await?;
    let mut tx_k8s = pool.begin().await?;
    let pid_k8s: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx_k8s)
        .await?;
    sqlx::query(sql!(
        "UPDATE node_k8s SET k8s_node_uid = 'uid-replacement-2' WHERE node_id = $1"
    ))
    .bind(replaced_k8s_lock)
    .execute(&mut *tx_k8s)
    .await?;
    let p2 = pool.clone();
    let t2 = tokio::spawn(async move { reap(&p2, replaced_k8s_lock, Some("uid")).await });
    wait_until_blocked_by_pid(pool, pid_k8s).await;
    tx_k8s.commit().await?;
    assert!(!t2.await.unwrap()?);
    assert!(exists(pool, replaced_k8s_lock).await?);
    Ok(())
}

/// A model of a mount's reserve, left open: a transaction that holds
/// `node_id`'s `nodes` row `FOR KEY SHARE` and has written, and not committed,
/// the `volumes` row and its `volume_device_slots` row for `sandbox_id`.
/// Returns the transaction and its backend pid.
async fn open_reserve(
    pool: &PgPool,
    sandbox_id: Uuid,
    node_id: NodeId,
) -> TestDbResult<(sqlx::Transaction<'static, sqlx::Postgres>, i32)> {
    let mut reserve = pool.begin().await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *reserve)
        .await?;
    sqlx::query_scalar::<_, i32>(sql!("SELECT 1 FROM nodes WHERE id = $1 FOR KEY SHARE"))
        .bind(node_id)
        .fetch_one(&mut *reserve)
        .await?;
    bind_volume(&mut *reserve, sandbox_id, node_id).await?;
    Ok((reserve, pid))
}

/// The handoff takes the `nodes` row `FOR UPDATE` first, so it refuses a worker
/// that a reserve ([`open_reserve`]: `FOR KEY SHARE` on the `nodes` row, the
/// slot rows uncommitted) binds a volume on while the handoff runs. Under
/// `FOR NO KEY UPDATE` its UPDATE passes the reserve and starts a drain.
#[tokio::test]
async fn a_volume_bound_while_the_handoff_runs_starts_no_drain() -> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;

    // A worker with a `started` resident.
    let pinned = node(pool, None).await?;
    let resident = sandbox(pool, pinned, "started", true).await?;
    assert!(listed_pinned(pool, &[]).await?.contains(&pinned));
    let (reserve, pid) = open_reserve(pool, resident, pinned).await?;
    let writer_pool = pool.clone();
    let writer = tokio::spawn(async move {
        handoff(&writer_pool, pinned, Some("uid"), SYNTHETIC_INSTANCE_ID).await
    });
    let blocked = becomes_blocked_by_pid(pool, pid).await;
    reserve.commit().await?;
    assert!(
        !writer.await.unwrap()?,
        "the handoff started a drain no sandbox with a volume can leave by"
    );
    assert!(blocked, "the handoff did not wait for the reserve");
    assert_eq!(
        sqlx::query_scalar::<_, Option<String>>(sql!(
            "SELECT drain_phase FROM nodes WHERE id = $1"
        ))
        .bind(pinned)
        .fetch_one(pool)
        .await?,
        None
    );
    Ok(())
}

/// The delete takes the `nodes` row `FOR UPDATE` first, so it refuses a worker
/// that a reserve ([`open_reserve`]) binds a volume on while the delete runs.
/// Under `FOR NO KEY UPDATE` the DELETE waits for the reserve by itself and
/// then deletes, having read its guard before the wait.
#[tokio::test]
async fn a_volume_bound_while_the_delete_runs_keeps_the_node_row() -> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;

    // An empty worker, and a durably suspended sandbox of another node.
    let home = node(pool, None).await?;
    let holder = node(pool, None).await?;
    let suspended = sandbox(pool, home, "suspended", false).await?;
    insert_ready_durable_snapshot(pool, suspended, home).await?;
    assert!(listed(pool).await?.contains(&holder));
    let (reserve, pid) = open_reserve(pool, suspended, holder).await?;
    let writer_pool = pool.clone();
    let writer = tokio::spawn(async move { reap(&writer_pool, holder, Some("uid")).await });
    let blocked = becomes_blocked_by_pid(pool, pid).await;
    reserve.commit().await?;
    assert!(
        !writer.await.unwrap()?,
        "the delete took the row of a worker that holds the bytes of a bound volume"
    );
    assert!(blocked, "the delete did not wait for the reserve");
    assert!(exists(pool, holder).await?);
    Ok(())
}
