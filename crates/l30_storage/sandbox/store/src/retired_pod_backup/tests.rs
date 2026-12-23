use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{evidence_query, retired_pod_is_backed_up};

const POD_UID: &str = "pod-uid-1";

/// A sandbox whose suspend completed without recording a current artifact:
/// generation 1 retired as `suspended`, one ready full suspend capture with no
/// generation, and the row still naming its former node as the wake target.
async fn suspended_with_backup(pool: &PgPool) -> TestResult<SandboxId> {
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    let id = SandboxId::new();
    let snapshot = Uuid::now_v7();
    sqlx::query(sql!(
        "WITH sandbox AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement,
                                    target_node_id, network_policy_generation,
                                    placement_changed_at, last_command_at, last_access_at)
             VALUES ($1, $2, $3, $4, 'suspended', 'unplaced', $5, 1,
                     NOW() - INTERVAL '60 minutes', NOW() - INTERVAL '50 minutes',
                     NOW() - INTERVAL '50 minutes')
             RETURNING id
         ), execution AS (
             INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace,
                                                 pod_uid, state, active, created_at, terminated_at)
             SELECT id, 1, 'pod-g1', 'space', $6, 'suspended', FALSE,
                    NOW() - INTERVAL '70 minutes', NOW() - INTERVAL '39 minutes'
               FROM sandbox
         ), snapshot AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                    artifact_kind, artifact_origin, size_bytes, source_node_id,
                                    org_id)
             SELECT $7, id, 'full', 'ready', NOW() - INTERVAL '40 minutes', $8,
                    'full', 'suspend', 1048576, $5, $3
               FROM sandbox
             RETURNING id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, $9, $3 FROM snapshot"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(node)
    .bind(POD_UID)
    .bind(snapshot)
    .bind(Uuid::now_v7())
    .bind(format!("s3://test-bucket/{snapshot}?region=us-east-1"))
    .execute(pool)
    .await?;
    Ok(id)
}

const ADD_SNAPSHOT: &str = "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp,
        local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, org_id)
     SELECT gen_random_uuid(), id, 'full', ";

#[tokio::test(flavor = "current_thread")]
async fn a_retired_pod_is_backed_up_only_by_the_capture_its_wake_loads() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = suspended_with_backup(pool).await?;
    let mut conn = pool.acquire().await?;

    for (generation, uid, want) in [
        (1, POD_UID, true),
        (1, "another-pod", false),
        (2, POD_UID, false),
    ] {
        assert_eq!(
            retired_pod_is_backed_up(&mut *conn, id, generation, uid).await?,
            want,
            "generation {generation}, pod {uid}"
        );
    }
    assert!(!retired_pod_is_backed_up(&mut *conn, SandboxId::new(), 1, POD_UID).await?);
    drop(conn);

    let add = |state_time_and_artifact: &str| {
        format!("{ADD_SNAPSHOT}{state_time_and_artifact}, org_id FROM sandboxes WHERE id = $1")
    };
    let pin = |artifact: &str, kind: &str| {
        format!(
            "UPDATE sandboxes SET current_local_artifact_id = {artifact},
                    current_local_artifact_kind = '{kind}',
                    current_local_artifact_origin = 'suspend' WHERE id = $1"
        )
    };
    let captured = "(SELECT local_artifact_id FROM snapshots WHERE sandbox_id = $1)";
    let sandbox = |set: &str| format!("UPDATE sandboxes SET {set} WHERE id = $1");
    let execution =
        |set: &str| format!("UPDATE sandbox_k8s_executions SET {set} WHERE sandbox_id = $1");
    let snapshot = |set: &str| format!("UPDATE snapshots SET {set} WHERE sandbox_id = $1");
    let operation = |target: &str, state: &str| {
        format!(
            "INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state)
             SELECT gen_random_uuid(), org_id, 'wake_sandbox', 'sandbox', {target}, '{state}'
               FROM sandboxes WHERE id = $1"
        )
    };
    let queued_backup = |node: &str, artifact: &str| {
        format!(
            "INSERT INTO node_local_backup_pending (node_id, sandbox_id, artifact_id, artifact_kind)
             SELECT {node}, id, {artifact}, 'full' FROM sandboxes WHERE id = $1"
        )
    };
    let cases = [
        // The current artifact, when recorded, must be the capture.
        (
            "current artifact is the capture",
            pin(captured, "full"),
            true,
        ),
        (
            "another current artifact",
            pin("gen_random_uuid()", "full"),
            false,
        ),
        ("current artifact is a disk", pin(captured, "disk"), false),
        (
            "capture of this generation",
            snapshot("generation = 1"),
            true,
        ),
        ("no wake target", sandbox("target_node_id = NULL"), true),
        // A row something else owns.
        ("restoring", sandbox("lifecycle = 'restoring'"), false),
        ("started", sandbox("lifecycle = 'started'"), false),
        ("quarantined", sandbox("lifecycle = 'quarantined'"), false),
        ("deleted", sandbox("lifecycle = 'deleted'"), false),
        ("not Kubernetes", sandbox("managed_by = 'space'"), false),
        (
            "on a node",
            sandbox("active_node_id = target_node_id"),
            false,
        ),
        ("placed", sandbox("placement = 'on_node'"), false),
        (
            "evacuation pending",
            sandbox("evacuation_restore_target = 'started'"),
            false,
        ),
        (
            "restore lease held",
            sandbox(
                "restore_lease_token = gen_random_uuid(),
                 restore_lease_expires_at = NOW() + INTERVAL '1 minute'",
            ),
            false,
        ),
        // An operation that hasn't changed the row yet.
        ("wake running", operation("'sbx_' || id", "running"), false),
        ("wake queued", operation("id::TEXT", "queued"), false),
        ("wake done", operation("'sbx_' || id", "succeeded"), true),
        (
            "another sandbox's wake",
            operation("'sbx_' || gen_random_uuid()", "running"),
            true,
        ),
        // The execution didn't end in this suspend.
        ("active execution", execution("active = TRUE"), false),
        ("replaced execution", execution("state = 'replaced'"), false),
        ("no recorded pod", execution("pod_uid = NULL"), false),
        (
            "newer execution",
            "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace,
                                                 state, active)
             VALUES ($1, 2, 'pod-g2', 'space', 'replaced', FALSE)"
                .to_owned(),
            false,
        ),
        // No complete backup of what the execution suspended with.
        ("uploading", snapshot("state = 'creating'"), false),
        ("failed", snapshot("state = 'failed'"), false),
        (
            "disk only",
            snapshot("type = 'disk', artifact_kind = 'disk'"),
            false,
        ),
        ("not a suspend", snapshot("artifact_origin = 'stop'"), false),
        (
            "no artifact identity",
            snapshot("local_artifact_id = NULL, artifact_kind = NULL, artifact_origin = NULL"),
            false,
        ),
        (
            "capture of another generation",
            snapshot("generation = 2"),
            false,
        ),
        (
            "no live location",
            "UPDATE snapshot_storage_locations SET orphaned_at = NOW()
              WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1)"
                .to_owned(),
            false,
        ),
        ("no size", snapshot("size_bytes = NULL"), false),
        ("empty", snapshot("size_bytes = 0"), false),
        // The node reports a local artifact that isn't backed up.
        (
            "another artifact queued on the wake target",
            format!(
                "WITH source AS (UPDATE snapshots SET source_node_id = NULL WHERE sandbox_id = $1)
                 {}",
                queued_backup("target_node_id", "gen_random_uuid()")
            ),
            false,
        ),
        (
            "another artifact queued on the capture's node",
            format!(
                "WITH moved AS (UPDATE sandboxes SET target_node_id = NULL WHERE id = $1)
                 {}",
                queued_backup("target_node_id", "gen_random_uuid()")
            ),
            false,
        ),
        (
            "the capture itself still queued",
            queued_backup("target_node_id", captured),
            true,
        ),
        (
            "no recorded source node",
            snapshot("source_node_id = NULL"),
            true,
        ),
        (
            "no recorded node",
            format!(
                "WITH source AS (UPDATE snapshots SET source_node_id = NULL WHERE sandbox_id = $1)
                 {}",
                sandbox("target_node_id = NULL")
            ),
            false,
        ),
        // The capture predates state the pod may hold.
        ("command after", sandbox("last_command_at = NOW()"), false),
        ("access after", sandbox("last_access_at = NOW()"), false),
        (
            "placed after",
            sandbox("placement_changed_at = NOW()"),
            false,
        ),
        ("execution after", execution("created_at = NOW()"), false),
        // Another capture that could be newer.
        (
            "newer upload",
            add("'creating', NOW(), gen_random_uuid(), 'full', 'suspend', NULL"),
            false,
        ),
        (
            "re-upload in progress",
            add(&format!(
                "'creating', NOW(), {captured}, 'full', 'suspend', NULL"
            )),
            false,
        ),
        (
            "older upload never finished",
            add(
                "'creating', NOW() - INTERVAL '65 minutes', gen_random_uuid(), 'full', 'suspend', NULL",
            ),
            false,
        ),
        (
            "newer named snapshot",
            add("'ready', NOW(), gen_random_uuid(), 'full', 'snapshot', 'named'"),
            false,
        ),
        (
            "newer failed capture",
            add("'failed', NOW(), gen_random_uuid(), 'full', 'suspend', NULL"),
            false,
        ),
        (
            "newer capture with no artifact identity",
            add("'failed', NOW(), NULL, NULL, NULL, NULL"),
            false,
        ),
        (
            "another backup of the capture records another generation",
            format!(
                "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                        artifact_kind, artifact_origin, generation, org_id)
                 SELECT gen_random_uuid(), id, 'full', 'failed', NOW(), {captured},
                        'full', 'suspend', 2, org_id
                   FROM sandboxes WHERE id = $1"
            ),
            false,
        ),
        (
            "older capture",
            add(
                "'ready', NOW() - INTERVAL '65 minutes', gen_random_uuid(), 'full', 'suspend', NULL",
            ),
            true,
        ),
    ];
    for (label, change, want) in cases {
        let mut tx = pool.begin().await?;
        let changed = sqlx::query(sqlx::AssertSqlSafe(change))
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(|error| format!("{label}: {error}"))?;
        assert_eq!(changed.rows_affected(), 1, "{label}");
        assert_eq!(
            retired_pod_is_backed_up(&mut *tx, id, 1, POD_UID).await?,
            want,
            "{label}"
        );
        tx.rollback().await?;
    }
    Ok(())
}

/// The check probes one sandbox's rows by index, however many others exist.
#[tokio::test(flavor = "current_thread")]
async fn the_evidence_query_reads_only_its_own_sandbox() -> TestResult {
    const OTHERS: i32 = 4_000;
    const MAX_BLOCKS: f64 = 60.0;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = suspended_with_backup(pool).await?;
    sqlx::query(sql!(
        "WITH others AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle,
                                    network_policy_generation)
             SELECT gen_random_uuid(), $1, $2, $3, 'suspended', 1 FROM generate_series(1, $4)
             RETURNING id
         ), executions AS (
             INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace,
                                                 state, active)
             SELECT id, 1, 'pod-' || id, 'space', 'suspended', FALSE FROM others
         ), backups AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                    artifact_kind, artifact_origin, org_id)
             SELECT gen_random_uuid(), id, 'full', 'ready', NOW(), gen_random_uuid(),
                    'full', 'suspend', $2
               FROM others
             RETURNING id
         ), operations AS (
             INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state)
             SELECT gen_random_uuid(), $2, 'wake_sandbox', 'sandbox', 'sbx_' || id, 'running'
               FROM others
         ), queued AS (
             INSERT INTO node_local_backup_pending (node_id, sandbox_id, artifact_id, artifact_kind)
             SELECT target_node_id, others.id, gen_random_uuid(), 'full'
               FROM others, sandboxes WHERE sandboxes.id = $5
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, 's3://test-bucket/' || id || '?region=us-east-1', $2 FROM backups"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(OTHERS)
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "VACUUM (ANALYZE) sandboxes, sandbox_k8s_executions, snapshots, snapshot_storage_locations,
                           public_operations, node_local_backup_pending"
    ))
    .execute(pool)
    .await?;
    let (snapshot, artifact): (Uuid, Uuid) = sqlx::query_as(sql!(
        "SELECT id, local_artifact_id FROM snapshots WHERE sandbox_id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;

    let prepare = format!(
        "PREPARE plan_under_test(uuid, bigint, text, uuid, uuid, text, text, text) AS {}",
        evidence_query()
    );
    let execute = format!(
        "EXECUTE plan_under_test('{id}', 1, '{POD_UID}', '{snapshot}', '{artifact}', \
         '{}', 'full', 'suspend')",
        SubstrateKind::Kubernetes.as_str()
    );
    for mode in PLAN_CACHE_MODES {
        let plan = explain_prepared(pool, &prepare, &execute, mode).await?;
        let (blocks, outline) = (plan.blocks_touched(), plan.outline());
        eprintln!("{mode}: {blocks} blocks:{outline}");
        assert!(
            blocks > 0.0 && blocks <= MAX_BLOCKS,
            "{mode}: {blocks} blocks:{outline}"
        );
        assert!(!outline.contains("Seq Scan"), "{mode}:{outline}");
    }
    Ok(())
}
