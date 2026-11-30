//! Differential reference query and row-seeding helpers for [`super`].

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_portability::{
    failed_repair_revert_eligibility, no_newer_full_snapshot,
    restore_retry_source_snapshot_is_current, snapshot_is_current_local_artifact,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::{POPULATION_STATEMENT_TIMEOUT, SandboxPopulationRow, sandbox_population};

/// Shared base instant for every seeded sandbox and snapshot timeline so
/// relative `Duration` offsets stay exact regardless of wall-clock spacing
/// between statements.
const FIXTURE_NOW: OffsetDateTime = match OffsetDateTime::from_unix_timestamp(1_700_000_000) {
    Ok(ts) => ts,
    Err(_) => panic!("valid unix timestamp"),
};

/// Single-lateral formulation of the population query, kept unpartitioned as
/// an independent differential oracle for [`sandbox_population`].
static REFERENCE_SANDBOX_POPULATION_QUERY: LazyLock<String> = LazyLock::new(|| {
    let marked = snapshot_is_current_local_artifact("sb", "sn");
    let retry_source = restore_retry_source_snapshot_is_current("sb", "sn");
    let newest_full = no_newer_full_snapshot("sb", "sn");
    let repair = failed_repair_revert_eligibility("sb");
    let (repairable, stale_marker) = (repair.eligible, repair.clear_marker);
    sql!(format!(
        "SELECT binding.metadata ->> 'environment' AS environment_ref,
                binding.recorded,
                sb.lifecycle,
                CASE
                    WHEN sb.lifecycle = 'deleting' THEN FALSE
                    WHEN sb.lifecycle = 'failed'
                        THEN sos.sandbox_id IS NOT NULL
                             OR (sb.managed_by = $2 AND (live.execution OR {repairable}))
                    ELSE TRUE
                END AS runnable,
                (binding.metadata IS NOT NULL
                 AND (jsonb_typeof(binding.metadata) <> 'object'
                      OR (binding.metadata ? 'environment'
                          AND jsonb_typeof(binding.metadata -> 'environment') NOT IN ('string', 'null'))))
                    AS malformed,
                COUNT(*) AS sandboxes
         FROM sandboxes sb
         LEFT JOIN sandbox_observed_states sos
                ON sos.sandbox_id = sb.id
                AND (sb.lifecycle NOT IN ('suspended', 'restoring', 'failed')
                     OR (sb.lifecycle = 'failed'
                         AND (sos.status IS DISTINCT FROM 'failed'
                              OR sos.pid IS NOT NULL
                              OR sb.active_node_id IS NOT NULL)))
         CROSS JOIN LATERAL (
             SELECT EXISTS (
                 SELECT 1 FROM sandbox_k8s_executions e
                  WHERE e.sandbox_id = sb.id AND (e.active OR e.pod_ip IS NOT NULL)
             ) AS execution
         ) live
         LEFT JOIN LATERAL (
             SELECT sn.id, sn.execution_metadata
             FROM snapshots sn
             WHERE sn.sandbox_id = sb.id
               AND sn.type = 'full'
               AND (
                   (sb.lifecycle IN ('suspended', 'restoring')
                    AND (
                        (sb.managed_by = $1 AND (
                            sb.lifecycle = 'suspended' OR {retry_source}
                        ))
                        OR (sb.managed_by = $2
                            AND sn.state = 'ready'
                            AND EXISTS (
                                SELECT 1
                                FROM snapshot_storage_locations ssl
                                WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL
                            )
                            AND (
                                (sb.evacuation_restore_target IS NOT NULL AND (
                                    {marked}
                                    OR (sb.current_local_artifact_id IS NULL AND {newest_full})
                                ))
                                OR (sb.evacuation_restore_target IS NULL
                                    AND sb.lifecycle = 'suspended'
                                    AND (
                                        {marked}
                                        OR (
                                            sb.current_local_artifact_id IS NULL
                                            AND (sb.placement_changed_at IS NULL
                                                 OR sn.timestamp >= sb.placement_changed_at)
                                        )
                                    ))
                                OR (sb.evacuation_restore_target IS NULL
                                    AND sb.lifecycle = 'restoring'
                                    AND {retry_source})
                            ))
                    ))
                   OR (sb.lifecycle = 'failed'
                       AND sb.managed_by = $2
                       AND sos.sandbox_id IS NULL
                       AND NOT live.execution
                       AND {repairable}
                       AND sn.state = 'ready'
                       AND EXISTS (
                           SELECT 1
                           FROM snapshot_storage_locations ssl
                           WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL
                       )
                       AND ({marked} OR sb.current_local_artifact_id IS NULL OR {stale_marker}))
               )
             ORDER BY sn.timestamp DESC, sn.id DESC
             LIMIT 1
         ) current_snapshot ON TRUE
         CROSS JOIN LATERAL (
             SELECT CASE
                        WHEN current_snapshot.id IS NOT NULL
                            THEN current_snapshot.execution_metadata
                        ELSE sos.execution_metadata
                    END AS metadata,
                    (current_snapshot.id IS NOT NULL OR sos.sandbox_id IS NOT NULL)
                        AS recorded
         ) binding
         WHERE sb.lifecycle <> 'deleted'
         GROUP BY 1, 2, 3, 4, 5"
    ))
});

pub(super) async fn reference_sandbox_population(
    pool: &PgPool,
) -> TestResult<Vec<SandboxPopulationRow>> {
    let rows = sqlx::query_as(sqlx::AssertSqlSafe(
        REFERENCE_SANDBOX_POPULATION_QUERY.as_str(),
    ))
    .bind(SubstrateKind::Space)
    .bind(SubstrateKind::Kubernetes)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub(super) fn sorted(mut rows: Vec<SandboxPopulationRow>) -> Vec<SandboxPopulationRow> {
    rows.sort_by(|a, b| {
        (
            &a.lifecycle,
            &a.environment_ref,
            a.recorded,
            a.runnable,
            a.malformed,
            a.sandboxes,
        )
            .cmp(&(
                &b.lifecycle,
                &b.environment_ref,
                b.recorded,
                b.runnable,
                b.malformed,
                b.sandboxes,
            ))
    });
    rows
}

pub(super) const fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

#[derive(Clone, Copy)]
pub(super) struct SandboxSeed<'a> {
    pub(super) substrate: SubstrateKind,
    pub(super) lifecycle: &'a str,
    pub(super) active_node_id: Option<NodeId>,
    pub(super) evacuation_restore_target: Option<&'a str>,
    pub(super) lifecycle_age: Duration,
    pub(super) placement_age: Option<Duration>,
    pub(super) last_command_age: Option<Duration>,
}

impl<'a> SandboxSeed<'a> {
    pub(super) const fn new(substrate: SubstrateKind, lifecycle: &'a str) -> Self {
        Self {
            substrate,
            lifecycle,
            active_node_id: None,
            evacuation_restore_target: None,
            lifecycle_age: secs(100),
            placement_age: None,
            last_command_age: None,
        }
    }

    pub(super) const fn k8s(lifecycle: &'a str) -> Self {
        Self::new(SubstrateKind::Kubernetes, lifecycle)
    }

    pub(super) const fn direct(lifecycle: &'a str) -> Self {
        Self::new(SubstrateKind::Space, lifecycle)
    }

    pub(super) const fn on_node(mut self, node: NodeId) -> Self {
        self.active_node_id = Some(node);
        self
    }

    pub(super) const fn evac(mut self, target: &'a str) -> Self {
        self.evacuation_restore_target = Some(target);
        self
    }

    pub(super) const fn lifecycle_age(mut self, age: Duration) -> Self {
        self.lifecycle_age = age;
        self
    }

    pub(super) const fn placed(mut self, age: Duration) -> Self {
        self.placement_age = Some(age);
        self
    }

    pub(super) const fn last_cmd(mut self, age: Duration) -> Self {
        self.last_command_age = Some(age);
        self
    }
}

pub(super) async fn insert_sandbox<'e>(
    exec: impl sqlx::PgExecutor<'e>,
    seed: SandboxSeed<'_>,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    let placement = if seed.active_node_id.is_some() {
        "placed"
    } else {
        "unplaced"
    };
    let lifecycle_at = FIXTURE_NOW - seed.lifecycle_age;
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             active_node_id, evacuation_restore_target,
             created_at, updated_at, lifecycle_changed_at,
             placement_changed_at, last_command_at, network_policy_generation
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10, $11, $12, 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(seed.lifecycle)
    .bind(placement)
    .bind(seed.substrate)
    .bind(seed.active_node_id)
    .bind(seed.evacuation_restore_target)
    .bind(FIXTURE_NOW - Duration::from_secs(3_600))
    .bind(lifecycle_at)
    .bind(seed.placement_age.map(|age| FIXTURE_NOW - age))
    .bind(seed.last_command_age.map(|age| FIXTURE_NOW - age))
    .execute(exec)
    .await?;
    Ok(id)
}

pub(super) async fn observe<'e, 's>(
    exec: impl sqlx::PgExecutor<'e>,
    sandbox_id: Uuid,
    node: NodeId,
    status: impl Into<Option<&'s str>>,
    pid: Option<i32>,
    metadata: Option<Value>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (
             sandbox_id, node_id, status, pid, execution_metadata
         )
         VALUES ($1, $2, $3, $4, $5)"
    ))
    .bind(sandbox_id)
    .bind(node)
    .bind(status.into())
    .bind(pid)
    .bind(metadata.map(sqlx::types::Json))
    .execute(exec)
    .await?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) struct SnapshotSeed<'a> {
    pub(super) snapshot_type: &'a str,
    pub(super) state: &'a str,
    pub(super) origin: Option<&'a str>,
    pub(super) age: Duration,
    pub(super) location: LocationState,
}

impl<'a> SnapshotSeed<'a> {
    pub(super) const fn new(
        snapshot_type: &'a str,
        state: &'a str,
        origin: Option<&'a str>,
        age: Duration,
        location: LocationState,
    ) -> Self {
        Self {
            snapshot_type,
            state,
            origin,
            age,
            location,
        }
    }
}

impl SnapshotSeed<'static> {
    pub(super) const fn ready_suspend(age: Duration) -> Self {
        Self::new("full", "ready", Some("suspend"), age, LocationState::Live)
    }

    pub(super) const fn ready_stop(age: Duration) -> Self {
        Self::new("full", "ready", Some("stop"), age, LocationState::Live)
    }

    pub(super) const fn ready_disk(age: Duration) -> Self {
        Self::new("disk", "ready", Some("stop"), age, LocationState::Live)
    }

    pub(super) const fn ready_untagged(age: Duration) -> Self {
        Self::new("full", "ready", None, age, LocationState::Live)
    }

    pub(super) const fn orphaned_suspend(age: Duration) -> Self {
        Self::new(
            "full",
            "ready",
            Some("suspend"),
            age,
            LocationState::Orphaned,
        )
    }

    pub(super) const fn unlocated_suspend(age: Duration) -> Self {
        Self::new("full", "ready", Some("suspend"), age, LocationState::None)
    }

    pub(super) const fn creating_suspend(age: Duration, location: LocationState) -> Self {
        Self::new("full", "creating", Some("suspend"), age, location)
    }

    pub(super) const fn failed_suspend(age: Duration, location: LocationState) -> Self {
        Self::new("full", "failed", Some("suspend"), age, location)
    }
}

pub(super) async fn observe_env<'e, 's>(
    exec: impl sqlx::PgExecutor<'e>,
    sandbox_id: Uuid,
    node: NodeId,
    status: impl Into<Option<&'s str>>,
    env: &str,
) -> TestResult {
    observe(exec, sandbox_id, node, status, None, env_meta(env)).await
}

pub(super) async fn insert_env_snap<'e>(
    exec: impl sqlx::PgExecutor<'e>,
    sandbox_id: Uuid,
    seed: SnapshotSeed<'_>,
    env: &str,
) -> TestResult<InsertedSnapshot> {
    insert_snapshot(exec, sandbox_id, seed, env_meta(env)).await
}

pub(super) async fn insert_env_snaps(
    tx: &mut sqlx::PgConnection,
    sandbox_id: Uuid,
    snaps: &[(SnapshotSeed<'_>, &str)],
) -> TestResult<Vec<InsertedSnapshot>> {
    let mut out = Vec::with_capacity(snaps.len());
    for &(seed, env) in snaps {
        out.push(insert_env_snap(&mut *tx, sandbox_id, seed, env).await?);
    }
    Ok(out)
}

#[derive(Clone, Copy)]
pub(super) enum LocationState {
    None,
    Live,
    Orphaned,
}

pub(super) struct InsertedSnapshot {
    pub(super) id: Uuid,
    pub(super) local_artifact_id: Option<Uuid>,
}

pub(super) async fn insert_snapshot<'e>(
    exec: impl sqlx::PgExecutor<'e>,
    sandbox_id: Uuid,
    seed: SnapshotSeed<'_>,
    metadata: Option<Value>,
) -> TestResult<InsertedSnapshot> {
    let snapshot_id = Uuid::now_v7();
    let artifact_kind = seed.origin.map(|_| seed.snapshot_type);
    let local_artifact_id = seed
        .origin
        .filter(|origin| *origin != "fork")
        .map(|_| Uuid::now_v7());
    let has_location = !matches!(seed.location, LocationState::None);
    let orphaned_at = matches!(seed.location, LocationState::Orphaned).then_some(FIXTURE_NOW);
    sqlx::query(sql!(
        "WITH inserted AS (
             INSERT INTO snapshots (
                 id, sandbox_id, type, state, artifact_origin, artifact_kind,
                 local_artifact_id, timestamp, execution_metadata
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             RETURNING id
         )
         INSERT INTO snapshot_storage_locations (
             snapshot_id, storage_connection_string, orphaned_at
         )
         SELECT id, $10, $11
           FROM inserted
          WHERE $12"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(seed.snapshot_type)
    .bind(seed.state)
    .bind(seed.origin)
    .bind(artifact_kind)
    .bind(local_artifact_id)
    .bind(FIXTURE_NOW - seed.age)
    .bind(metadata.map(sqlx::types::Json))
    .bind(format!("s3://synthetic-bucket/{snapshot_id}"))
    .bind(orphaned_at)
    .bind(has_location)
    .execute(exec)
    .await?;
    Ok(InsertedSnapshot {
        id: snapshot_id,
        local_artifact_id,
    })
}

pub(super) async fn set_marker<'e>(
    exec: impl sqlx::PgExecutor<'e>,
    sandbox_id: Uuid,
    local_artifact_id: Uuid,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(local_artifact_id)
    .execute(exec)
    .await?;
    Ok(())
}

pub(super) async fn tie_snapshot_timestamps<'e>(
    exec: impl sqlx::PgExecutor<'e>,
    source_id: Uuid,
    target_id: Uuid,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1)
          WHERE id = $2"
    ))
    .bind(source_id)
    .bind(target_id)
    .execute(exec)
    .await?;
    Ok(())
}

pub(super) async fn single_sandbox_population(
    pool: &PgPool,
    sandbox_id: Uuid,
) -> TestResult<SandboxPopulationRow> {
    let db = Db::from(pool.clone());
    let mut tx = db.begin().await?;
    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations
          WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id <> $1)"
    ))
    .bind(sandbox_id)
    .execute((&mut tx).into_sqlx())
    .await?;
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id <> $1"))
        .bind(sandbox_id)
        .execute((&mut tx).into_sqlx())
        .await?;
    let mut rows = sandbox_population(&mut tx, POPULATION_STATEMENT_TIMEOUT).await?;
    tx.rollback().await?;
    assert_eq!(rows.len(), 1, "expected 1 population row for {sandbox_id}");
    Ok(rows.pop().unwrap())
}

pub(super) async fn insert_k8s_execution<'e>(
    exec: impl sqlx::PgExecutor<'e>,
    sandbox_id: Uuid,
    generation: i64,
    active: bool,
    pod_ip: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace, active, pod_ip
         )
         VALUES ($1, $2, $3, 'synthetic', $4, $5::inet)"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(format!("pod-{sandbox_id}-{generation}"))
    .bind(active)
    .bind(pod_ip)
    .execute(exec)
    .await?;
    Ok(())
}

pub(super) fn env_meta(env: &str) -> Option<Value> {
    Some(json!({ "environment": env }))
}
