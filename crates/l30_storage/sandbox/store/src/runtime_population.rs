//! The runtime environment admin page's sandbox population: every sandbox
//! that isn't a deletion tombstone, counted by the environment binding it
//! runs or would restore with, and by lifecycle.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_portability::{
    failed_repair_revert_eligibility, no_newer_full_snapshot,
    restore_retry_source_snapshot_is_current, snapshot_is_current_local_artifact,
};
use pplx_space_sql_locator::sql;

/// Default deadline budget for runtime-environment population reads (`25s`):
/// lifts the application database role's `10s` OLTP `statement_timeout`
/// (`--app-statement-timeout` in `bootstrap-roles`) for this fleet-wide
/// aggregation while leaving `5s` margin inside `pplx-space-admin-cli`'s `30s`
/// HTTP client timeout so an overrun still surfaces as a structured API error.
pub const POPULATION_STATEMENT_TIMEOUT: Duration = Duration::from_secs(25);

/// Transaction-local `max_parallel_workers_per_gather` floor for
/// [`sandbox_population`]: lets PostgreSQL parallelize Cohort 3's hash joins
/// and sort across at least four workers instead of the default two, without
/// shrinking sessions already configured above four.
const POPULATION_MIN_PARALLEL_WORKERS_PER_GATHER: i32 = 4;

/// Transaction-local `work_mem` floor for [`sandbox_population`]: keeps
/// Cohort 3's parallel hash tables and `Sort` inside memory when the server
/// `work_mem` is still at PostgreSQL's `4MB` default, without shrinking
/// sessions already configured above `128MB`.
const POPULATION_MIN_WORK_MEM: &str = "128MB";

/// One group of [`sandbox_population`]: sandboxes with the same binding
/// record and lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct SandboxPopulationRow {
    /// The `environment` field of the binding record, unparsed.
    pub environment_ref: Option<String>,
    /// Whether a binding record exists.
    pub recorded: bool,
    /// Raw `sandboxes.lifecycle`.
    pub lifecycle: String,
    /// Whether these sandboxes can run again.
    pub runnable: bool,
    /// The binding record exists but isn't readable execution metadata.
    pub malformed: bool,
    pub sandboxes: i64,
}

/// The population statement, built once: it interpolates the shared
/// definitions of a sandbox's current local artifact, of a restore retry's
/// source and of an evacuation's newest snapshot rather than re-spelling
/// them. It approximates the restore selectors' modes from row state: a
/// Kubernetes evacuation is read off `evacuation_restore_target`, and a
/// storage location already recorded on a pod isn't visible here. `$1` and
/// `$2` are the Direct and Kubernetes `managed_by` values.
///
/// Each cohort projects narrow scalar columns (`environment_ref`, `recorded`,
/// `lifecycle`, `runnable`, `malformed`) rather than raw `execution_metadata`
/// (`jsonb`) so Cohort 3's parallel `Sort` + `Gather Merge` stays in `work_mem`
/// quicksort instead of spilling full JSONB documents to disk.
///
/// The non-`deleted` rows are partitioned into five disjoint cohorts by
/// lifecycle and substrate (`sandboxes_managed_by_check` restricts `managed_by`
/// to `$1` and `$2`) so each branch touches only the tables its binding rule
/// consults, keeps `sn.type = 'full' AND sn.state = 'ready'` at top level for
/// Kubernetes snapshot lookups (`idx_snapshots_sandbox_ready_latest_covering`),
/// and stays below PostgreSQL's join-collapse limit:
///
/// 1. Lifecycles outside `suspended`, `restoring` and `failed` read only
///    `sandbox_observed_states`, never probing `snapshots` or
///    `sandbox_k8s_executions`.
/// 2. Direct `suspended` and `restoring` rows (`managed_by = $1`) probe
///    `snapshots` alone with `LIMIT 1`: source-node Direct restore uses the
///    newest `full` snapshot regardless of upload state, and remote Direct
///    restore's `no_newer_full_snapshot` guard never falls back past that
///    newest `full` snapshot to an older `ready` one.
/// 3. Steady-state Kubernetes `suspended` rows (`evacuation_restore_target IS NULL`)
///    resolve their newest non-orphaned `ready` `full` snapshot with a
///    left-deep `LEFT JOIN snapshots ... LEFT JOIN snapshot_storage_locations`
///    and `DISTINCT ON (sb.id)` ordered by `(ssl.id IS NOT NULL) DESC,
///    sn.timestamp DESC, sn.id DESC` rather than a `LIMIT 1` lateral
///    (`idx_snapshot_storage_locations_snapshot_id_unique` keeps the storage
///    join 1:1 per snapshot): when `stopped`/`deleted` rows dominate,
///    PostgreSQL still probes `idx_snapshots_sandbox_ready_latest_covering` and
///    `idx_snapshot_storage_locations_snapshot_id_unique` per `suspended` row,
///    and when `suspended` Kubernetes rows dominate the fleet, PostgreSQL
///    switches to parallel hash joins instead of millions of random
///    nested-loop index probes.
/// 4. Kubernetes `restoring` rows and evacuating `suspended` rows evaluate
///    `no_newer_full_snapshot` and `restore_retry_source_snapshot_is_current`
///    only across that transient in-flight set, also backed by
///    `idx_snapshots_sandbox_ready_latest_covering`.
/// 5. `failed` rows check live observations first, then gate the
///    `sandbox_k8s_executions` probe, `failed_repair_revert_eligibility` and
///    repair snapshot selection behind `LIMIT 1` lateral subqueries so
///    PostgreSQL keeps their `One-Time Filter`s intact instead of pulling
///    nested `EXISTS` sublinks into the outer join graph.
static SANDBOX_POPULATION_QUERY: LazyLock<String> = LazyLock::new(|| {
    let marked = snapshot_is_current_local_artifact("sb", "sn");
    let retry_source = restore_retry_source_snapshot_is_current("sb", "sn");
    let newest_full = no_newer_full_snapshot("sb", "sn");
    let repair = failed_repair_revert_eligibility("sb");
    let (repairable, stale_marker) = (repair.eligible, repair.clear_marker);
    sql!(format!(
        "SELECT population.environment_ref,
                population.recorded,
                population.lifecycle,
                population.runnable,
                population.malformed,
                COUNT(*) AS sandboxes
         FROM (
             SELECT sos.execution_metadata ->> 'environment' AS environment_ref,
                    (sos.sandbox_id IS NOT NULL) AS recorded,
                    sb.lifecycle,
                    (sb.lifecycle <> 'deleting') AS runnable,
                    (sos.execution_metadata IS NOT NULL
                     AND (jsonb_typeof(sos.execution_metadata) <> 'object'
                          OR (sos.execution_metadata ? 'environment'
                              AND jsonb_typeof(sos.execution_metadata -> 'environment') NOT IN ('string', 'null'))))
                        AS malformed
             FROM sandboxes sb
             LEFT JOIN sandbox_observed_states sos
                    ON sos.sandbox_id = sb.id
             WHERE sb.lifecycle NOT IN ('deleted', 'suspended', 'restoring', 'failed')

             UNION ALL

             SELECT current_snapshot.execution_metadata ->> 'environment' AS environment_ref,
                    (current_snapshot.id IS NOT NULL) AS recorded,
                    sb.lifecycle,
                    TRUE AS runnable,
                    (current_snapshot.execution_metadata IS NOT NULL
                     AND (jsonb_typeof(current_snapshot.execution_metadata) <> 'object'
                          OR (current_snapshot.execution_metadata ? 'environment'
                              AND jsonb_typeof(current_snapshot.execution_metadata -> 'environment') NOT IN ('string', 'null'))))
                        AS malformed
             FROM sandboxes sb
             LEFT JOIN LATERAL (
                 -- Prevent BitmapAnd skip-scans on `idx_snapshots_state_type (state, type)`,
                 -- which has no `sandbox_id` column and otherwise scans every `full`
                 -- snapshot in the table per Direct row alongside `idx_snapshots_sandbox_id`.
                 SELECT sn.id, sn.execution_metadata
                 FROM snapshots sn
                 WHERE sn.sandbox_id = sb.id
                   AND sn.type || '' = 'full'
                   AND (sb.lifecycle = 'suspended' OR {retry_source})
                 ORDER BY sn.timestamp DESC, sn.id DESC
                 LIMIT 1
             ) current_snapshot ON TRUE
             WHERE sb.lifecycle IN ('suspended', 'restoring')
               AND sb.managed_by = $1

             UNION ALL

             (
                 SELECT DISTINCT ON (sb.id)
                        CASE
                            WHEN ssl.id IS NOT NULL
                                THEN sn.execution_metadata ->> 'environment'
                        END AS environment_ref,
                        (ssl.id IS NOT NULL) AS recorded,
                        'suspended'::text AS lifecycle,
                        TRUE AS runnable,
                        (ssl.id IS NOT NULL
                         AND sn.execution_metadata IS NOT NULL
                         AND (jsonb_typeof(sn.execution_metadata) <> 'object'
                              OR (sn.execution_metadata ? 'environment'
                                  AND jsonb_typeof(sn.execution_metadata -> 'environment') NOT IN ('string', 'null'))))
                            AS malformed
                 FROM sandboxes sb
                 LEFT JOIN snapshots sn
                   ON sn.sandbox_id = sb.id
                  AND sn.type = 'full'
                  AND sn.state = 'ready'
                  AND (
                      {marked}
                      OR (
                          sb.current_local_artifact_id IS NULL
                          AND (sb.placement_changed_at IS NULL
                               OR sn.timestamp >= sb.placement_changed_at)
                      )
                  )
                 LEFT JOIN snapshot_storage_locations ssl
                   ON ssl.snapshot_id = sn.id
                  AND ssl.orphaned_at IS NULL
                 WHERE sb.lifecycle = 'suspended'
                   AND sb.managed_by = $2
                   AND sb.evacuation_restore_target IS NULL
                 ORDER BY sb.id,
                          (ssl.id IS NOT NULL) DESC,
                          sn.timestamp DESC,
                          sn.id DESC
             )

             UNION ALL

             SELECT current_snapshot.execution_metadata ->> 'environment' AS environment_ref,
                    (current_snapshot.id IS NOT NULL) AS recorded,
                    sb.lifecycle,
                    TRUE AS runnable,
                    (current_snapshot.execution_metadata IS NOT NULL
                     AND (jsonb_typeof(current_snapshot.execution_metadata) <> 'object'
                          OR (current_snapshot.execution_metadata ? 'environment'
                              AND jsonb_typeof(current_snapshot.execution_metadata -> 'environment') NOT IN ('string', 'null'))))
                        AS malformed
             FROM sandboxes sb
             LEFT JOIN LATERAL (
                 SELECT sn.id, sn.execution_metadata
                 FROM snapshots sn
                 JOIN snapshot_storage_locations ssl
                   ON ssl.snapshot_id = sn.id
                  AND ssl.orphaned_at IS NULL
                 WHERE sn.sandbox_id = sb.id
                   AND sn.type = 'full'
                   AND sn.state = 'ready'
                   AND (
                       (sb.evacuation_restore_target IS NOT NULL
                        AND ({marked}
                             OR (sb.current_local_artifact_id IS NULL
                                 AND {newest_full})))
                       OR (sb.evacuation_restore_target IS NULL
                           AND {retry_source})
                   )
                 ORDER BY sn.timestamp DESC, sn.id DESC
                 LIMIT 1
             ) current_snapshot ON TRUE
             WHERE sb.managed_by = $2
               AND (sb.lifecycle = 'restoring'
                    OR (sb.lifecycle = 'suspended'
                        AND sb.evacuation_restore_target IS NOT NULL))

             UNION ALL

             -- A failed row's observation is evidence only while it looks live,
             -- as the repair loop reads it
             -- (`pplx_space_sandbox_store::repair::failed_repair_row_state_guards`):
             -- a status other than failed, a pid, or a sandbox still assigned
             -- to a node. Without a live observation, an active execution or
             -- one still holding a pod IP keeps a Kubernetes sandbox runnable
             -- without a binding record; otherwise only repair-eligible
             -- Kubernetes rows resolve a durable suspend snapshot.
             SELECT chosen.metadata ->> 'environment' AS environment_ref,
                    (current_snapshot.id IS NOT NULL OR sos.sandbox_id IS NOT NULL) AS recorded,
                    sb.lifecycle,
                    (sos.sandbox_id IS NOT NULL
                     OR live_execution.present IS NOT NULL
                     OR COALESCE(repair.eligible, FALSE)) AS runnable,
                    (chosen.metadata IS NOT NULL
                     AND (jsonb_typeof(chosen.metadata) <> 'object'
                          OR (chosen.metadata ? 'environment'
                              AND jsonb_typeof(chosen.metadata -> 'environment') NOT IN ('string', 'null'))))
                        AS malformed
             FROM sandboxes sb
             LEFT JOIN sandbox_observed_states sos
                    ON sos.sandbox_id = sb.id
                   AND (sos.status IS DISTINCT FROM 'failed'
                        OR sos.pid IS NOT NULL
                        OR sb.active_node_id IS NOT NULL)
             LEFT JOIN LATERAL (
                 SELECT TRUE AS present
                 FROM sandbox_k8s_executions e
                 WHERE sb.managed_by = $2
                   AND sos.sandbox_id IS NULL
                   AND e.sandbox_id = sb.id
                   AND (e.active OR e.pod_ip IS NOT NULL)
                 LIMIT 1
             ) live_execution ON TRUE
             LEFT JOIN LATERAL (
                 SELECT ({repairable}) AS eligible
                 WHERE sb.managed_by = $2
                   AND sos.sandbox_id IS NULL
                   AND live_execution.present IS NULL
                 LIMIT 1
             ) repair ON TRUE
             LEFT JOIN LATERAL (
                 SELECT ({stale_marker}) AS clear
                 WHERE repair.eligible IS TRUE
                 LIMIT 1
             ) stale_marker ON TRUE
             LEFT JOIN LATERAL (
                 SELECT sn.id, sn.execution_metadata
                 FROM snapshots sn
                 JOIN snapshot_storage_locations ssl
                   ON ssl.snapshot_id = sn.id
                  AND ssl.orphaned_at IS NULL
                 WHERE repair.eligible IS TRUE
                   AND sn.sandbox_id = sb.id
                   AND sn.type = 'full'
                   AND sn.state = 'ready'
                   AND ({marked}
                        OR sb.current_local_artifact_id IS NULL
                        OR stale_marker.clear)
                 ORDER BY sn.timestamp DESC, sn.id DESC
                 LIMIT 1
             ) current_snapshot ON TRUE
             CROSS JOIN LATERAL (
                 SELECT CASE
                            WHEN current_snapshot.id IS NOT NULL
                                THEN current_snapshot.execution_metadata
                            ELSE sos.execution_metadata
                        END AS metadata
             ) chosen
             WHERE sb.lifecycle = 'failed'
         ) population
         GROUP BY 1, 2, 3, 4, 5"
    ))
});

/// Count every sandbox that isn't a deletion tombstone by environment binding
/// and lifecycle inside the caller's open transaction `tx`.
///
/// A suspended or restoring sandbox runs on whatever its snapshot was
/// captured with, so its binding comes from the snapshot its substrate's
/// restore would pick:
///
/// * **Direct** (`direct_restore_candidates_for_mode`) restores from the
///   artifact its source node holds, so it takes the newest full snapshot in
///   any upload state, or, for a restoring sandbox, the newest from before the
///   restore began, by the shared retry-source rule.
/// * **Kubernetes** (`selected_suspend_restore_storage_uri`) restores from a
///   durable copy, so it takes the newest `ready` full snapshot with a live
///   storage location. While a node drain evacuates the sandbox, that's the
///   one holding its current local artifact, or, with no artifact marker,
///   the newest full snapshot. Otherwise a suspended sandbox takes the one
///   holding its current local artifact, or, with no marker, one taken since
///   its last placement, and a restoring sandbox takes the retry source.
///
/// A failed sandbox whose observation looks live, as the repair loop reads
/// it (a status other than `failed`, a pid, or the sandbox still assigned to
/// a node), is bound by that observation, and can run. One with a live
/// Kubernetes execution but no such observation can run too, and has no
/// record. Otherwise, a failed Kubernetes sandbox the repair loop can revert
/// to `suspended` (`failed_repair_revert_eligibility`) is bound by the
/// snapshot it would then restore from: its newest ready full snapshot with a
/// live storage location, the marked one if a current backup holds its marker.
/// Placement freshness doesn't apply: a failed transition leaves its placement
/// stamps unreliable. Any other failed sandbox can't run again and has no
/// record. The repair loop's age and restore-lease guards aren't modelled, so
/// this can count as runnable a row the loop would still skip, which only asks
/// for `strand` more often.
///
/// A suspended or restoring sandbox with no such snapshot has no restore
/// source and counts as unrecorded. Every other sandbox's binding comes from
/// the execution metadata its node last published. Unbound records (legacy
/// work) aren't attributed to an environment here: that needs the
/// legacy-equivalence rule, which only a node's compiled catalog can apply.
///
/// Sets transaction-local `statement_timeout` to `statement_timeout` (clamped
/// to at least `1ms` so [`Tx::set_local_statement_timeout`] never sees a
/// zero-millisecond duration) and raises transaction-local
/// `max_parallel_workers_per_gather` and `work_mem` to at least `4` and
/// `128MB` for the rest of `tx` (or until an enclosing savepoint rolls back).
/// Pass a read-only transaction from [`pplx_space_postgres_pool::Db::begin_snapshot`]
/// with no prior writes or row locks so PostgreSQL can launch parallel workers
/// and session settings never leak back to the pool.
pub async fn sandbox_population(
    tx: &mut Tx<'_>,
    statement_timeout: Duration,
) -> Result<Vec<SandboxPopulationRow>, DbError> {
    tx.set_local_statement_timeout(statement_timeout.max(Duration::from_millis(1)))
        .await?;
    sqlx::query(sql!(
        "SELECT set_config(
                    'max_parallel_workers_per_gather',
                    GREATEST(current_setting('max_parallel_workers_per_gather')::int, $1)::text,
                    TRUE
                ),
                CASE
                    WHEN pg_size_bytes(current_setting('work_mem')) < pg_size_bytes($2)
                        THEN set_config('work_mem', $2, TRUE)
                    ELSE current_setting('work_mem')
                END"
    ))
    .bind(POPULATION_MIN_PARALLEL_WORKERS_PER_GATHER)
    .bind(POPULATION_MIN_WORK_MEM)
    .execute((&mut *tx).into_sqlx())
    .await?;
    Ok(
        sqlx::query_as(sqlx::AssertSqlSafe(SANDBOX_POPULATION_QUERY.as_str()))
            .bind(SubstrateKind::Space)
            .bind(SubstrateKind::Kubernetes)
            .fetch_all((&mut *tx).into_sqlx())
            .await?,
    )
}

#[cfg(test)]
async fn sandbox_population_snapshot(
    db: &pplx_space_postgres_pool::Db,
) -> Result<Vec<SandboxPopulationRow>, DbError> {
    let mut tx = db.begin_snapshot().await?;
    let rows = sandbox_population(&mut tx, POPULATION_STATEMENT_TIMEOUT).await?;
    tx.commit().await?;
    Ok(rows)
}

#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod tests;
