//! Guarded writes the cluster controller's orphaned-sandbox reconciler makes
//! to `sandboxes` once a row's pod is gone: projecting a recoverable row back
//! to `suspended`, holding an ambiguous one in `quarantined`, or giving up an
//! idle one that nothing can restart as lost (`failed`).
//!
//! Also the reconciler's candidate list ([`list_candidates_after`]), with its
//! database-clock age comparisons. Its plan read, `SELECT ... FOR UPDATE` on
//! the same guard, is [`plan`]. The reconciler
//! keeps everything around them: the transaction, the reconcile-state
//! cleanup, and the quarantine state and history rows. Each write here is one
//! statement whose CTEs also retire the active execution and reset open port
//! exposures; splitting it would change what it does.
//!
//! The classification guard fragments (`classify_guard_sql`,
//! `classify_guard_from_sql` and `classify_guard_lock_sql`) build the writes
//! here. [`plan`] spells the same guard out in each of its statements, and its
//! tests compare them with these fragments: change them together. The lost
//! outcome's own fragments (`lost_shape_sql` and `lost_idle_sql`) build both
//! [`mark_orphan_lost`] and the plan's columns for it.

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_portability::{
    orphan_recovery_revert_eligibility, started_restore_source_absent,
};
use pplx_space_sandbox_residency::node_observes_sandbox;
use pplx_space_sql_locator::sql;

pub mod node_hold;
pub mod plan;

/// Stable namespace for the per-sandbox advisory transaction lock that
/// coordinates node-state publication (`SHARED`) with orphan classification,
/// revert, and delete finalization (`EXCLUSIVE`).
pub const ORPHAN_OBSERVATION_LOCK_SEED: i64 = 847_291_653;

/// Acquire shared per-sandbox advisory transaction locks for explicit
/// reports and complete-census prune candidates in ascending [`SandboxId`]
/// order.
///
/// Node-state publication runs this in its own statement inside an open
/// transaction before locking or writing sandbox or observation rows
/// (outside a transaction, `pg_advisory_xact_lock_shared` releases as soon as
/// this statement finishes). Shared mode keeps concurrent publications
/// non-blocking and doesn't lock `sandboxes` rows against ordinary lifecycle
/// mutations, while blocking [`lock_orphan_observation`] until the publication
/// transaction finishes and making a concurrent publication wait for an
/// in-flight orphan revert or delete to finish.
///
/// The caller must pass its open transaction.
pub async fn lock_published_sandbox_observations<C>(
    tx: &mut C,
    sandbox_ids: &[SandboxId],
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if sandbox_ids.is_empty() {
        return Ok(());
    }
    let mut ordered = sandbox_ids.to_vec();
    ordered.sort_unstable();
    ordered.dedup();
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock_shared(hashtextextended(sandbox_id::text, $2))
           FROM UNNEST($1::uuid[]) WITH ORDINALITY AS ids(sandbox_id, ord)
          ORDER BY ord"
    ))
    .bind(&ordered)
    .bind(ORPHAN_OBSERVATION_LOCK_SEED)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Acquire the exclusive per-sandbox advisory transaction lock against
/// [`lock_published_sandbox_observations`].
///
/// Callers must run this in its own statement before locking `sandboxes`
/// (`FOR UPDATE OF`), both to keep lock ordering acyclic and so the following
/// `READ COMMITTED` statement snapshots `sandbox_observed_states` after any
/// concurrent publication holding the shared lock has finished.
///
/// The caller must pass its open transaction.
pub async fn lock_orphan_observation<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1::text, $2))"
    ))
    .bind(sandbox_id)
    .bind(ORPHAN_OBSERVATION_LOCK_SEED)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// The classification guard a statement here or in [`plan`] re-checks, with
/// the values it binds: the reconciler's own guard, lifecycle sets and create
/// age, converted at its call site.
///
/// Every statement that takes an `OrphanGuard` binds `$1` = sandbox id and
/// `$2` = the reconciler's stop lifecycles, then for
/// [`OrphanGuard::PodName`] `$3` = pod name, `$4` = pod UID, `$5` = the
/// live-pod lifecycles, `$6` = the pending-pod lifecycles, `$7` = the
/// create age in seconds and `$8` = the lost outcome's idle period in
/// seconds, and for [`OrphanGuard::Forgotten`] `$3` = the active-execution
/// lifecycles. Only the plan and [`mark_orphan_lost`] read `$8`.
#[derive(Debug, Clone, Copy)]
pub enum OrphanGuard<'a> {
    /// The active execution's pod was observed missing under this name and
    /// UID (`None` when the stored UID was NULL).
    PodName {
        name: &'a str,
        uid: Option<&'a PodUid>,
        live_pod_required_lifecycles: &'a [&'a str],
        pending_pod_lifecycles: &'a [&'a str],
        create_age_threshold_secs: i64,
        /// How long every activity clock must have been still before the
        /// row may be given up as lost ([`lost_idle_sql`]).
        lost_idle_secs: i64,
    },
    /// The latest execution was forgotten while the lifecycle still needs an
    /// active one.
    Forgotten {
        active_execution_required_lifecycles: &'a [&'a str],
    },
    /// The row already sits in `deleting`.
    LegacyDeleting,
}

/// What a resolution wrote: the lifecycle it left, the node it retired, and
/// whether it cleared the local-artifact marker.
#[derive(Debug, sqlx::FromRow)]
pub struct OrphanResolution {
    pub from_lifecycle: SandboxLifecycle,
    pub active_node_id: Option<NodeId>,
    clear_marker: Option<bool>,
}

impl OrphanResolution {
    pub fn clear_marker(&self) -> bool {
        self.clear_marker.unwrap_or(false)
    }
}

/// Project an orphaned row whose bytes are recoverable back to `suspended`,
/// retiring its node assignment, its active execution and its open port
/// exposures in the same statement. Returns what it wrote, or `None` when the
/// row no longer matches.
///
/// Writes an **inference**: the reconciler concluding, from a missing pod and
/// durable artifact evidence, that the sandbox is at rest. [`lock_orphan_observation`]
/// runs first in its own statement so any `present: true` node publication
/// already holding the shared lock finishes before `WITH pre` takes its
/// `READ COMMITTED` snapshot, and any publication reaching that lock afterward
/// waits until this transaction finishes. The statement then re-checks the
/// guard, restart eligibility, and that the sandbox's active node hasn't
/// reported it: that node's copy may hold writes the snapshot lacks.
/// Its first CTE locks
/// the sandbox row and, for [`OrphanGuard::PodName`], the matched execution
/// (`FOR UPDATE OF`). The other rows its predicates read, such as `snapshots`
/// and `snapshot_storage_locations`, aren't locked; the statement reads them
/// again when it runs. The caller runs it in the transaction whose plan read
/// already locked the same rows and decided the same predicates, so a re-check
/// can change the outcome only for a caller without that read, or when one of
/// those unlocked rows changed between the two statements.
///
/// The caller must pass its open transaction.
pub async fn recover_orphan_to_suspended<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    guard: &OrphanGuard<'_>,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    lock_orphan_observation(tx, sandbox_id).await?;
    let eligibility = orphan_recovery_revert_eligibility("s");
    let clear_marker = eligibility.clear_marker;
    let eligible = eligibility.eligible;
    let node_observes = node_observes_sandbox("s", "s.active_node_id");
    let guard_sql = classify_guard_sql(guard);
    let guard_from_sql = classify_guard_from_sql(guard);
    let guard_lock_sql = classify_guard_lock_sql(guard);
    let query = format!(
        "WITH pre AS (
             SELECT s.id,
                    s.lifecycle AS from_lifecycle,
                    s.active_node_id,
                    {clear_marker} AS clear_marker
               FROM {guard_from_sql}
              WHERE s.id = $1
                AND s.lifecycle <> ALL($2)
                AND {guard_sql}
                AND {eligible}
                AND NOT {node_observes}
              FOR UPDATE OF {guard_lock_sql}
         ),
         updated_sandbox AS (
             UPDATE sandboxes s
                SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    target_node_id = NULL,
                    placement_changed_at = NULL,
                    current_local_artifact_id = CASE WHEN pre.clear_marker THEN NULL ELSE s.current_local_artifact_id END,\n\
                    current_local_artifact_kind = CASE WHEN pre.clear_marker THEN NULL ELSE s.current_local_artifact_kind END,\n\
                    current_local_artifact_origin = CASE WHEN pre.clear_marker THEN NULL ELSE s.current_local_artifact_origin END
               FROM pre
              WHERE s.id = pre.id
              RETURNING s.id,
                        pre.from_lifecycle,
                        pre.active_node_id,
                        pre.clear_marker
         ),
         retired_execution AS (\n\
             UPDATE sandbox_k8s_executions e\n\
                SET active = FALSE,\n\
                    state = 'suspended',\n\
                    pod_ip = NULL,\n\
                    terminated_at = COALESCE(e.terminated_at, NOW()),\n\
                    updated_at = NOW()\n\
               FROM updated_sandbox\n\
              WHERE e.sandbox_id = updated_sandbox.id\n\
                AND e.active\n\
              RETURNING e.sandbox_id\n\
         ),
         reset_port_exposures AS (\n\
             UPDATE sandbox_port_exposures spe\n\
                SET apply_state = 'pending',\n\
                    last_applied_node_id = NULL,\n\
                    last_error = NULL,\n\
                    last_bridge_status = NULL,\n\
                    last_applied_bridge_generation = NULL,\n\
                    last_observed_at = NULL,\n\
                    updated_at = NOW()\n\
               FROM updated_sandbox\n\
              WHERE spe.sandbox_id = updated_sandbox.id\n\
                AND spe.desired_state = 'open'\n\
              RETURNING spe.sandbox_id\n\
         )
         SELECT from_lifecycle, active_node_id, clear_marker
           FROM updated_sandbox"
    );
    fetch_guarded_resolution(tx, query, sandbox_id, stop_lifecycles, guard).await
}

/// Move an orphaned row whose state is ambiguous to `quarantined`, retiring
/// its node assignment, its active execution and its open port exposures in
/// the same statement. Returns what it wrote, or `None` when the row no longer
/// matches.
///
/// Writes an **inference**: the reconciler concluding that nothing can prove
/// the sandbox recoverable. The statement re-checks the guard and that the
/// row is not eligible for recovery. Its first CTE locks the sandbox row and,
/// for [`OrphanGuard::PodName`], the matched execution (`FOR UPDATE OF`), but
/// not the snapshot rows the eligibility reads. The caller runs it in the
/// transaction whose plan read already locked the same rows, and writes the
/// quarantine rows after it. For [`OrphanGuard::LegacyDeleting`] the
/// eligibility check is `TRUE`, which the reconciler never reaches today: its
/// plan finalizes such a row's delete, or defers it while a snapshot is being
/// created.
///
/// The caller must pass its open transaction.
pub async fn quarantine_orphan<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    guard: &OrphanGuard<'_>,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let eligibility = orphan_recovery_revert_eligibility("s");
    let eligible = eligibility.eligible;
    let artifact_predicate = if matches!(guard, OrphanGuard::LegacyDeleting) {
        "TRUE".to_string()
    } else {
        format!("NOT ({eligible})")
    };
    // Retire the old node assignment along with the lifecycle flip: the pod
    // is authoritatively gone, so leaving `active_node_id` in place keeps the
    // old node eligible for the same sandbox desired state (including open
    // port exposures against a torn-down CNI netns) forever. Open port
    // exposure rows keep their `desired_state='open'` user intent and only
    // have the application observation reset, so the intent re-applies if an
    // operator later recovers the sandbox.
    let guard_sql = classify_guard_sql(guard);
    let guard_from_sql = classify_guard_from_sql(guard);
    let guard_lock_sql = classify_guard_lock_sql(guard);
    let query = format!(
        "WITH pre AS (
             SELECT s.id,
                    s.lifecycle AS from_lifecycle,
                    s.active_node_id
               FROM {guard_from_sql}
              WHERE s.id = $1
                AND s.lifecycle <> ALL($2)
                AND {guard_sql}
                AND {artifact_predicate}
              FOR UPDATE OF {guard_lock_sql}
         ),
         updated_sandbox AS (
             UPDATE sandboxes s
                SET lifecycle = 'quarantined',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    target_node_id = NULL,
                    placement_changed_at = NULL
               FROM pre
              WHERE s.id = pre.id
              RETURNING s.id,
                        pre.from_lifecycle,
                        pre.active_node_id,
                        FALSE AS clear_marker
         ),
         retired_execution AS (\n\
             UPDATE sandbox_k8s_executions e\n\
                SET active = FALSE,\n\
                    state = 'quarantined',\n\
                    pod_ip = NULL,\n\
                    terminated_at = COALESCE(e.terminated_at, NOW()),\n\
                    updated_at = NOW()\n\
               FROM updated_sandbox\n\
              WHERE e.sandbox_id = updated_sandbox.id\n\
                AND e.active\n\
              RETURNING e.sandbox_id\n\
         ),
         reset_port_exposures AS (\n\
             UPDATE sandbox_port_exposures spe\n\
                SET apply_state = 'pending',\n\
                    last_applied_node_id = NULL,\n\
                    last_error = NULL,\n\
                    last_bridge_status = NULL,\n\
                    last_applied_bridge_generation = NULL,\n\
                    last_observed_at = NULL,\n\
                    updated_at = NOW()\n\
               FROM updated_sandbox\n\
              WHERE spe.sandbox_id = updated_sandbox.id\n\
                AND spe.desired_state = 'open'\n\
              RETURNING spe.sandbox_id\n\
         )
         SELECT from_lifecycle, active_node_id, clear_marker
           FROM updated_sandbox"
    );
    fetch_guarded_resolution(tx, query, sandbox_id, stop_lifecycles, guard).await
}

/// Give up an orphaned row that nothing can restart as lost: `failed`, with
/// its node assignment, its active execution and its open port exposures
/// retired in the same statement. Returns what it wrote, or `None` when the
/// row no longer matches. Only an [`OrphanGuard::PodName`] row can be lost;
/// any other guard matches nothing.
///
/// Writes an **inference**: the reconciler concluding, from a pod the API
/// server confirmed gone, no node reporting the sandbox, no snapshot or
/// local artifact it could restart from and no activity for the idle period,
/// that the sandbox can't come back. As for [`recover_orphan_to_suspended`],
/// [`lock_orphan_observation`] runs first in its own statement, so a node
/// publication already holding the shared lock finishes before `WITH pre`
/// takes its snapshot. The statement then re-checks everything the plan
/// decided: the guard, that the row isn't recoverable, that no snapshot is
/// `creating`, that its active node doesn't report it, the lost shape
/// ([`lost_shape_sql`]) and the idle period ([`lost_idle_sql`]), each
/// activity clock on the database clock. Its first CTE locks the sandbox row
/// and the matched execution (`FOR UPDATE OF s, e`); the snapshot,
/// observation and backup-queue rows it reads aren't locked.
///
/// The row leaves the placement columns as the quarantine write does. The
/// execution is retired `forgotten`, the state the lost write-off
/// (`crate::lost::write_off_lost_sandboxes`) retires a lost sandbox's active
/// execution in: a terminal row no longer holds a placement reference to its
/// node, but an active execution still would. Open port exposures keep their
/// intent and have their application reset, as the other two writes do.
///
/// The caller must pass its open transaction.
pub async fn mark_orphan_lost<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    guard: &OrphanGuard<'_>,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    mark_orphan_lost_inner(tx, sandbox_id, stop_lifecycles, guard, false).await
}

/// Like [`mark_orphan_lost`], for a pod the apiserver explicitly confirmed
/// preempted or evicted (`DisruptionTarget=True` or `Failed` with `Preempted`
/// / `Evicted`). Preserves every safety guard (`guard_sql`, `NOT eligible` for
/// recovery, no `creating` snapshot, `NOT node_observes`, `lost_shape`, and
/// `FOR UPDATE`) while bypassing only the `lost_idle` wait so Postgres
/// transitions the row to `failed` immediately.
///
/// The caller must pass its open transaction.
pub async fn mark_orphan_preempted<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    guard: &OrphanGuard<'_>,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    mark_orphan_lost_inner(tx, sandbox_id, stop_lifecycles, guard, true).await
}

async fn mark_orphan_lost_inner<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    guard: &OrphanGuard<'_>,
    bypass_idle_gate: bool,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if !matches!(guard, OrphanGuard::PodName { .. }) {
        return Ok(None);
    }
    lock_orphan_observation(tx, sandbox_id).await?;
    let query = mark_orphan_lost_sql(guard, bypass_idle_gate);
    fetch_guarded_resolution(tx, query, sandbox_id, stop_lifecycles, guard).await
}

fn mark_orphan_lost_sql(guard: &OrphanGuard<'_>, bypass_idle_gate: bool) -> String {
    let eligible = orphan_recovery_revert_eligibility("s").eligible;
    let node_observes = node_observes_sandbox("s", "s.active_node_id");
    let lost_shape = lost_shape_sql();
    let idle_clause = if bypass_idle_gate {
        String::new()
    } else {
        format!("\n                AND {}", lost_idle_sql())
    };
    let guard_sql = classify_guard_sql(guard);
    let guard_from_sql = classify_guard_from_sql(guard);
    let guard_lock_sql = classify_guard_lock_sql(guard);
    format!(
        "WITH pre AS (
             SELECT s.id,
                    s.lifecycle AS from_lifecycle,
                    s.active_node_id
               FROM {guard_from_sql}
              WHERE s.id = $1
                AND s.lifecycle <> ALL($2)
                AND {guard_sql}
                AND NOT ({eligible})
                AND NOT EXISTS (
                    SELECT 1
                      FROM snapshots creating_snapshot
                     WHERE creating_snapshot.sandbox_id = s.id
                       AND creating_snapshot.state = 'creating'
                )
                AND NOT {node_observes}
                AND {lost_shape}{idle_clause}
              FOR UPDATE OF {guard_lock_sql}
         ),
         updated_sandbox AS (
             UPDATE sandboxes s
                SET lifecycle = 'failed',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    target_node_id = NULL,
                    placement_changed_at = NULL
               FROM pre
              WHERE s.id = pre.id
              RETURNING s.id,
                        pre.from_lifecycle,
                        pre.active_node_id,
                        FALSE AS clear_marker
         ),
         retired_execution AS (\n\
             UPDATE sandbox_k8s_executions e\n\
                SET active = FALSE,\n\
                    state = 'forgotten',\n\
                    pod_ip = NULL,\n\
                    terminated_at = COALESCE(e.terminated_at, NOW()),\n\
                    updated_at = NOW()\n\
               FROM updated_sandbox\n\
              WHERE e.sandbox_id = updated_sandbox.id\n\
                AND e.active\n\
              RETURNING e.sandbox_id\n\
         ),
         reset_port_exposures AS (\n\
             UPDATE sandbox_port_exposures spe\n\
                SET apply_state = 'pending',\n\
                    last_applied_node_id = NULL,\n\
                    last_error = NULL,\n\
                    last_bridge_status = NULL,\n\
                    last_applied_bridge_generation = NULL,\n\
                    last_observed_at = NULL,\n\
                    updated_at = NOW()\n\
               FROM updated_sandbox\n\
              WHERE spe.sandbox_id = updated_sandbox.id\n\
                AND spe.desired_state = 'open'\n\
              RETURNING spe.sandbox_id\n\
         )
         SELECT from_lifecycle, active_node_id, clear_marker
           FROM updated_sandbox"
    )
}

/// The binds of [`list_candidates_after`], in bind order: `$1` =
/// `stop_lifecycles`, `$2` = `after`, `$3` = `upper_bound`, `$4` = `limit`,
/// `$5` = `live_pod_required_lifecycles`, `$6` = `pending_pod_lifecycles`,
/// `$7` = `create_age_threshold_secs`, `$8` =
/// `active_execution_required_lifecycles`, `$9` = `managed_by`.
#[derive(Debug, Clone, Copy)]
pub struct CandidateScan<'a> {
    pub stop_lifecycles: &'a [&'a str],
    pub after: Option<SandboxId>,
    pub upper_bound: SandboxId,
    pub limit: i64,
    pub live_pod_required_lifecycles: &'a [&'a str],
    pub pending_pod_lifecycles: &'a [&'a str],
    pub create_age_threshold_secs: i64,
    pub active_execution_required_lifecycles: &'a [&'a str],
    pub managed_by: SubstrateKind,
}

/// One row of [`list_candidates_after`]: the sandbox, its lifecycle, and its
/// active execution's pod identity, with the namespace the execution recorded
/// for the pod, when it has one.
#[derive(Debug, sqlx::FromRow)]
pub struct OrphanCandidateRow {
    pub sandbox_id: SandboxId,
    pub pod_name: Option<String>,
    pub pod_namespace: Option<String>,
    pub pod_uid: Option<PodUid>,
    pub lifecycle: SandboxLifecycle,
}

/// Page the reconciler's orphan candidates after `after`, up to
/// `upper_bound`, in id order, changing nothing. Execution ages are compared
/// on the database clock.
///
/// The second predicate branch picks up "forgotten" rows: a sandbox
/// whose **most recent** execution is `state='forgotten'` (set by
/// `finish_active_execution_in(..., "forgotten")` inside
/// `forget_pod_tracking`). The "most recent" qualifier is critical:
/// if an old `forgotten` execution exists but a later execution
/// succeeded (e.g. a recovery + suspend with `state='suspended'`),
/// that newer execution carries recoverable on-disk state. Looking
/// only for *any* `forgotten` would quarantine that recoverable
/// sandbox and orphan its snapshot. Looking at the *latest*
/// execution's state is the precise orphan signal.
///
/// The final branch picks up rows stranded in `lifecycle='deleting'` by
/// the old orphan cleanup path so their durable delete claim can complete.
///
/// `s.id <= $3` bounds the sweep against new sandboxes created after
/// the high-water mark was captured; the next sweep picks them up.
pub async fn list_candidates_after(
    executor: impl Executor<'_>,
    scan: CandidateScan<'_>,
) -> Result<Vec<OrphanCandidateRow>, DbError> {
    let CandidateScan {
        stop_lifecycles,
        after,
        upper_bound,
        limit,
        live_pod_required_lifecycles,
        pending_pod_lifecycles,
        create_age_threshold_secs,
        active_execution_required_lifecycles,
        managed_by,
    } = scan;
    Ok(sqlx::query_as(sql!(
        r"
            SELECT s.id AS sandbox_id,
                   e.pod_name,
                   e.pod_namespace,
                   NULLIF(BTRIM(e.pod_uid), '') AS pod_uid,
                   s.lifecycle
            FROM sandboxes s
            LEFT JOIN sandbox_k8s_executions e
              ON e.sandbox_id = s.id AND e.active
            WHERE s.managed_by = $9
              AND s.lifecycle <> ALL($1)
              AND (
                  -- Normal: active execution observed.
                  --   Live-pod lifecycles ($5) — pod must be alive unless
                  --   a fresh materialization lease says creation/recovery
                  --   is still in flight.
                  --   Pending-pod lifecycles ($6) — pod creation may still
                  --   be in flight, so require the execution row to be
                  --   stale by $7 seconds (crashed-create signal) before
                  --   acting; younger rows are presumed healthy.
                  --   Dormant lifecycles (stopped/suspended/created) are
                  --   excluded entirely — those are intentionally-dormant
                  --   sandboxes the user can recover via `start`.
                  (e.pod_name IS NOT NULL AND (
                      (
                          s.lifecycle = ANY($5)
                          AND (
                              e.state NOT IN ('creating', 'recovering')
                              OR e.updated_at <= NOW() - ($7 * INTERVAL '1 second')
                          )
                      )
                      OR (
                          s.lifecycle = ANY($6)
                          AND e.updated_at <= NOW() - ($7 * INTERVAL '1 second')
                      )
                  ))
                  -- Forgotten: state='forgotten' is the precise orphan
                  -- signal. Uses the broader active-required set ($8)
                  -- because failed `creating`/`starting` rows must be
                  -- reachable here.
                  OR (
                      s.lifecycle = ANY($8)
                      AND EXISTS (
                          SELECT 1 FROM sandbox_k8s_executions f
                          WHERE f.sandbox_id = s.id
                            AND f.state = 'forgotten'
                            AND f.generation = (
                                SELECT MAX(generation)
                                FROM sandbox_k8s_executions
                                WHERE sandbox_id = s.id
                            )
                      )
                  )
                  OR s.lifecycle = 'deleting'
              )
              -- A node-local observed state excludes the row from every
              -- orphan path: the kube pod may be missing, but the sandbox
              -- still exists in sbx-mgr and can converge through node publish
              -- or a later wake. Deleting the stable row here would strand
              -- external references to the sandbox id. The projection GC is
              -- the authority that bounds stale observed-state rows.
              AND NOT EXISTS (
                  SELECT 1
                  FROM sandbox_observed_states sos
                  WHERE sos.sandbox_id = s.id
                    AND (
                        s.active_node_id IS NULL
                        OR sos.node_id IS NOT DISTINCT FROM s.active_node_id
                    )
              )
              AND ($2::uuid IS NULL OR s.id > $2)
              AND s.id <= $3
            ORDER BY s.id
            LIMIT $4
            "
    ))
    .bind(stop_lifecycles)
    .bind(after)
    .bind(upper_bound)
    .bind(limit)
    .bind(live_pod_required_lifecycles)
    .bind(pending_pod_lifecycles)
    .bind(create_age_threshold_secs)
    .bind(active_execution_required_lifecycles)
    .bind(managed_by)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// What, past the plan's own columns, makes an [`OrphanGuard::PodName`] row
/// one the reconciler may give up as lost, on the row aliased `s`:
///
/// - its lifecycle is one where a live pod is required (`$5`);
/// - it carries no local-artifact marker. The marker means a node published
///   local bytes for the sandbox, and a node keeps those whether or not it
///   reports the sandbox itself;
/// - its active node has no backup pending for it in
///   `node_local_backup_pending`, the node's own report of local bytes it
///   hasn't made durable. Read through the queue's key, so only the active
///   node's row counts;
/// - nothing could restart it from a snapshot without rolling it back
///   (`started_restore_source_absent`): no ready full snapshot covers its
///   activity clocks, whatever its origin. That also keeps it out of the
///   failed-restorable repair, which reverts a `failed` row only from such a
///   snapshot or a marker. The settle window is `0` because the caller
///   refuses any `creating` snapshot outright;
/// - with no active node, no node reports it at all. The node-report column
///   asks only the active node, which such a row doesn't have.
fn lost_shape_sql() -> String {
    let no_restore_source = started_restore_source_absent("s", "0");
    format!(
        "(
            s.lifecycle = ANY($5)
            AND s.current_local_artifact_id IS NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM node_local_backup_pending pending
                 WHERE pending.node_id = s.active_node_id
                   AND pending.sandbox_id = s.id
            )
            AND {no_restore_source}
            AND (
                s.active_node_id IS NOT NULL
                OR NOT EXISTS (
                    SELECT 1
                      FROM sandbox_observed_states unplaced_observation
                     WHERE unplaced_observation.sandbox_id = s.id
                )
            )
        )"
    )
}

/// TRUE when the row aliased `s` and its matched execution `e` have been idle
/// for `$8` seconds on the database clock: the last command, access and use,
/// the last lifecycle change and the execution's last update are all at
/// least that old. A clock that was never set counts as idle.
fn lost_idle_sql() -> &'static str {
    "(
        (s.last_command_at IS NULL OR s.last_command_at <= NOW() - ($8 * INTERVAL '1 second'))
        AND (s.last_access_at IS NULL OR s.last_access_at <= NOW() - ($8 * INTERVAL '1 second'))
        AND (s.last_used_at IS NULL OR s.last_used_at <= NOW() - ($8 * INTERVAL '1 second'))
        AND s.lifecycle_changed_at <= NOW() - ($8 * INTERVAL '1 second')
        AND e.updated_at <= NOW() - ($8 * INTERVAL '1 second')
    )"
}

/// The guard's lifecycle and execution predicate, on the row aliased `s` and,
/// for [`OrphanGuard::PodName`], the execution aliased `e` (see
/// [`classify_guard_from_sql`]). Bind order as on [`OrphanGuard`].
fn classify_guard_sql(guard: &OrphanGuard<'_>) -> &'static str {
    match guard {
        OrphanGuard::PodName { .. } => {
            "(
                (
                    s.lifecycle = ANY($5)
                    AND (
                        e.state NOT IN ('creating', 'recovering')
                        OR e.updated_at <= NOW() - ($7 * INTERVAL '1 second')
                    )
                )
              OR (
                  s.lifecycle = ANY($6)
                  AND e.updated_at <= NOW() - ($7 * INTERVAL '1 second')
              )
            )"
        }
        OrphanGuard::Forgotten { .. } => {
            "s.lifecycle = ANY($3)
             AND EXISTS (
                 SELECT 1
                   FROM sandbox_k8s_executions f
                  WHERE f.sandbox_id = s.id
                    AND f.state = 'forgotten'
                    AND f.generation = (
                        SELECT MAX(generation)
                          FROM sandbox_k8s_executions
                         WHERE sandbox_id = s.id
                    )
             )"
        }
        OrphanGuard::LegacyDeleting => "s.lifecycle = 'deleting'",
    }
}

/// The `FROM` items the guard reads: `sandboxes s`, joined for
/// [`OrphanGuard::PodName`] to the active execution `e` with the observed pod
/// name and UID.
fn classify_guard_from_sql(guard: &OrphanGuard<'_>) -> &'static str {
    match guard {
        OrphanGuard::PodName { .. } => {
            "sandboxes s
             JOIN sandbox_k8s_executions e
              ON e.sandbox_id = s.id
              AND e.active
              AND e.pod_name = $3
              AND NULLIF(BTRIM(e.pod_uid), '') IS NOT DISTINCT FROM $4"
        }
        OrphanGuard::Forgotten { .. } | OrphanGuard::LegacyDeleting => "sandboxes s",
    }
}

/// The `FOR UPDATE OF` targets that lock what the guard read.
fn classify_guard_lock_sql(guard: &OrphanGuard<'_>) -> &'static str {
    match guard {
        OrphanGuard::PodName { .. } => "s, e",
        OrphanGuard::Forgotten { .. } | OrphanGuard::LegacyDeleting => "s",
    }
}

async fn fetch_guarded_resolution<C>(
    tx: &mut C,
    query: String,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    guard: &OrphanGuard<'_>,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let query = sqlx::query_as::<_, OrphanResolution>(sqlx::AssertSqlSafe(sql!(query.as_str())))
        .bind(sandbox_id)
        .bind(stop_lifecycles);
    Ok(match *guard {
        OrphanGuard::PodName {
            name,
            uid,
            live_pod_required_lifecycles,
            pending_pod_lifecycles,
            create_age_threshold_secs,
            lost_idle_secs,
        } => {
            query
                .bind(name)
                .bind(uid)
                .bind(live_pod_required_lifecycles)
                .bind(pending_pod_lifecycles)
                .bind(create_age_threshold_secs)
                .bind(lost_idle_secs)
                .fetch_optional(tx.into_sqlx())
                .await?
        }
        OrphanGuard::Forgotten {
            active_execution_required_lifecycles,
        } => {
            query
                .bind(active_execution_required_lifecycles)
                .fetch_optional(tx.into_sqlx())
                .await?
        }
        OrphanGuard::LegacyDeleting => query.fetch_optional(tx.into_sqlx()).await?,
    })
}

#[cfg(test)]
mod tests;
