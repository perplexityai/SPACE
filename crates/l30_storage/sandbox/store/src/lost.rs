//! Guarded writes, and the give-up's candidate lock, for sandboxes given up
//! as lost because the node holding their only copy is gone, and the scan
//! that finds the `started` ones ([`started_lost_candidates`]).

use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sandbox_portability::{
    inflight_suspend_upload_from_other_node_exists, rollback_marker_suspend_backup_matches,
    snapshot_durable_for_source_release, started_restore_source_absent,
};
use pplx_space_sandbox_residency::{
    active_execution_bound_elsewhere, active_inflight_start_execution_exists,
};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

/// Quiet period a same-node `creating` snapshot row must have sat without a
/// worker heartbeat (`COALESCE(last_attempt_at, timestamp)`) before the
/// mark-lost give-up treats it as provably dead. EC2 `terminated` already
/// proves the upload *worker* died with the instance — what it cannot bound
/// is a `FinalizeArtifactBackup(READY)` RPC that left the node before the
/// instance died and is still queued in the API path with all bytes already
/// durable in S3. Such an RPC lives for seconds (gRPC deadline), so ten
/// quiet minutes is overwhelmingly past it: a row still inside the window
/// defers the flip (the sandbox stays parked and the next ticks re-check);
/// one quiet for longer can no longer become `ready` and is finalized
/// `failed` so the reap converges.
pub const DEAD_UPLOAD_SETTLE: Duration = Duration::from_mins(10);

/// A `started` Kubernetes sandbox whose recovery failed on a source node that
/// may be gone, from [`started_lost_candidates`].
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct StartedLostCandidate {
    #[sqlx(rename = "id")]
    pub sandbox_id: SandboxId,
    /// The active `recovery_failed` execution's generation.
    pub generation: i64,
    /// The source node, `sandboxes.active_node_id`.
    pub active_node_id: NodeId,
    /// Whether the source node's `nodes` row still exists.
    pub node_row_exists: bool,
    pub k8s_node_name: Option<String>,
    pub k8s_node_uid: Option<String>,
}

/// One keyset page, ordered by id, of the candidates for
/// [`mark_started_lost`]: at most `limit` rows strictly after `after`
/// (`None` starts a scan), each with its source node's `nodes` and
/// `node_k8s` identity when those rows exist. `dead_upload_settle` is the
/// settle window of [`started_restore_source_absent`].
///
/// The execution must track no pod. A recovery that materialized a
/// replacement pod records its identity before the pod's placement moves
/// `active_node_id`, so a tracked pod may be live on another node; the
/// failed-recovery convergence likewise waits for an authoritative absence
/// check to clear it.
///
/// A sandbox whose source node is in any drain phase is left to `node_drain`
/// and `drained_node_terminator`, which own residents of a drained node. The
/// restore-source condition is the one the flip re-checks
/// ([`started_restore_source_absent`]).
///
/// A plain read; the settle window compares with `NOW()`, so it reads the
/// clock of the executor's transaction.
pub async fn started_lost_candidates(
    executor: impl Executor<'_>,
    after: Option<SandboxId>,
    limit: u32,
    dead_upload_settle: Duration,
) -> Result<Vec<StartedLostCandidate>, DbError> {
    /// Built once: every input is a literal or a bind placeholder.
    static LIST_CANDIDATES: LazyLock<String> = LazyLock::new(|| {
        let no_restore_source = started_restore_source_absent("s", "$4");
        sql!(
            format!(
                "SELECT s.id,
                        e.generation,
                        s.active_node_id,
                        n.id IS NOT NULL AS node_row_exists,
                        nk.k8s_node_name,
                        nk.k8s_node_uid
                   FROM sandboxes s
                   JOIN sandbox_k8s_executions e
                     ON e.sandbox_id = s.id
                    AND e.active
                    AND e.state = 'recovery_failed'
                    AND NULLIF(BTRIM(e.pod_uid), '') IS NULL
                    AND e.pod_ip IS NULL
                    AND e.k8s_node_name IS NULL
                   LEFT JOIN nodes n ON n.id = s.active_node_id
                   LEFT JOIN node_k8s nk ON nk.node_id = n.id
                  WHERE s.managed_by = $1
                    AND s.lifecycle = 'started'
                    AND s.active_node_id IS NOT NULL
                    AND (n.id IS NULL OR (n.managed_by = $1 AND n.drain_phase IS NULL))
                    AND ($2::UUID IS NULL OR s.id > $2)
                    AND {no_restore_source}
                  ORDER BY s.id
                  LIMIT $3"
            )
            .as_str()
        )
    });
    Ok(
        sqlx::query_as(sqlx::AssertSqlSafe(LIST_CANDIDATES.as_str()))
            .bind(SubstrateKind::Kubernetes)
            .bind(after)
            .bind(i64::from(limit))
            .bind(dead_upload_settle.as_secs().cast_signed())
            .fetch_all(executor.into_sqlx())
            .await?,
    )
}

/// The guarded flip of `sandboxes` from `started` to `failed`. Returns
/// whether the row flipped.
///
/// Every condition the give-up decided on is re-checked in the `WHERE`: the
/// row is still a `started` Kubernetes sandbox on `source_node_id`, its active
/// execution is still the `recovery_failed` one at `generation` (a wake that
/// re-armed it to `recovering`, or replaced it, refuses) and still tracks no
/// pod, and no snapshot
/// could restore it without a rollback ([`started_restore_source_absent`],
/// with `dead_upload_settle` as its settle window).
///
/// The caller owns everything around it: the sandbox row lock, the re-check
/// that the node is still gone, and, in the same transaction, the write-off:
/// `pplx_space_snapshot_store::lost::fail_quiet_full_uploads_from_node`, then
/// [`write_off_lost_sandboxes`].
///
/// The caller must pass its open transaction.
pub async fn mark_started_lost<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    source_node_id: NodeId,
    generation: i64,
    dead_upload_settle: Duration,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    /// Built once: every input is a literal or a bind placeholder.
    static MARK_STARTED_LOST: LazyLock<String> = LazyLock::new(|| {
        let no_restore_source = started_restore_source_absent("s", "$4");
        sql!(
            format!(
                "UPDATE sandboxes s
                    SET lifecycle = 'failed'
                  WHERE s.id = $1
                    AND s.managed_by = $5
                    AND s.lifecycle = 'started'
                    AND s.active_node_id = $2
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions e
                         WHERE e.sandbox_id = s.id
                           AND e.active
                           AND e.state = 'recovery_failed'
                           AND e.generation = $3
                           AND NULLIF(BTRIM(e.pod_uid), '') IS NULL
                           AND e.pod_ip IS NULL
                           AND e.k8s_node_name IS NULL
                    )
                    AND {no_restore_source}"
            )
            .as_str()
        )
    });
    let flipped = sqlx::query(sqlx::AssertSqlSafe(MARK_STARTED_LOST.as_str()))
        .bind(sandbox_id)
        .bind(source_node_id)
        .bind(generation)
        .bind(dead_upload_settle.as_secs().cast_signed())
        .bind(SubstrateKind::Kubernetes)
        .execute(tx.into_sqlx())
        .await?
        .rows_affected();
    Ok(flipped == 1)
}

/// What [`roll_back_started_to_suspend`] rolled a lost started sandbox back
/// to, for the event and log that record the rollback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LostStartedRollback {
    /// When the suspend snapshot the sandbox now restores from was taken.
    pub snapshot_timestamp: OffsetDateTime,
    /// The latest of `last_command_at` and `last_access_at` before the
    /// rollback: activity after `snapshot_timestamp` up to here is what died
    /// with the node. `None` when neither clock was set.
    pub last_activity_at: Option<OffsetDateTime>,
}

impl LostStartedRollback {
    /// Seconds of activity after the snapshot that died with the node, or
    /// `None` when neither activity clock was set.
    pub fn lost_window_secs(&self) -> Option<u64> {
        self.last_activity_at.map(|last| {
            (last - self.snapshot_timestamp)
                .whole_seconds()
                .max(0)
                .unsigned_abs()
        })
    }
}

/// The guarded rollback of a lost `started` sandbox to `suspended` on the
/// durable copy of the suspend it last woke from. Returns what it rolled back
/// to, or `None` when a guard refused.
///
/// Same guards as [`mark_started_lost`], plus a marker snapshot that matches
/// [`rollback_marker_suspend_backup_matches`], chosen once in `pre`. The
/// write mirrors the drain's pod-less revert: `suspended`, unplaced, no
/// target node, `placement_changed_at` cleared, and the marker kept, so the
/// next wake restores exactly that artifact.
///
/// `last_command_at` and `last_access_at` are moved back to the snapshot's
/// timestamp when they are past it (NULL stays NULL), so started recovery's
/// stale guard accepts the marker again if the re-woken pod is lost before
/// any new activity. `last_used_at` is left alone: idle timers read it.
///
/// The caller owns the sandbox row lock, the re-check that the node is
/// still gone, and, in the same transaction, failing the gone node's quiet
/// uploads and retiring the executions, backup-queue rows and port
/// exposures.
///
/// The caller must pass its open transaction.
pub async fn roll_back_started_to_suspend<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    source_node_id: NodeId,
    generation: i64,
    dead_upload_settle: Duration,
) -> Result<Option<LostStartedRollback>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    /// Built once: every input is a literal or a bind placeholder.
    static ROLL_BACK_STARTED: LazyLock<String> = LazyLock::new(|| {
        let no_restore_source = started_restore_source_absent("s", "$4");
        let marker = rollback_marker_suspend_backup_matches("s");
        sql!(
            format!(
                "WITH pre AS (
                     SELECT s.id,
                            NULLIF(
                                GREATEST(
                                    COALESCE(s.last_command_at, '-infinity'::timestamptz),
                                    COALESCE(s.last_access_at, '-infinity'::timestamptz)
                                ),
                                '-infinity'::timestamptz
                            ) AS last_activity_at,
                            marker.timestamp AS marker_timestamp
                       FROM sandboxes s
                       CROSS JOIN LATERAL (
                           SELECT sn.timestamp
                             FROM snapshots sn
                             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                            WHERE {marker}
                            ORDER BY sn.timestamp DESC, sn.id DESC
                            LIMIT 1
                       ) marker
                      WHERE s.id = $1
                 )
                 UPDATE sandboxes s
                    SET lifecycle = 'suspended',
                        placement = 'unplaced',
                        active_node_id = NULL,
                        command_ready_pending = FALSE,
                        target_node_id = NULL,
                        placement_changed_at = NULL,
                        last_command_at = CASE
                            WHEN s.last_command_at > pre.marker_timestamp
                                THEN pre.marker_timestamp
                            ELSE s.last_command_at
                        END,
                        last_access_at = CASE
                            WHEN s.last_access_at > pre.marker_timestamp
                                THEN pre.marker_timestamp
                            ELSE s.last_access_at
                        END
                   FROM pre
                  WHERE s.id = pre.id
                    AND s.managed_by = $5
                    AND s.lifecycle = 'started'
                    AND s.active_node_id = $2
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions e
                         WHERE e.sandbox_id = s.id
                           AND e.active
                           AND e.state = 'recovery_failed'
                           AND e.generation = $3
                           AND NULLIF(BTRIM(e.pod_uid), '') IS NULL
                           AND e.pod_ip IS NULL
                           AND e.k8s_node_name IS NULL
                    )
                    AND {no_restore_source}
                  RETURNING pre.marker_timestamp,
                    pre.last_activity_at"
            )
            .as_str()
        )
    });
    let row: Option<(OffsetDateTime, Option<OffsetDateTime>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(ROLL_BACK_STARTED.as_str()))
            .bind(sandbox_id)
            .bind(source_node_id)
            .bind(generation)
            .bind(dead_upload_settle.as_secs().cast_signed())
            .bind(SubstrateKind::Kubernetes)
            .fetch_optional(tx.into_sqlx())
            .await?;
    Ok(row.map(
        |(snapshot_timestamp, last_activity_at)| LostStartedRollback {
            snapshot_timestamp,
            last_activity_at,
        },
    ))
}

/// Drop `node_local_backup_pending` rows for `sandbox_id` on the gone
/// `node_id`, in the lost-started rollback's transaction. The node can no
/// longer upload what they name, and the rolled-back row restores from the
/// marker's durable copy instead.
///
/// The caller must pass its open transaction.
pub async fn drop_rolled_back_backup_pending<C>(
    tx: &mut C,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "DELETE FROM node_local_backup_pending
          WHERE node_id = $1 AND sandbox_id = $2"
    ))
    .bind(node_id)
    .bind(sandbox_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Whether `node_id` or `sandbox_id`'s runtime on it has reported within
/// `grace` of the database clock: a node-state publication refreshed the
/// node's status snapshot, or a publication from that node changed the
/// sandbox's observed state. Positive evidence that the node is alive, which
/// the absence checks can't rule out. Both rows cascade with the node row, so
/// a deleted node row has none. Two primary-key reads
/// (`node_status_snapshots_pkey`, `sandbox_observed_states_pkey`).
pub async fn source_reported_within(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    node_id: NodeId,
    grace: Duration,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
                    SELECT 1 FROM node_status_snapshots
                     WHERE node_id = $2
                       AND reachable
                       AND observed_at > NOW() - make_interval(secs => $3::BIGINT)
                ) OR EXISTS (
                    SELECT 1 FROM sandbox_observed_states
                     WHERE sandbox_id = $1
                       AND node_id = $2
                       AND observed_at > NOW() - make_interval(secs => $3::BIGINT)
                )"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(grace.as_secs().cast_signed())
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Unplace sandboxes just flipped to `failed` as lost: `unplaced` with no
/// `active_node_id`, so the rows stop pinning the gone node. `target_node_id`
/// is kept as the last place the sandbox lived, and `placement_changed_at`
/// isn't bumped, since it tracks placement for snapshot freshness and the
/// rows are terminal.
///
/// Guarded only by `lifecycle = 'failed'`: the caller flips the rows in the
/// same transaction and holds their locks.
async fn release_lost_placement<C>(
    tx: &mut C,
    node_id: NodeId,
    ids: &[SandboxId],
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement = 'unplaced',
                active_node_id = NULL
          WHERE id = ANY($1)
            AND lifecycle = 'failed'
            AND (active_node_id IS NULL OR active_node_id = $2)"
    ))
    .bind(ids)
    .bind(node_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Clean up after `ids` were flipped to `failed` in this transaction because
/// `node_id` is gone. Run it after the flip, in the flip's transaction, and
/// after `pplx_space_snapshot_store::lost::fail_quiet_full_uploads_from_node`
/// has failed the node's dead uploads.
///
/// - **The backup queue.** A gone node sends no census to replace its
///   `node_local_backup_pending` set, and the table's only foreign key is on
///   `sandbox_id`, so the rows would stay until the sandbox row is deleted.
///   Scoped to `node_id`: a sandbox can hold a queue row on a live node too,
///   and that row is the live node's pending work. Lock order is
///   sandboxes-then-queue, while the census publish takes the queue row first;
///   that can only deadlock against a census from the gone node itself.
/// - **Executions.** The active execution is written off as `forgotten`, the
///   pod-tracking write-off state: its pod, if one ran, died with the node.
/// - **Placement.** Released through `release_lost_placement`, so the row
///   stops pinning the gone node.
///
/// Port exposures are left alone: re-queueing them for a terminal sandbox
/// would only create work that can never apply.
///
/// The caller must pass its open transaction.
pub async fn write_off_lost_sandboxes<C>(
    tx: &mut C,
    node_id: NodeId,
    ids: &[SandboxId],
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "DELETE FROM node_local_backup_pending
          WHERE node_id = $1 AND sandbox_id = ANY($2)"
    ))
    .bind(node_id)
    .bind(ids)
    .execute((&mut *tx).into_sqlx())
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET active = FALSE, state = 'forgotten', pod_ip = NULL,
                terminated_at = COALESCE(terminated_at, NOW()), updated_at = NOW()
          WHERE sandbox_id = ANY($1) AND active
            AND (k8s_node_name IS NULL OR EXISTS (
                SELECT 1 FROM node_k8s nk
                 WHERE nk.node_id = $2 AND nk.k8s_node_name = sandbox_k8s_executions.k8s_node_name
            ))"
    ))
    .bind(ids)
    .bind(node_id)
    .execute((&mut *tx).into_sqlx())
    .await?;
    release_lost_placement(&mut *tx, node_id, ids).await?;
    let slot_cleanup_ids: Vec<SandboxId> = sqlx::query_scalar(sql!(
        "SELECT s.id FROM sandboxes s
          WHERE s.id = ANY($1) AND s.lifecycle = 'failed' AND s.active_node_id IS NULL
            AND NOT EXISTS (
                SELECT 1 FROM sandbox_k8s_executions e WHERE e.sandbox_id = s.id AND e.active
            )"
    ))
    .bind(ids)
    .fetch_all((&mut *tx).into_sqlx())
    .await?;
    pplx_space_cluster_pool::WarmPoolStore::delete_claimed_slots_for_retired_executions(
        tx,
        &slot_cleanup_ids,
    )
    .await?;
    Ok(())
}

/// `$1` = node id, `$2` = the kube uid observed at the EC2 cross-check,
/// `$3` = the candidate ids the caller has already `FOR UPDATE`-claimed in
/// the same transaction (only those may flip — see the inline comment),
/// `$4` = the [`DEAD_UPLOAD_SETTLE`] quiet seconds for same-node
/// `creating` rows, `$5` = [`SubstrateKind::Kubernetes`]. Mark-lost give-up for the
/// KubeNodeGone recovery: flips every `suspended` sandbox pinned to the node
/// via `target_node_id` that has no recoverable copy anywhere to
/// `lifecycle = 'failed'`, returning the flipped ids.
///
/// The caller has already confirmed the node's backing EC2 instance is
/// **terminated**. That premise drives the two deliberate differences from
/// the drain's per-sandbox [`crate::drain::mark_sandbox_lost_query`]:
///
/// * No on-node `ArtifactMissing` probe precedes the flip — none is possible
///   (there is no node to ask) and none is needed: the local artifact died
///   with the instance, so "no durable snapshot" alone proves
///   unrecoverability.
/// * The in-flight-upload veto is scoped to uploads from **other** nodes
///   ([`inflight_suspend_upload_from_other_node_exists`]) instead of the
///   node-agnostic check: an upload still `creating` from the terminated
///   node can never finalize (the upload worker and its staged copies died
///   with the box), and letting that dead row veto the flip would re-create
///   the permanent park this give-up exists to break. An upload from any
///   still-live node may yet finalize `ready`, so it still vetoes.
///
/// The portability test is the same marker-aware
/// [`snapshot_durable_for_source_release`] the snapshot guard and
/// `mark_sandbox_lost_query` use, so "blocks the reap" and "eligible for
/// give-up" can't drift: a durably-portable suspended sandbox neither blocks
/// nor is flipped; a local-only one both blocks and (here) is flipped.
/// Mid-flight rows (`suspending` / `restoring`) are deliberately out of
/// scope — they keep blocking and stay parked for their own sweepers.
///
/// The `EXISTS` guards re-check the node's `drained` + Kubernetes-managed
/// phase under the v1 engine (`drain_engine IS NULL`: a v2 drain's node, or
/// one under an engine this build doesn't know, is never v1's to give up)
/// and the `node_k8s.k8s_node_uid` identity (`IS NOT DISTINCT FROM $2`)
/// **inside the UPDATE**, mirroring the terminator's
/// `drained_node::delete_if_orphan`: a same-name kube replacement or an
/// admin undrain that lands after the EC2
/// cross-check makes this match nothing, so the terminal flip can never
/// outlive the observation that justified it.
///
/// **These guards alone are snapshot reads, not serialization.** Unlike the
/// hard-DELETE — which modifies the `nodes` row itself and therefore
/// serializes on its row lock — this UPDATE only reads `nodes` / `node_k8s`,
/// so an undrain or uid bump committing concurrently would be invisible to
/// the statement snapshot. The caller (the terminator's
/// `NodeDbStore::mark_unrecoverable_sandboxes_lost`) closes that hole by
/// `FOR SHARE`-locking and re-checking both guard rows in the same
/// transaction before running this statement; run it only under that
/// protocol.
pub fn mark_unrecoverable_sandboxes_lost_query() -> String {
    let durable = snapshot_durable_for_source_release("sandboxes");
    let inflight_from_other_node =
        inflight_suspend_upload_from_other_node_exists("sandboxes", "$1");
    let bound_elsewhere = active_execution_bound_elsewhere("sandboxes", "$1");
    format!(
        "UPDATE sandboxes
            SET lifecycle = 'failed'
          WHERE lifecycle = 'suspended'
            AND target_node_id = $1
            AND (sandboxes.active_node_id IS NULL OR sandboxes.active_node_id = $1)
            -- Settle guard on same-node creating uploads ($4 = quiet
            -- seconds, see DEAD_UPLOAD_SETTLE): EC2 'terminated' proves the
            -- worker is dead but not that a READY finalize for already-
            -- durable bytes isn't still in the API path. A row heartbeated
            -- (or created) inside the window defers the flip; the sandbox
            -- keeps blocking the reap and later ticks re-check.
            AND NOT EXISTS (
                SELECT 1 FROM snapshots sn
                 WHERE sn.sandbox_id = sandboxes.id
                   AND sn.source_node_id = $1
                   AND sn.type = 'full'
                   AND sn.state = 'creating'
                   AND COALESCE(sn.last_attempt_at, sn.timestamp)
                       >= NOW() - make_interval(secs => $4::BIGINT)
            )
            -- Only rows the caller FOR UPDATE-claimed may flip. Under READ
            -- COMMITTED the claim only fences rows that matched at its own
            -- snapshot; without this restriction a row entering the
            -- candidate set between the claim and this statement would flip
            -- un-fenced, re-opening the FK-lock race with a concurrent
            -- BeginArtifactBackup insert. Late arrivals wait for the next
            -- tick's claim instead.
            AND id = ANY($3)
            AND NOT {durable}
            AND NOT {inflight_from_other_node}
            AND NOT {bound_elsewhere}
            AND EXISTS (
                SELECT 1 FROM nodes
                WHERE id = $1 AND drain_phase = 'drained' AND managed_by = $5
                  AND drain_engine IS NULL
            )
            AND EXISTS (
                SELECT 1 FROM node_k8s
                WHERE node_id = $1
                  AND k8s_node_uid IS NOT DISTINCT FROM $2
            )
          RETURNING id"
    )
}

/// `$1` = node id. Built once: the fragment is
/// [`snapshot_durable_for_source_release`] over a fixed alias.
///
/// The durability check is wrapped in a scalar subquery, `NOT (SELECT …)`: a
/// bare `NOT EXISTS` is pullable, and the planner may realise it as a hash or
/// merge anti-join over the whole `snapshots` ⋈ `snapshot_storage_locations`
/// product. Inside a scalar subquery it stays a per-row `SubPlan`, whose
/// `sn.sandbox_id = s.id` makes each execution an index probe. `FOR UPDATE`
/// locks the rows of its own `FROM` list only, so it locks `sandboxes` rows and
/// nothing else: the durability check is a sublink.
static LOCK_UNRECOVERABLE_CANDIDATES: LazyLock<String> = LazyLock::new(|| {
    let durable = snapshot_durable_for_source_release("s");
    let bound_elsewhere = active_execution_bound_elsewhere("s", "$1");
    sql!(format!(
        "SELECT s.id
           FROM sandboxes s
          WHERE s.lifecycle = 'suspended'
            AND s.target_node_id = $1
            AND (s.active_node_id IS NULL OR s.active_node_id = $1)
            AND NOT (SELECT {durable})
            AND NOT (SELECT {bound_elsewhere})
          ORDER BY s.id
          FOR UPDATE"
    ))
});

/// Lock the `suspended` sandboxes pinned to `node_id` that have no durable
/// copy, in `id` order, and return their ids: the drained-node terminator's
/// gone-node give-up claim, taken before [`mark_unrecoverable_sandboxes_lost`]
/// so the flip can act only on rows it claimed.
///
/// It claims only rows without a durable copy, because those are the only rows
/// [`mark_unrecoverable_sandboxes_lost`] can flip: the flip re-checks
/// `AND NOT {durable}` on the claimed ids. A row that loses durability after
/// the claim isn't claimed this tick; it still blocks the reap through the
/// drain-gate blockers, so the next tick's give-up claims it.
///
/// The `FOR UPDATE` row locks last until the caller's transaction ends. They
/// conflict with the `KEY SHARE` foreign-key lock a concurrent artifact backup
/// insert takes on the sandbox row, which the flip's own `NO KEY UPDATE` lock
/// does not.
///
/// The caller must pass its open transaction.
pub async fn lock_unrecoverable_candidates<C>(
    tx: &mut C,
    node_id: NodeId,
) -> Result<Vec<SandboxId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(
        sqlx::query_scalar(sqlx::AssertSqlSafe(LOCK_UNRECOVERABLE_CANDIDATES.as_str()))
            .bind(node_id)
            .fetch_all(tx.into_sqlx())
            .await?,
    )
}

/// Fail the `claimed` `suspended` sandboxes pinned to a drained, gone node that
/// have no recoverable copy anywhere ([`mark_unrecoverable_sandboxes_lost_query`]),
/// returning the ids it flipped. `expected_uid` is the `node_k8s.k8s_node_uid`
/// the cross-check observed, and `dead_upload_settle` the quiet window for the
/// node's own `creating` uploads.
///
/// Writes an **inference**: the terminator's give-up on the cloud provider's
/// verdict. Its node guards are snapshot reads, so it runs only in the
/// transaction that claimed `claimed` ([`lock_unrecoverable_candidates`]) and
/// locked the `nodes` and `node_k8s` rows.
///
/// The caller must pass its open transaction.
pub async fn mark_unrecoverable_sandboxes_lost<C>(
    tx: &mut C,
    node_id: NodeId,
    expected_uid: Option<&str>,
    claimed: &[SandboxId],
    dead_upload_settle: Duration,
) -> Result<Vec<SandboxId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let query = mark_unrecoverable_sandboxes_lost_query();
    Ok(
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(query.as_str())))
            .bind(node_id)
            .bind(expected_uid)
            .bind(claimed)
            .bind(dead_upload_settle.as_secs().cast_signed())
            .bind(SubstrateKind::Kubernetes)
            .fetch_all(tx.into_sqlx())
            .await?,
    )
}

/// Release unmarked Kubernetes `created` residents (which hold no bytes on the
/// worker) from a confirmed-gone node in `drain_phase` (`'draining'` or
/// `'drained'`), unplacing them and retiring any dead-worker active executions
/// as `'forgotten'`. Open tx required.
pub async fn release_created_residents_on_gone_node<C>(
    tx: &mut C,
    node_id: NodeId,
    drain_phase: &str,
    expected_uid: Option<&str>,
) -> Result<(Vec<SandboxId>, bool), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static CLAIM_QUERY: LazyLock<String> = LazyLock::new(|| {
        let inflight_start = active_inflight_start_execution_exists("s");
        let bound_elsewhere = active_execution_bound_elsewhere("s", "$1");
        sql!(format!(
            "SELECT s.id FROM sandboxes s
              WHERE s.active_node_id = $1 AND s.managed_by = $2
                AND s.lifecycle = 'created' AND s.evacuation_restore_target IS NULL
                AND NOT (SELECT {inflight_start})
                AND NOT (SELECT {bound_elsewhere})
              ORDER BY s.id FOR UPDATE SKIP LOCKED"
        ))
    });
    static ELIGIBLE_REMAINS_QUERY: LazyLock<String> = LazyLock::new(|| {
        let inflight_start = active_inflight_start_execution_exists("s");
        let bound_elsewhere = active_execution_bound_elsewhere("s", "$1");
        sql!(format!(
            "SELECT EXISTS (
                SELECT 1 FROM sandboxes s
                 WHERE s.active_node_id = $1 AND s.managed_by = $2
                   AND s.lifecycle = 'created' AND s.evacuation_restore_target IS NULL
                   AND NOT (SELECT {inflight_start})
                   AND NOT (SELECT {bound_elsewhere})
            )"
        ))
    });
    static RELEASE_QUERY: LazyLock<String> = LazyLock::new(|| {
        let inflight_start = active_inflight_start_execution_exists("s");
        let bound_elsewhere = active_execution_bound_elsewhere("s", "$1");
        sql!(format!(
            "UPDATE sandboxes s
                SET placement = 'unplaced', active_node_id = NULL, target_node_id = NULL,
                    placement_changed_at = NULL
              WHERE s.id = ANY($3) AND s.active_node_id = $1 AND s.managed_by = $5
                AND s.lifecycle = 'created' AND s.evacuation_restore_target IS NULL
                AND NOT {inflight_start}
                AND NOT {bound_elsewhere}
                AND NOT EXISTS (
                    SELECT 1 FROM sandbox_k8s_executions e
                     WHERE e.sandbox_id = s.id AND e.active AND NOT (e.id = ANY($6))
                )
                AND EXISTS (SELECT 1 FROM nodes WHERE id = $1 AND drain_phase = $4 AND drain_engine IS NULL AND managed_by = $5)
                AND EXISTS (SELECT 1 FROM node_k8s WHERE node_id = $1 AND k8s_node_uid IS NOT DISTINCT FROM $2)
              RETURNING s.id"
        ))
    });
    static LOCK_EXECS_QUERY: LazyLock<String> = LazyLock::new(|| {
        sql!(
            "SELECT id, sandbox_id, generation, activation_attempt_id, pod_uid, route_activation_id
               FROM sandbox_k8s_executions
              WHERE sandbox_id = ANY($1) AND active
              ORDER BY sandbox_id, id FOR UPDATE SKIP LOCKED"
                .to_string()
        )
    });

    let claimed: Vec<SandboxId> = sqlx::query_scalar(sqlx::AssertSqlSafe(CLAIM_QUERY.as_str()))
        .bind(node_id)
        .bind(SubstrateKind::Kubernetes)
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
    if claimed.is_empty() {
        let remaining: bool =
            sqlx::query_scalar(sqlx::AssertSqlSafe(ELIGIBLE_REMAINS_QUERY.as_str()))
                .bind(node_id)
                .bind(SubstrateKind::Kubernetes)
                .fetch_one((&mut *tx).into_sqlx())
                .await?;
        return Ok((Vec::new(), !remaining));
    }

    #[derive(sqlx::FromRow)]
    struct LockedActiveExecution {
        id: Uuid,
        sandbox_id: SandboxId,
        generation: i64,
        activation_attempt_id: Option<SandboxActivationAttemptId>,
        pod_uid: Option<String>,
        route_activation_id: Option<SandboxActivationAttemptId>,
    }

    let locked_rows: Vec<LockedActiveExecution> =
        sqlx::query_as(sqlx::AssertSqlSafe(LOCK_EXECS_QUERY.as_str()))
            .bind(&claimed)
            .fetch_all((&mut *tx).into_sqlx())
            .await?;
    let locked_exec_ids: Vec<Uuid> = locked_rows.iter().map(|r| r.id).collect();
    let mut locked_by_sandbox: HashMap<SandboxId, Vec<LockedActiveExecution>> = HashMap::new();
    for row in locked_rows {
        locked_by_sandbox
            .entry(row.sandbox_id)
            .or_default()
            .push(row);
    }

    let released: Vec<SandboxId> = sqlx::query_scalar(sqlx::AssertSqlSafe(RELEASE_QUERY.as_str()))
        .bind(node_id)
        .bind(expected_uid)
        .bind(&claimed)
        .bind(drain_phase)
        .bind(SubstrateKind::Kubernetes)
        .bind(&locked_exec_ids)
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
    if !released.is_empty() {
        sqlx::query(sql!(
            "DELETE FROM node_local_backup_pending WHERE node_id = $1 AND sandbox_id = ANY($2)"
        ))
        .bind(node_id)
        .bind(&released)
        .execute((&mut *tx).into_sqlx())
        .await?;
        pplx_space_cluster_pool::WarmPoolStore::delete_claimed_slots_for_retired_executions(
            &mut *tx, &released,
        )
        .await?;
        for sandbox_id in &released {
            if let Some(execs) = locked_by_sandbox.get(sandbox_id) {
                for exec in execs {
                    let fence = crate::k8s_executions::retire::ExecutionFence {
                        generation: Some(exec.generation),
                        activation_attempt_id: exec.activation_attempt_id,
                        pod_uid: exec
                            .pod_uid
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty()),
                        route_activation_id: exec.route_activation_id,
                    };
                    crate::k8s_executions::retire::finish_fenced(
                        &mut *tx,
                        *sandbox_id,
                        fence,
                        "forgotten",
                    )
                    .await?;
                }
            }
            crate::port_exposures::invalidate_open_observations(&mut *tx, *sandbox_id).await?;
        }
    }
    let remaining: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(ELIGIBLE_REMAINS_QUERY.as_str()))
        .bind(node_id)
        .bind(SubstrateKind::Kubernetes)
        .fetch_one((&mut *tx).into_sqlx())
        .await?;
    Ok((released, !remaining))
}

#[cfg(test)]
mod giveup_claim_tests;

#[cfg(test)]
mod tests;
