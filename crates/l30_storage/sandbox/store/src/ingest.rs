//! Writes of `sandboxes` that project what a node reports. From a
//! `PublishNodeState` publication: the activity clocks, the
//! restoring-to-started and stopped convergences, the failed and quarantined
//! projections, activation-completion receipts, pause-failed recovery, the
//! delete of stopped Direct rows the node reported absent, and the census
//! prune, which forgets the node's observations of every sandbox its complete
//! census omits and tombstones absent Direct rows. The suspended finalization
//! runs for a publication and for a ready suspend backup
//! (`FinalizeArtifactBackup`).
//!
//! Stored lifecycle text is compared either with `LOWER(TRIM(..))` or
//! exactly, as each statement is written; which one decides how a statement
//! treats non-canonical text. The published status arrives already parsed:
//! each record carries its canonical `published_lifecycle`, NULL when the
//! node published none or text that is not a lifecycle, and the statements
//! compare it exactly.
//!
//! Several of these writes are single statements whose CTEs also write other
//! tables (`sandbox_k8s_executions`, `sandbox_port_exposures`,
//! `sandbox_observed_states`, the quarantine and node-facet tables,
//! `sandbox_snapshot_inventory`, `snapshot_storage_locations`): splitting one
//! would change what it does. `sandbox_observed_states` and the node-facet
//! tables are `pplx-space-sandbox-teardown`'s, and the quarantine tables
//! `pplx-space-sandbox-quarantine-store`'s: the pause-failed recovery and the
//! census prune write them under temporary co-writer grants in
//! `ARCHITECTURE.toml`. The caller owns the transaction, the other
//! tables' own statements and the events it emits, and takes the locking
//! reads that select candidates, some of them through
//! [`crate::quarantine_publication`].
//!
//! A new lifecycle write here from a node report follows the rule for such
//! writes in `crates/l40_api/internal/api/server/AGENTS.md`, which also lists
//! the existing exceptions.
//!
//! Recordset inputs are the JSON rows the internal API builds; each function
//! names the record columns its statement reads.

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxId, SandboxQuarantineHistoryAction, SandboxQuarantineReasonCode,
    SandboxQuarantineSource, SandboxTransitionReceiptKind, SandboxTransitionTargetState,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::node_published_execution_identity_matches;
use pplx_space_sql_locator::sql;
use sqlx::types::{Json, JsonValue};
use uuid::Uuid;

use crate::runtime_upgrade_dispatches::{GuardedWriteHandle, guard_tx::GuardTxOps};

/// The `jsonb_to_recordset` column list of one published sandbox row with
/// its transition receipt, as the publish path serializes it.
/// [`lock_suspended_projection_candidates`](crate::quarantine_publication::lock_suspended_projection_candidates)
/// splices it as well, and
/// [`lock_activation_rollback_candidates`](crate::k8s_executions::quarantine_rollback::lock_activation_rollback_candidates)
/// spells the same list out: change them together. Its names must match the
/// fields that path serializes: `jsonb_to_recordset` reads a missing field
/// as NULL.
pub const TRANSITION_RECEIPT_RECORD_COLUMNS: &str = "
    sandbox_id UUID,
    published_lifecycle TEXT,
    transition_receipt_id UUID,
    transition_receipt_kind TEXT,
    transition_receipt_target_state TEXT,
    transition_receipt_execution_generation BIGINT,
    transition_receipt_reason_code TEXT,
    transition_receipt_recovery_policy TEXT,
    transition_receipt_activation_attempt_id UUID,
    failure_reason TEXT,
    current_local_artifact_id UUID,
    current_local_artifact_kind TEXT,
    current_local_artifact_origin TEXT,
    execution_generation BIGINT,
    pod_uid TEXT
";

/// Mark the publisher's claimed rows `quarantined`, returning the ids that
/// flipped. **Observed projection**: the node reported a quarantine hold.
///
/// `claimed` is a recordset of `{sandbox_id, from_lifecycle}`, the lifecycle
/// the caller's claim read for each row. The write re-checks that the row is
/// still on `node_id` and still holds exactly that lifecycle, so a row another
/// writer moved since the claim is left alone. The claim is a plain read, not
/// a row lock: that compare-and-set is the only guard, and it compares the
/// stored text exactly, where the claim compared it with `LOWER(TRIM(..))`.
pub async fn mark_published_quarantined(
    executor: impl Executor<'_>,
    node_id: NodeId,
    claimed: JsonValue,
) -> Result<Vec<SandboxId>, DbError> {
    Ok(sqlx::query_scalar::<_, SandboxId>(sql!(
        "UPDATE sandboxes s
                 SET lifecycle = 'quarantined'
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     sandbox_id UUID,
                     from_lifecycle TEXT,
                     execution_generation BIGINT,
                     pod_uid TEXT
                 )
                 WHERE s.id = input.sandbox_id
                   AND s.active_node_id = $2
                   AND s.lifecycle = input.from_lifecycle
                   AND NOT (
                       s.managed_by = $3
                       AND EXISTS (
                           SELECT 1
                             FROM (
                                 SELECT e.generation, NULLIF(BTRIM(e.pod_uid), '') AS pod_uid
                                   FROM sandbox_k8s_executions e
                                  WHERE e.sandbox_id = s.id
                                  ORDER BY e.active DESC, e.generation DESC
                                  LIMIT 1
                             ) latest
                            WHERE (input.execution_generation IS NOT NULL AND latest.generation <> input.execution_generation)
                               OR (
                                   NULLIF(BTRIM(input.pod_uid), '') IS NOT NULL
                                   AND latest.pod_uid IS NOT NULL
                                   AND latest.pod_uid <> NULLIF(BTRIM(input.pod_uid), '')
                               )
                       )
                   )
                 RETURNING s.id"
    ))
    .bind(Json(claimed))
    .bind(node_id)
    .bind(SubstrateKind::Kubernetes)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Move the publisher's Kubernetes rows that it published `failed` to
/// `lifecycle = 'failed'`, returning each moved row with the lifecycle it
/// left. **Observed projection**: the node reported the runtime failed.
///
/// `rows` is a recordset of `{sandbox_id, published_lifecycle}`. Locks matching
/// rows `FOR NO KEY UPDATE` in a separate statement before re-checking
/// unsettled dispatches under a fresh `READ COMMITTED` snapshot, so a row a
/// concurrent writer holds is re-read at its committed version once the lock is
/// granted, and the returned from-state is the lifecycle the update actually
/// replaced.
pub async fn mark_published_failed(
    executor: impl GuardedWriteHandle,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<Vec<(SandboxId, String)>, DbError> {
    let mut tx = executor.begin_guard_tx().await?;
    // Acquire `FOR NO KEY UPDATE OF s` in a separate statement before checking
    // unsettled dispatches so READ COMMITTED takes a fresh snapshot.
    let locked: Vec<Uuid> = sqlx::query_scalar(sql!(
        "SELECT s.id
           FROM sandboxes s
           JOIN jsonb_to_recordset($2::jsonb) AS input(sandbox_id UUID, published_lifecycle TEXT)
             ON input.sandbox_id = s.id
          WHERE s.active_node_id = $1
            AND s.managed_by = $3
            AND input.published_lifecycle = 'failed'
            AND LOWER(TRIM(s.lifecycle)) NOT IN ('failed', 'quarantined', 'deleted', 'deleting')
          ORDER BY s.id
            FOR NO KEY UPDATE OF s"
    ))
    .bind(node_id)
    .bind(Json(&rows))
    .bind(SubstrateKind::Kubernetes)
    .fetch_all(tx.as_sqlx())
    .await?;
    if locked.is_empty() {
        tx.finish().await?;
        return Ok(Vec::new());
    }
    let failed_sandboxes = sqlx::query_as::<_, (Uuid, String)>(sql!(
        "WITH input AS (
             SELECT *
             FROM jsonb_to_recordset($2::jsonb) AS input(
                 sandbox_id UUID,
                 published_lifecycle TEXT
             )
         ),
         claimed AS (
             SELECT s.id, s.lifecycle
             FROM sandboxes s
             JOIN input ON input.sandbox_id = s.id
             WHERE s.id = ANY($4::uuid[])
               AND s.active_node_id = $1
               AND s.managed_by = $3
               AND input.published_lifecycle = 'failed'
               AND LOWER(TRIM(s.lifecycle)) NOT IN (
                   'failed',
                   'quarantined',
                   'deleted',
                   'deleting'
               )
               AND (
                   SELECT 1
                     FROM sandbox_runtime_upgrade_dispatches d
                    WHERE d.sandbox_id = s.id
                      AND d.settled_at IS NULL
               ) IS NULL
             FOR NO KEY UPDATE OF s
         )
         UPDATE sandboxes s
         SET lifecycle = 'failed'
         FROM claimed
         WHERE s.id = claimed.id
         RETURNING s.id, claimed.lifecycle"
    ))
    .bind(node_id)
    .bind(Json(rows))
    .bind(SubstrateKind::Kubernetes)
    .bind(&locked)
    .fetch_all(tx.as_sqlx())
    .await?;
    tx.finish().await?;
    Ok(failed_sandboxes
        .into_iter()
        .map(|(sandbox_id, lifecycle)| (SandboxId::from_uuid(sandbox_id), lifecycle))
        .collect())
}

/// The suspend artifact a node published for a sandbox.
#[derive(Clone, Debug)]
pub struct PublishedSuspendArtifact {
    pub id: LocalArtifactId,
    pub kind: ArtifactKind,
    pub origin: ArtifactOrigin,
}

/// The execution a node published a suspend artifact from.
#[derive(Clone, Debug)]
pub struct PublishedExecutionIdentity {
    pub generation: ExecutionGeneration,
    pub pod_uid: PodUid,
    pub pod_uid_was_missing: bool,
}

/// One sandbox the caller selected for suspended finalization.
#[derive(Debug)]
pub struct SuspendedFinalizationCandidate {
    pub sandbox_id: SandboxId,
    pub clear_marker: bool,
    pub published_artifact: Option<PublishedSuspendArtifact>,
    pub published_execution_identity: Option<PublishedExecutionIdentity>,
}

/// One sandbox the caller selected for capture-aware suspended finalization.
#[derive(Debug)]
pub struct SuspendedCaptureFinalizationCandidate {
    pub sandbox_id: SandboxId,
    pub clear_marker: bool,
    pub published_artifact: Option<PublishedSuspendArtifact>,
    pub published_execution_identity: Option<PublishedExecutionIdentity>,
    /// Capture proven by `suspend_snapshot_is_current_capture` when no artifact was published.
    pub captured_artifact: Option<LocalArtifactId>,
}

/// Finalize the selected rows as `suspended`, returning each finalized row
/// with its `clear_marker`. **Observed projection**: a node reported the
/// sandbox suspended, or reported its suspend backup ready.
///
/// One statement retires the active execution, resets open port exposures
/// to pending and leaves the row `suspended` and unplaced, backfilling its
/// target node from its active node, clearing `placement_changed_at` when
/// recovering from `quarantined`, and setting the artifact marker as published,
/// proven by capture order, cleared or kept. A candidate carrying
/// `published_execution_identity` finalizes only when its active execution is
/// the exact one the node published from
/// ([`node_published_execution_identity_matches`]); one without finalizes
/// whatever its execution, or with none, as a Direct row has.
///
/// The statement checks no lifecycle, node or substrate of its own: it
/// relies on the caller's candidate selection, which holds the row locks
/// (`FOR UPDATE OF s`) in the same transaction. The caller must pass its open
/// transaction.
pub async fn finalize_suspended_with_captures<C>(
    tx: &mut C,
    candidates: &[SuspendedCaptureFinalizationCandidate],
) -> Result<Vec<(SandboxId, bool)>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let candidate_ids = candidates
        .iter()
        .map(|candidate| candidate.sandbox_id)
        .collect::<Vec<_>>();
    let clear_markers = candidates
        .iter()
        .map(|candidate| candidate.clear_marker)
        .collect::<Vec<_>>();
    let published_artifact_ids = candidates
        .iter()
        .map(|candidate| {
            candidate
                .published_artifact
                .as_ref()
                .map(|artifact| artifact.id.as_uuid())
        })
        .collect::<Vec<_>>();
    let published_artifact_kinds = candidates
        .iter()
        .map(|candidate| {
            candidate
                .published_artifact
                .as_ref()
                .map(|artifact| artifact.kind.as_str())
        })
        .collect::<Vec<_>>();
    let published_artifact_origins = candidates
        .iter()
        .map(|candidate| {
            candidate
                .published_artifact
                .as_ref()
                .map(|artifact| artifact.origin.as_str())
        })
        .collect::<Vec<_>>();
    let published_execution_generations = candidates
        .iter()
        .map(|candidate| {
            candidate
                .published_execution_identity
                .as_ref()
                .map(|identity| identity.generation.get())
        })
        .collect::<Vec<_>>();
    let published_pod_uids = candidates
        .iter()
        .map(|candidate| {
            candidate
                .published_execution_identity
                .as_ref()
                .map(|identity| identity.pod_uid.as_str())
        })
        .collect::<Vec<_>>();
    let published_pod_uids_were_missing = candidates
        .iter()
        .map(|candidate| {
            candidate
                .published_execution_identity
                .as_ref()
                .map(|identity| identity.pod_uid_was_missing)
        })
        .collect::<Vec<_>>();
    let captured_artifact_ids = candidates
        .iter()
        .map(|candidate| candidate.captured_artifact.map(LocalArtifactId::as_uuid))
        .collect::<Vec<_>>();
    /// Built once: every input is a literal or a bind placeholder.
    static FINALIZATION_QUERY: LazyLock<String> = LazyLock::new(|| {
        let exact_execution_identity = node_published_execution_identity_matches(
            "e",
            "candidate.published_execution_generation",
            "candidate.published_pod_uid",
            "candidate.published_pod_uid_was_missing",
        );
        sql!(format!(
            "WITH candidate AS (
             SELECT raw.*
               FROM UNNEST(
                   $1::UUID[], $2::BOOL[], $3::UUID[], $4::TEXT[], $5::TEXT[],
                   $6::BIGINT[], $7::TEXT[], $8::BOOL[], $9::UUID[]
               ) AS raw(
                   id, clear_marker, published_artifact_id,
                   published_artifact_kind, published_artifact_origin,
                   published_execution_generation, published_pod_uid,
                   published_pod_uid_was_missing, captured_artifact_id
               )
               JOIN sandboxes s ON s.id = raw.id
              WHERE LOWER(TRIM(s.lifecycle)) = 'quarantined'
                 OR (
                     SELECT 1
                       FROM sandbox_runtime_upgrade_dispatches d
                      WHERE d.sandbox_id = s.id
                        AND d.settled_at IS NULL
                 ) IS NULL
         ),
         retired_execution AS (
             UPDATE sandbox_k8s_executions e
                SET active = FALSE,\n\
                    state = 'suspended',\n\
                    pod_ip = NULL,\n\
                    terminated_at = COALESCE(e.terminated_at, NOW()),\n\
                    updated_at = NOW()
               FROM candidate
              WHERE e.sandbox_id = candidate.id
                AND e.active
                AND (
                    candidate.published_execution_generation IS NULL
                    OR ({exact_execution_identity})
                )
             RETURNING e.sandbox_id
         ),
         eligible_candidate AS (
             SELECT candidate.*
               FROM candidate
              WHERE candidate.published_execution_generation IS NULL
                 OR EXISTS (
                     SELECT 1
                       FROM retired_execution retired
                      WHERE retired.sandbox_id = candidate.id
                 )
         ),
         reset_port_exposures AS (
             UPDATE sandbox_port_exposures spe
                SET apply_state = 'pending',\n\
                    last_applied_node_id = NULL,\n\
                    last_error = NULL,\n\
                    last_bridge_status = NULL,\n\
                    last_applied_bridge_generation = NULL,\n\
                    last_observed_at = NULL,\n\
                    updated_at = NOW()
               FROM eligible_candidate candidate
              WHERE spe.sandbox_id = candidate.id
                AND spe.desired_state = 'open'
             RETURNING spe.sandbox_id
         )
         UPDATE sandboxes s
            SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    target_node_id = COALESCE(s.target_node_id, s.active_node_id),
                    placement_changed_at = CASE
                        WHEN LOWER(TRIM(s.lifecycle)) = 'quarantined' THEN NULL
                        ELSE s.placement_changed_at
                    END,
                    current_local_artifact_id = CASE
             WHEN candidate.published_artifact_id IS NOT NULL THEN candidate.published_artifact_id
             WHEN candidate.captured_artifact_id IS NOT NULL THEN candidate.captured_artifact_id
             WHEN candidate.clear_marker THEN NULL
             ELSE s.current_local_artifact_id
         END,
         current_local_artifact_kind = CASE
             WHEN candidate.published_artifact_id IS NOT NULL THEN candidate.published_artifact_kind
             WHEN candidate.captured_artifact_id IS NOT NULL THEN 'full'
             WHEN candidate.clear_marker THEN NULL
             ELSE s.current_local_artifact_kind
         END,
         current_local_artifact_origin = CASE
             WHEN candidate.published_artifact_id IS NOT NULL THEN candidate.published_artifact_origin
             WHEN candidate.captured_artifact_id IS NOT NULL THEN 'suspend'
             WHEN candidate.clear_marker THEN NULL
             ELSE s.current_local_artifact_origin
         END
           FROM eligible_candidate candidate
          WHERE s.id = candidate.id
          RETURNING s.id, candidate.clear_marker"
        ))
    });
    Ok(
        sqlx::query_as(sqlx::AssertSqlSafe(FINALIZATION_QUERY.as_str()))
            .bind(&candidate_ids)
            .bind(&clear_markers)
            .bind(&published_artifact_ids)
            .bind(&published_artifact_kinds)
            .bind(&published_artifact_origins)
            .bind(&published_execution_generations)
            .bind(&published_pod_uids)
            .bind(&published_pod_uids_were_missing)
            .bind(&captured_artifact_ids)
            .fetch_all(tx.into_sqlx())
            .await?,
    )
}

/// Delegates to [`finalize_suspended_with_captures`]. Caller must pass an open tx.
pub async fn finalize_suspended<C>(
    tx: &mut C,
    candidates: &[SuspendedFinalizationCandidate],
) -> Result<Vec<(SandboxId, bool)>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let mapped: Vec<_> = candidates
        .iter()
        .map(|c| SuspendedCaptureFinalizationCandidate {
            sandbox_id: c.sandbox_id,
            clear_marker: c.clear_marker,
            published_artifact: c.published_artifact.clone(),
            published_execution_identity: c.published_execution_identity.clone(),
            captured_artifact: None,
        })
        .collect();
    finalize_suspended_with_captures(tx, &mapped).await
}

/// Converge the publisher's `restoring` rows it published `started` to
/// `lifecycle = 'started'`, returning the ids that converged. **Observed
/// projection**: the node reported the restored runtime running.
///
/// `rows` is a recordset of `{sandbox_id, published_lifecycle,
/// transition_receipt_kind}`.
/// The write re-checks that the row is on `node_id` and still `restoring`, and
/// leaves alone a row whose publication carries an activation-completed
/// receipt (the receipt path owns it), a row marked for the node-drain
/// redrive (`evacuation_restore_target`), and a Kubernetes row with no
/// routable execution
/// ([`pplx_space_sandbox_routability::routable_execution_or_non_k8s`]), which
/// stays `restoring` so the next connect can hydrate the in-flight pod.
pub async fn converge_published_restoring_to_started(
    executor: impl GuardedWriteHandle,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<Vec<SandboxId>, DbError> {
    // Only converge when the active execution is routable (for k8s:
    // running with a pod IP). A node can report `started` before its
    // pod-IP sync finishes or while the execution is still `pending`;
    // converging early would leave the sandbox `started` with no routable
    // pod instead of treating it as a started sandbox with a broken execution.
    // Evacuation-marked rows are owned by the node-drain redrive (the same
    // exemption the sweeper makes) and are left alone.
    static PRELOCK_QUERY: LazyLock<String> = LazyLock::new(|| {
        let routable_execution =
            pplx_space_sandbox_routability::routable_execution_or_non_k8s("s", "$4");
        sql!(format!(
            "SELECT s.id
               FROM sandboxes s
               JOIN jsonb_to_recordset($2::jsonb) AS input(
                   sandbox_id UUID,
                   published_lifecycle TEXT,
                   transition_receipt_kind TEXT
               ) ON input.sandbox_id = s.id
              WHERE s.active_node_id = $1
                AND s.evacuation_restore_target IS NULL
                AND input.published_lifecycle = 'started'
                AND input.transition_receipt_kind IS DISTINCT FROM $3
                AND LOWER(TRIM(s.lifecycle)) = 'restoring'
                AND {routable_execution}
              ORDER BY s.id
                FOR NO KEY UPDATE OF s"
        ))
    });
    static UPDATE_QUERY: LazyLock<String> = LazyLock::new(|| {
        let routable_execution =
            pplx_space_sandbox_routability::routable_execution_or_non_k8s("s", "$4");
        sql!(format!(
            "WITH input AS (
                 SELECT *
                 FROM jsonb_to_recordset($2::jsonb) AS input(
                     sandbox_id UUID,
                     published_lifecycle TEXT,
                     transition_receipt_kind TEXT
                 )
             )
             UPDATE sandboxes s
             SET lifecycle = 'started'
             FROM input
             WHERE s.id = input.sandbox_id
               AND s.id = ANY($5::uuid[])
               AND s.active_node_id = $1
               AND s.evacuation_restore_target IS NULL
               AND input.published_lifecycle = 'started'
               AND input.transition_receipt_kind IS DISTINCT FROM $3
               AND LOWER(TRIM(s.lifecycle)) = 'restoring'
               AND {routable_execution}
               AND (
                   SELECT 1
                     FROM sandbox_runtime_upgrade_dispatches d
                    WHERE d.sandbox_id = s.id
                      AND d.settled_at IS NULL
               ) IS NULL
             RETURNING s.id"
        ))
    });
    let mut tx = executor.begin_guard_tx().await?;
    // Acquire `FOR NO KEY UPDATE OF s` in a separate statement before checking
    // unsettled dispatches so READ COMMITTED takes a fresh snapshot.
    let locked: Vec<Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(PRELOCK_QUERY.as_str()))
        .bind(node_id)
        .bind(Json(&rows))
        .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
        .bind(SubstrateKind::Kubernetes)
        .fetch_all(tx.as_sqlx())
        .await?;
    if locked.is_empty() {
        tx.finish().await?;
        return Ok(Vec::new());
    }
    let converged = sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(UPDATE_QUERY.as_str()))
        .bind(node_id)
        .bind(Json(rows))
        .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
        .bind(SubstrateKind::Kubernetes)
        .bind(&locked)
        .fetch_all(tx.as_sqlx())
        .await?;
    tx.finish().await?;
    Ok(converged)
}

/// Advance the publisher's activity clocks (`last_access_at`,
/// `last_command_at`, `last_used_at`) on its rows. The statement sets no
/// other column, and the `updated_at` trigger ignores these three; the row's
/// other `BEFORE UPDATE` triggers still run (see the crate docs on triggers).
/// **Observed projection**: the node reported when each sandbox was last
/// accessed or commanded.
///
/// `rows` is a recordset of `{sandbox_id, last_used_at, last_access_at,
/// last_command_at}`. A clock moves only forward and only when the published
/// value is more than a minute past the stored one, so a publish that
/// advances nothing writes nothing. The one exception: `last_access_at` and
/// `last_command_at` also move when a full snapshot falls between the stored
/// value and the published one. Recovery restores a snapshot only if those
/// clocks don't postdate it (`sn.timestamp >= last_command_at`), so a
/// throttled value would let activity just after a snapshot read as having
/// happened before it, and a restore would drop that activity's writes. The
/// write re-checks only that the row is on `node_id`; it has no lifecycle or
/// substrate predicate.
pub async fn advance_published_activity(
    executor: impl Executor<'_>,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<(), DbError> {
    // PostgreSQL GREATEST ignores absent clocks and yields NULL if all are
    // absent. `advance` decides once per clock whether the published value
    // moves the stored one: past the one-minute throttle, or across a full
    // snapshot taken since the stored value (the readers compare
    // `sn.timestamp >= last_*_at`, so a throttled clock left behind such a
    // snapshot would make the snapshot look newer than the sandbox's last
    // activity). The `SET` re-checks only that the clock still moves
    // forward, against the row the UPDATE locks, so a concurrent writer that
    // advanced it further is never moved back.
    sqlx::query(sql!(
        "WITH input AS (
         SELECT *
         FROM jsonb_to_recordset($2::jsonb) AS input(
             sandbox_id UUID,
             last_used_at TIMESTAMPTZ,
             last_access_at TIMESTAMPTZ,
             last_command_at TIMESTAMPTZ
         )
     ),
     activity AS (
         SELECT input.sandbox_id,
                input.last_access_at,
                input.last_command_at,
                GREATEST(input.last_used_at, input.last_access_at, input.last_command_at) AS last_used_at
         FROM input
     ),
     advance AS (
         SELECT activity.*,
                (
                    activity.last_access_at IS NOT NULL
                    AND (
                        s.last_access_at IS NULL
                        OR s.last_access_at < activity.last_access_at - INTERVAL '1 minute'
                        OR (
                            s.last_access_at < activity.last_access_at
                            AND EXISTS (
                                SELECT 1
                                  FROM snapshots sn
                                 WHERE sn.sandbox_id = s.id
                                   AND sn.type = 'full'
                                   AND sn.timestamp >= s.last_access_at
                                   AND sn.timestamp < activity.last_access_at
                            )
                        )
                    )
                ) AS move_access,
                (
                    activity.last_command_at IS NOT NULL
                    AND (
                        s.last_command_at IS NULL
                        OR s.last_command_at < activity.last_command_at - INTERVAL '1 minute'
                        OR (
                            s.last_command_at < activity.last_command_at
                            AND EXISTS (
                                SELECT 1
                                  FROM snapshots sn
                                 WHERE sn.sandbox_id = s.id
                                   AND sn.type = 'full'
                                   AND sn.timestamp >= s.last_command_at
                                   AND sn.timestamp < activity.last_command_at
                            )
                        )
                    )
                ) AS move_command,
                (
                    activity.last_used_at IS NOT NULL
                    AND (
                        s.last_used_at IS NULL
                        OR s.last_used_at < activity.last_used_at - INTERVAL '1 minute'
                    )
                ) AS move_used
           FROM activity
           JOIN sandboxes s ON s.id = activity.sandbox_id AND s.active_node_id = $1
          WHERE activity.last_used_at IS NOT NULL
     )
     UPDATE sandboxes s
     SET last_access_at = CASE
             WHEN advance.move_access
              AND (s.last_access_at IS NULL OR s.last_access_at < advance.last_access_at)
             THEN advance.last_access_at
             ELSE s.last_access_at
         END,
         last_command_at = CASE
             WHEN advance.move_command
              AND (s.last_command_at IS NULL OR s.last_command_at < advance.last_command_at)
             THEN advance.last_command_at
             ELSE s.last_command_at
         END,
         last_used_at = CASE
             WHEN advance.move_used
              AND (s.last_used_at IS NULL OR s.last_used_at < advance.last_used_at)
             THEN advance.last_used_at
             ELSE s.last_used_at
         END
     FROM advance
     WHERE s.id = advance.sandbox_id
       AND s.active_node_id = $1
       AND (advance.move_access OR advance.move_command OR advance.move_used)"
    ))
    .bind(node_id)
    .bind(Json(rows))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Record the idle deadline (`next_auto_event_at`, Unix seconds) the
/// publisher reported for each of its rows. **Observed projection**: the node
/// reported when it will next run an automatic lifecycle transition.
///
/// `rows` is a recordset of `{sandbox_id, next_auto_event_at}`, with a NULL
/// deadline when none is scheduled. The deadline moves later each time the
/// sandbox is used, so a later one is written only once it is a minute or more
/// past the stored one. An earlier one is written at once, so the stored
/// deadline is never later than the last one published. The
/// `sandboxes_set_updated_at` trigger ignores this column. The write re-checks
/// only that the row is on `node_id`.
pub async fn record_published_idle_deadlines(
    executor: impl Executor<'_>,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "WITH input AS (
             SELECT *
               FROM jsonb_to_recordset($2::jsonb) AS input(
                   sandbox_id UUID,
                   next_auto_event_at TIMESTAMPTZ
               )
         ),
         deadline AS (
             SELECT sandbox_id,
                    FLOOR(EXTRACT(EPOCH FROM next_auto_event_at))::BIGINT AS next_auto_event_at
               FROM input
         )
         UPDATE sandboxes s
            SET next_auto_event_at = deadline.next_auto_event_at
           FROM deadline
          WHERE s.id = deadline.sandbox_id
            AND s.active_node_id = $1
            AND (
                (s.next_auto_event_at IS NULL) <> (deadline.next_auto_event_at IS NULL)
                OR deadline.next_auto_event_at < s.next_auto_event_at
                OR deadline.next_auto_event_at >= s.next_auto_event_at + 60
            )"
    ))
    .bind(node_id)
    .bind(Json(rows))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Converge the publisher's rows it published `stopped` to
/// `lifecycle = 'stopped'`, returning the ids that converged. **Observed
/// projection**: the node reported the runtime stopped.
///
/// `rows` is a recordset of `{sandbox_id, published_lifecycle}`. The write
/// re-checks that the row is on `node_id` and that its lifecycle, compared
/// with `LOWER(TRIM(..))`, is `started`, `paused`, `suspended`, `stopping` or
/// `restoring`. No locking read selects its rows first: the `UPDATE` locks
/// each row it writes, and under the caller's READ COMMITTED transaction a row
/// a concurrent writer holds is re-checked against its latest committed
/// version once that writer ends. It has no substrate predicate. Unlike
/// [`converge_published_restoring_to_started`], which exempts every row marked
/// for the node-drain redrive (`evacuation_restore_target`), it exempts only
/// two kinds of `restoring` row, each a disk restore in flight: one marked for
/// a stopped re-placement, and a fork's create
/// (`preserve_local_artifact_on_restore_failure`) whose restore lease is live.
/// The statement's comment says why.
pub async fn converge_published_stopped(
    executor: impl GuardedWriteHandle,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<Vec<SandboxId>, DbError> {
    let mut tx = executor.begin_guard_tx().await?;
    // Acquire `FOR NO KEY UPDATE OF s` in a separate statement before checking
    // unsettled dispatches so READ COMMITTED takes a fresh snapshot.
    let locked: Vec<Uuid> = sqlx::query_scalar(sql!(
        "SELECT s.id
           FROM sandboxes s
           JOIN jsonb_to_recordset($2::jsonb) AS input(sandbox_id UUID, published_lifecycle TEXT)
             ON input.sandbox_id = s.id
          WHERE s.active_node_id = $1
            AND input.published_lifecycle = 'stopped'
            AND LOWER(TRIM(s.lifecycle)) IN (
                'started', 'paused', 'suspended', 'stopping', 'restoring'
            )
            AND NOT (
                LOWER(TRIM(s.lifecycle)) = 'restoring'
                AND (
                    s.evacuation_restore_target IS NOT DISTINCT FROM 'stopped'
                    OR (
                        s.preserve_local_artifact_on_restore_failure
                        AND COALESCE(s.restore_lease_expires_at > NOW(), FALSE)
                    )
                )
            )
          ORDER BY s.id
            FOR NO KEY UPDATE OF s"
    ))
    .bind(node_id)
    .bind(Json(&rows))
    .fetch_all(tx.as_sqlx())
    .await?;
    if locked.is_empty() {
        tx.finish().await?;
        return Ok(Vec::new());
    }
    let converged = sqlx::query_scalar::<_, SandboxId>(sql!(
        "WITH input AS (
             SELECT *
             FROM jsonb_to_recordset($2::jsonb) AS input(
                 sandbox_id UUID,
                 published_lifecycle TEXT
             )
         )
         UPDATE sandboxes s
         SET lifecycle = 'stopped'
         FROM input
         WHERE s.id = input.sandbox_id
           AND s.id = ANY($3::uuid[])
           AND s.active_node_id = $1
           AND input.published_lifecycle = 'stopped'
           AND LOWER(TRIM(s.lifecycle)) IN (
               'started',
               'paused',
               'suspended',
               'stopping',
               'restoring'
           )
           -- A `restoring` row marked for a stopped re-placement is the
           -- drain's restore in flight (the `restoring -> started`
           -- convergence above exempts every marked row for the same
           -- reason). Its node reports `stopped` as soon as the shim has
           -- staged the disk, before the drain has confirmed it; promoting
           -- it here would take the row out from under the drain's
           -- finalize, which then misses its CAS and never releases the
           -- materialization pod. A row marked `started` or `paused` still
           -- converges: a node reporting `stopped` for it means the restore
           -- ended in a stopped VM, which the drain's re-drive can't recover.
           --
           -- A fork's create restores a disk the same way: its node reports
           -- `stopped` between staging the disk and booting the guest. While
           -- the create's restore lease is live, its finalize owns the row.
           -- Once the lease ends, a node that still reports `stopped`
           -- converges the row.
           AND NOT (
               LOWER(TRIM(s.lifecycle)) = 'restoring'
               AND (
                   s.evacuation_restore_target IS NOT DISTINCT FROM 'stopped'
                   OR (
                       s.preserve_local_artifact_on_restore_failure
                       AND COALESCE(s.restore_lease_expires_at > NOW(), FALSE)
                   )
               )
           )
           AND (
               SELECT 1
                 FROM sandbox_runtime_upgrade_dispatches d
                WHERE d.sandbox_id = s.id
                  AND d.settled_at IS NULL
           ) IS NULL
         RETURNING s.id"
    ))
    .bind(node_id)
    .bind(Json(rows))
    .bind(&locked)
    .fetch_all(tx.as_sqlx())
    .await?;
    tx.finish().await?;
    Ok(converged)
}

/// Release the exact activation attempts that published activation-completed
/// receipts, and project each receipt's target lifecycle onto its sandbox,
/// returning the ids projected. **Operation step**: ends the in-flight
/// activation the receipt names.
///
/// `rows` is a recordset of [`TRANSITION_RECEIPT_RECORD_COLUMNS`]. The
/// execution release requires an activation-completed receipt whose
/// published lifecycle equals its target state, naming the active execution's
/// generation, activation attempt and target state; a route activation to be
/// present; and either a `created` lifecycle (for a `created` target) or a
/// running execution with a pod IP (for `started` and `paused`). Only matching
/// receipts lock sandboxes still on `node_id`, before updating their executions
/// to match teardown's lock order. The lifecycle projection also requires
/// that the row is outside the suspend, hold and delete lifecycles: if a newer
/// suspend owns the row, the attempt is still released but its stale target
/// is not projected.
///
/// A projected `started` target also clears `command_ready_pending`. The node
/// writes an activation-completed receipt only once the guest has passed its
/// readiness gate, so the receipt for the attempt a create gave up waiting on
/// is the evidence the marker was waiting for. A receipt that releases
/// nothing leaves the marker to the data-plane confirmation. A projected
/// `started` or `paused` target also clears a `disk` local-artifact pin (matching
/// `action_stamp::stamp_started_after_start`), while preserving a `full`
/// suspend pin for started-recovery until guest activity invalidates it.
pub async fn release_completed_activations(
    executor: impl GuardedWriteHandle,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<Vec<SandboxId>, DbError> {
    let mut tx = executor.begin_guard_tx().await?;
    // Acquire `FOR NO KEY UPDATE OF sandbox` in a separate statement before checking
    // unsettled dispatches so READ COMMITTED takes a fresh snapshot.
    static LOCK_QUERY: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT sandbox.id
               FROM jsonb_to_recordset($2::jsonb) AS input({TRANSITION_RECEIPT_RECORD_COLUMNS})
               JOIN sandboxes sandbox ON sandbox.id = input.sandbox_id
               JOIN sandbox_k8s_executions execution ON execution.sandbox_id = sandbox.id
              WHERE sandbox.active_node_id = $1
                AND input.transition_receipt_kind = $3
                AND input.published_lifecycle = input.transition_receipt_target_state
                AND execution.active
                AND execution.generation = input.transition_receipt_execution_generation
                AND execution.activation_attempt_id = input.transition_receipt_activation_attempt_id
                AND execution.route_activation_id IS NOT NULL
                AND execution.activation_attempt_target_state = input.transition_receipt_target_state
                AND (
                    (
                        input.transition_receipt_target_state = 'created'
                        AND LOWER(TRIM(sandbox.lifecycle)) = 'created'
                    )
                    OR (
                        input.transition_receipt_target_state IN ('started', 'paused')
                        AND execution.state = 'running'
                        AND execution.pod_ip IS NOT NULL
                    )
                )
              ORDER BY sandbox.id
                FOR NO KEY UPDATE OF sandbox"
        )
        .as_str())
    });
    let locked: Vec<Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(LOCK_QUERY.as_str()))
        .bind(node_id)
        .bind(Json(&rows))
        .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
        .fetch_all(tx.as_sqlx())
        .await?;
    if locked.is_empty() {
        tx.finish().await?;
        return Ok(Vec::new());
    }
    let query = format!(
        "WITH input AS (
             SELECT *
               FROM jsonb_to_recordset($2::jsonb) AS published({TRANSITION_RECEIPT_RECORD_COLUMNS})
         ), locked AS MATERIALIZED (
             SELECT execution.id AS execution_id,
                    input.transition_receipt_execution_generation,
                    input.transition_receipt_activation_attempt_id,
                    input.transition_receipt_target_state
               FROM input
               JOIN sandboxes sandbox ON sandbox.id = input.sandbox_id
               JOIN sandbox_k8s_executions execution ON execution.sandbox_id = sandbox.id
              WHERE sandbox.id = ANY($4::uuid[])
                AND sandbox.active_node_id = $1
                AND input.transition_receipt_kind = $3
                AND input.published_lifecycle = input.transition_receipt_target_state
                -- Retained receipts that no longer match need no sandbox lock.
                AND execution.active
                AND execution.generation = input.transition_receipt_execution_generation
                AND execution.activation_attempt_id = input.transition_receipt_activation_attempt_id
                AND execution.route_activation_id IS NOT NULL
                AND execution.activation_attempt_target_state = input.transition_receipt_target_state
                AND (
                    (
                        input.transition_receipt_target_state = 'created'
                        AND LOWER(TRIM(sandbox.lifecycle)) = 'created'
                    )
                    OR (
                        input.transition_receipt_target_state IN ('started', 'paused')
                        AND execution.state = 'running'
                        AND execution.pod_ip IS NOT NULL
                    )
                )
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = sandbox.id
                       AND d.settled_at IS NULL
                ) IS NULL
              ORDER BY sandbox.id
              FOR NO KEY UPDATE OF sandbox
         ), released AS (
             UPDATE sandbox_k8s_executions execution
                SET activation_attempt_id = NULL,
                    activation_attempt_expires_at = NULL,
                    activation_attempt_target_state = NULL,
                    updated_at = GREATEST(
                        NOW(),
                        clock_timestamp(),
                        execution.updated_at + INTERVAL '1 microsecond'
                    )
               FROM locked
              WHERE execution.id = locked.execution_id
                -- Execution-only writers can change these without the sandbox lock.
                AND execution.active
                AND execution.generation = locked.transition_receipt_execution_generation
                AND execution.activation_attempt_id = locked.transition_receipt_activation_attempt_id
                AND execution.route_activation_id IS NOT NULL
                AND execution.activation_attempt_target_state = locked.transition_receipt_target_state
                AND (
                    locked.transition_receipt_target_state = 'created'
                    OR (execution.state = 'running' AND execution.pod_ip IS NOT NULL)
                )
              RETURNING execution.sandbox_id, locked.transition_receipt_target_state
         )
         UPDATE sandboxes sandbox
            SET lifecycle = released.transition_receipt_target_state,
                placement = CASE
                    WHEN released.transition_receipt_target_state IN ('started', 'paused')
                    THEN 'on_node'
                    ELSE sandbox.placement
                END,
                command_ready_pending = CASE
                    WHEN released.transition_receipt_target_state = 'started'
                    THEN FALSE
                    ELSE sandbox.command_ready_pending
                END,
                current_local_artifact_id = CASE
                    WHEN released.transition_receipt_target_state IN ('started', 'paused')
                     AND sandbox.current_local_artifact_kind = 'disk'
                    THEN NULL
                    ELSE sandbox.current_local_artifact_id
                END,
                current_local_artifact_kind = CASE
                    WHEN released.transition_receipt_target_state IN ('started', 'paused')
                     AND sandbox.current_local_artifact_kind = 'disk'
                    THEN NULL
                    ELSE sandbox.current_local_artifact_kind
                END,
                current_local_artifact_origin = CASE
                    WHEN released.transition_receipt_target_state IN ('started', 'paused')
                     AND sandbox.current_local_artifact_kind = 'disk'
                    THEN NULL
                    ELSE sandbox.current_local_artifact_origin
                END
           FROM released
          WHERE sandbox.id = released.sandbox_id
            AND LOWER(TRIM(sandbox.lifecycle)) NOT IN (
                'suspending', 'suspended', 'quarantined', 'deleting', 'deleted'
            )
         RETURNING sandbox.id"
    );
    let projected = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(query.as_str())))
        .bind(node_id)
        .bind(Json(rows))
        .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
        .bind(&locked)
        .fetch_all(tx.as_sqlx())
        .await?;
    tx.finish().await?;
    Ok(projected)
}

/// The quarantine source of an sbx-manager pause failure, as recorded.
pub const PAUSE_FAILED_QUARANTINE_SOURCE: SandboxQuarantineSource =
    SandboxQuarantineSource::SbxManager;

/// The quarantine reason code of an sbx-manager pause failure, as recorded.
pub const PAUSE_FAILED_QUARANTINE_REASON: SandboxQuarantineReasonCode =
    SandboxQuarantineReasonCode::PauseFailed;

/// Recover a `quarantined` row from an sbx-manager pause failure to the
/// healthy state its node published, clearing the observed failure and
/// retiring the quarantine with a history entry. Returns `true` when the
/// quarantine was retired. `false` may follow a partial write: the
/// `sandboxes` update runs to completion even when the observed-state,
/// history or retirement step matches nothing, so the caller must roll back
/// its transaction on `false`. **Observed projection**: the node reported a
/// definitive healthy runtime state.
///
/// The write re-checks that the row is on `node_id`, still `quarantined`, and
/// still held by `quarantine_id` from an sbx-manager pause failure; the caller
/// holds both the sandbox and the quarantine row `FOR UPDATE` from its
/// selection. The lifecycle check is exact (`lifecycle = 'quarantined'`),
/// where the caller's selection compares `LOWER(TRIM(lifecycle))`: a selected
/// row whose stored text is not canonical, such as ` Quarantined `, returns
/// `false`. The caller must pass its open transaction.
pub async fn recover_published_pause_failed<C>(
    tx: &mut C,
    node_id: NodeId,
    sandbox_id: SandboxId,
    quarantine_id: Uuid,
    target_state: SandboxTransitionTargetState,
    action: SandboxQuarantineHistoryAction,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let quarantine_source = PAUSE_FAILED_QUARANTINE_SOURCE.as_str();
    let quarantine_reason = PAUSE_FAILED_QUARANTINE_REASON.as_str();
    let recovered = sqlx::query_scalar::<_, Uuid>(sql!(
        "WITH recovered AS (
                 UPDATE sandboxes
                    SET lifecycle = $1
                  WHERE id = $2
                    AND active_node_id = $3
                    AND lifecycle = 'quarantined'
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_quarantine_state
                         WHERE sandbox_id = $2
                           AND quarantine_id = $4
                           AND source = $5
                           AND reason_code = $6
                    )
                 RETURNING id
             ),
             observed AS (
                 UPDATE sandbox_observed_states observed
                    SET failure_reason = NULL
                   FROM recovered
                  WHERE observed.sandbox_id = recovered.id
                    AND observed.node_id = $3
                 RETURNING observed.sandbox_id
             ),
             recorded AS (
                 INSERT INTO sandbox_quarantine_history (
                     id, quarantine_id, sandbox_id, occurred_at, source, action,
                     reason_code, message, next_action, attempt_count, evidence
                 )
                 SELECT $7, quarantine.quarantine_id, quarantine.sandbox_id,
                        NOW(), $8, $9, quarantine.reason_code,
                        'node inventory reported a definitive healthy runtime state',
                        NULL, quarantine.attempt_count,
                        quarantine.evidence
                            || jsonb_build_object('recovered_by_node_id', $10::TEXT)
                   FROM sandbox_quarantine_state quarantine
                   JOIN observed ON observed.sandbox_id = quarantine.sandbox_id
                  WHERE quarantine.sandbox_id = $2
                    AND quarantine.quarantine_id = $4
                    AND quarantine.source = $5
                    AND quarantine.reason_code = $6
                 RETURNING sandbox_id, quarantine_id
             ),
             retired AS (
                 DELETE FROM sandbox_quarantine_state quarantine
                  USING recorded
                  WHERE quarantine.sandbox_id = recorded.sandbox_id
                    AND quarantine.quarantine_id = recorded.quarantine_id
                    AND quarantine.source = $5
                    AND quarantine.reason_code = $6
                 RETURNING quarantine.sandbox_id
             )
             SELECT sandbox_id FROM retired"
    ))
    .bind(target_state.as_str())
    .bind(sandbox_id)
    .bind(node_id)
    .bind(quarantine_id)
    .bind(quarantine_source)
    .bind(quarantine_reason)
    .bind(Uuid::now_v7())
    .bind(SandboxQuarantineSource::NodeStatePublish.as_str())
    .bind(action.as_str())
    .bind(node_id.to_string())
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(recovered == Some(sandbox_id.as_uuid()))
}

/// The quarantine source of an sbx-manager resident resume failure, as recorded.
pub const RESIDENT_RESUME_FAILED_QUARANTINE_SOURCE: SandboxQuarantineSource =
    SandboxQuarantineSource::SbxManager;

/// The quarantine reason code of an sbx-manager resident resume failure, as recorded.
pub const RESIDENT_RESUME_FAILED_QUARANTINE_REASON: SandboxQuarantineReasonCode =
    SandboxQuarantineReasonCode::ResidentResumeFailed;

/// Result of attempting to recover a locked `resident_resume_failed`
/// quarantine row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResidentResumeRecoveryOutcome {
    /// Quarantine retired, lifecycle set to `started`, and (if needed)
    /// `recovery_failed` execution reconciled back to `running`.
    Recovered,
    /// Refused before any write because the locked Kubernetes execution or
    /// Direct route identity no longer matched.
    Ineligible,
    /// The recovery CTE did not retire the quarantine after eligibility
    /// checks passed; caller must roll back its transaction.
    CasFailed,
}

/// Recover a `quarantined` row from an sbx-manager resident resume failure to
/// `started` after the owning node publishes an attested running runtime for
/// the same execution with a `state_changed_at` strictly newer than the
/// quarantine's `entered_at`. Locks the matching Kubernetes execution or
/// Direct route identity `FOR UPDATE` before mutating state so concurrent
/// execution retirement or route replacement cannot race with recovery,
/// reconciles a matching `recovery_failed` Kubernetes execution back to
/// `running`, clears the observed failure, and retires the quarantine with a
/// history entry. The caller must pass its open transaction holding
/// `FOR UPDATE` on the sandbox and quarantine rows, and roll back on
/// [`ResidentResumeRecoveryOutcome::CasFailed`].
#[allow(clippy::too_many_arguments)]
pub async fn recover_published_resident_resume_failed<C>(
    tx: &mut C,
    node_id: NodeId,
    sandbox_id: SandboxId,
    quarantine_id: Uuid,
    managed_by: SubstrateKind,
    execution_generation: i64,
    pod_uid: Option<&str>,
    state_changed_at: &str,
) -> Result<ResidentResumeRecoveryOutcome, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let needs_execution_reconcile = match managed_by {
        SubstrateKind::Kubernetes => {
            let Some(trimmed_pod_uid) = pod_uid.map(str::trim).filter(|uid| !uid.is_empty()) else {
                return Ok(ResidentResumeRecoveryOutcome::Ineligible);
            };
            let Some(exec_state) = sqlx::query_scalar::<_, String>(sql!(
                "SELECT e.state
                   FROM sandbox_k8s_executions e
                  WHERE e.sandbox_id = $1
                    AND e.active
                    AND e.generation = $2
                    AND NULLIF(BTRIM(e.pod_uid), '') = $3
                    AND e.pod_ip IS NOT NULL
                    AND e.state IN ('running', 'recovery_failed')
                  FOR UPDATE"
            ))
            .bind(sandbox_id)
            .bind(execution_generation)
            .bind(trimmed_pod_uid)
            .fetch_optional((&mut *tx).into_sqlx())
            .await?
            else {
                return Ok(ResidentResumeRecoveryOutcome::Ineligible);
            };
            exec_state == "recovery_failed"
        }
        SubstrateKind::Space => {
            let matched = crate::direct::route_reads::lock_route_identity_for_execution(
                tx,
                sandbox_id,
                node_id,
                execution_generation,
            )
            .await?;
            if !matched {
                return Ok(ResidentResumeRecoveryOutcome::Ineligible);
            }
            false
        }
    };

    let quarantine_source = RESIDENT_RESUME_FAILED_QUARANTINE_SOURCE.as_str();
    let quarantine_reason = RESIDENT_RESUME_FAILED_QUARANTINE_REASON.as_str();
    let recovered = sqlx::query_scalar::<_, Uuid>(sql!(
        "WITH execution_reconciled AS (
                 UPDATE sandbox_k8s_executions e
                    SET state = 'running',
                        updated_at = GREATEST(
                            NOW(),
                            clock_timestamp(),
                            e.updated_at + INTERVAL '1 microsecond'
                        )
                  WHERE $14::BOOL
                    AND e.sandbox_id = $1
                    AND e.active
                    AND e.generation = $6
                    AND NULLIF(BTRIM(e.pod_uid), '') = NULLIF(BTRIM($7::TEXT), '')
                    AND e.pod_ip IS NOT NULL
                    AND e.state = 'recovery_failed'
                 RETURNING e.sandbox_id
             ),
             recovered AS (
                 UPDATE sandboxes s
                    SET lifecycle = 'started'
                  WHERE s.id = $1
                    AND s.active_node_id = $2
                    AND s.evacuation_restore_target IS NULL
                    AND s.lifecycle = 'quarantined'
                    AND s.managed_by = $8
                    AND (NOT $14::BOOL OR EXISTS (SELECT 1 FROM execution_reconciled))
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_quarantine_state qs
                         WHERE qs.sandbox_id = $1
                           AND qs.quarantine_id = $3
                           AND qs.source = $4
                           AND qs.reason_code = $5
                           AND qs.entered_at < $13::TIMESTAMPTZ
                    )
                 RETURNING s.id
             ),
             observed AS (
                 UPDATE sandbox_observed_states observed
                    SET failure_reason = NULL
                   FROM recovered
                  WHERE observed.sandbox_id = recovered.id
                    AND observed.node_id = $2
                 RETURNING observed.sandbox_id
             ),
             recorded AS (
                 INSERT INTO sandbox_quarantine_history (
                     id, quarantine_id, sandbox_id, occurred_at, source, action,
                     reason_code, message, next_action, attempt_count, evidence
                 )
                 SELECT $9, quarantine.quarantine_id, quarantine.sandbox_id,
                        NOW(), $10, $11, quarantine.reason_code,
                        'node inventory reported an attested running resident execution',
                        NULL, quarantine.attempt_count,
                        quarantine.evidence
                            || jsonb_build_object('recovered_by_node_id', $12::TEXT)
                   FROM sandbox_quarantine_state quarantine
                   JOIN observed ON observed.sandbox_id = quarantine.sandbox_id
                  WHERE quarantine.sandbox_id = $1
                    AND quarantine.quarantine_id = $3
                    AND quarantine.source = $4
                    AND quarantine.reason_code = $5
                 RETURNING sandbox_id, quarantine_id
             ),
             retired AS (
                 DELETE FROM sandbox_quarantine_state quarantine
                  USING recorded
                  WHERE quarantine.sandbox_id = recorded.sandbox_id
                    AND quarantine.quarantine_id = recorded.quarantine_id
                    AND quarantine.source = $4
                    AND quarantine.reason_code = $5
                 RETURNING quarantine.sandbox_id
             )
             SELECT sandbox_id FROM retired"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(quarantine_id)
    .bind(quarantine_source)
    .bind(quarantine_reason)
    .bind(execution_generation)
    .bind(pod_uid)
    .bind(managed_by)
    .bind(Uuid::now_v7())
    .bind(SandboxQuarantineSource::NodeStatePublish.as_str())
    .bind(SandboxQuarantineHistoryAction::RecoveredToStarted.as_str())
    .bind(node_id.to_string())
    .bind(state_changed_at)
    .bind(needs_execution_reconcile)
    .fetch_optional(tx.into_sqlx())
    .await?;
    if recovered == Some(sandbox_id.as_uuid()) {
        Ok(ResidentResumeRecoveryOutcome::Recovered)
    } else {
        Ok(ResidentResumeRecoveryOutcome::CasFailed)
    }
}

/// List the omitted IDs a complete census can mutate. Include active Direct
/// sandboxes without an observation: the census can still tombstone them.
/// The caller locks these IDs along with its explicit reports before writing.
pub async fn census_prune_candidates(
    executor: impl Executor<'_>,
    node_id: NodeId,
    present_sandbox_ids: &[SandboxId],
) -> Result<Vec<SandboxId>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT sandbox_id FROM sandbox_observed_states
          WHERE node_id = $1 AND NOT (sandbox_id = ANY($2))
         UNION
         SELECT id FROM sandboxes
          WHERE active_node_id = $1 AND managed_by = $3 AND NOT (id = ANY($2))"
    ))
    .bind(node_id)
    .bind(present_sandbox_ids)
    .bind(SubstrateKind::Space)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Built once: every input is bound, so the text is the same on every publish.
/// Mirrors the composed statement in [`crate::lost`].
///
/// The interpolated term comes from `pplx_space_sandbox_portability` rather
/// than being spelled here because that crate is the single definition of "are
/// this sandbox's bytes recoverable elsewhere", and a deletion path is exactly
/// where a second spelling does damage.
static PRUNE_ABSENT_NODE_SANDBOXES_QUERY: LazyLock<String> = LazyLock::new(|| {
    let released_with_durable_artifact =
        pplx_space_sandbox_portability::stopped_artifact_durable("s");
    sql!(
        format!(
            "WITH removed AS (
             DELETE FROM sandbox_observed_states sos
             WHERE sos.node_id = $1
               AND sos.sandbox_id = ANY($2)
             RETURNING sos.sandbox_id
         ),
         removed_elements AS (
             SELECT 'sandbox:' || sandbox_id::text AS element
             FROM removed
         ),
         deleted_status AS (
             DELETE FROM node_facet_observed_status nfos
             USING removed_elements
             WHERE nfos.node_id = $1
               AND nfos.facet = $3
               AND nfos.element = removed_elements.element
         ),
         cleared_guest_execution AS (
             UPDATE node_facet_observed_status nfos
                SET observed_payload = nfos.observed_payload - $6::TEXT,
                    updated_at = NOW()
               FROM removed
              WHERE nfos.node_id = $1
                AND nfos.facet = $5
                AND nfos.element = removed.sandbox_id::TEXT
                AND nfos.observed_payload ? $6::TEXT
         ),
         deleted_conditions AS (
             DELETE FROM node_facet_conditions nfc
             USING removed_elements
             WHERE nfc.node_id = $1
               AND nfc.facet = $3
               AND nfc.element = removed_elements.element
         ),
         marked_deleted AS (
             UPDATE sandboxes s
             SET lifecycle = 'deleted',
                 placement = 'unplaced',
                 active_node_id = NULL,
                 target_node_id = NULL,
                 placement_changed_at = NOW(),
                 lifecycle_changed_at = NOW(),
                 updated_at = NOW(),
                 command_ready_pending = FALSE,
                 restore_lease_expires_at = NULL,
                 restore_lease_token = NULL
             WHERE s.active_node_id = $1
               AND s.managed_by = $4
               AND s.lifecycle NOT IN ('deleted', 'deleting')
               AND NOT {released_with_durable_artifact}
               AND s.id = ANY($2)
             RETURNING s.id AS sandbox_id
         )
         DELETE FROM sandbox_snapshot_inventory
         WHERE sandbox_id IN (SELECT sandbox_id FROM removed)
            OR sandbox_id IN (SELECT sandbox_id FROM marked_deleted)"
        )
        .as_str()
    )
});

/// Reconcile a node's complete sandbox census: forget the observations of
/// sandboxes it no longer reports, and tombstone the Direct rows on it that
/// the census omits. **Inference**: the control plane reads absence from a
/// complete census as proof a Direct sandbox is unrecoverable.
///
/// The tombstone skips rows already `deleted` or `deleting`, rows of other
/// substrates (`managed_by` bound to [`SubstrateKind::Space`]) and stopped
/// rows whose artifact is durable
/// ([`pplx_space_sandbox_portability::stopped_artifact_durable`]). The caller
/// decides the census is complete and documents why the absence is sound.
/// Mutate only the captured, advisory-locked candidates. A row that became
/// visible later may be newer than this census and was not locked by it.
/// `network_policy_facet` is the facet name of the per-sandbox network-policy
/// rows it forgets. The caller must pass its open transaction.
pub async fn prune_census_absent_sandboxes<C>(
    tx: &mut C,
    node_id: NodeId,
    locked_candidate_ids: &[SandboxId],
    network_policy_facet: &str,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sqlx::AssertSqlSafe(
        PRUNE_ABSENT_NODE_SANDBOXES_QUERY.as_str(),
    ))
    .bind(node_id)
    .bind(locked_candidate_ids)
    .bind(network_policy_facet)
    .bind(SubstrateKind::Space)
    .bind(pplx_space_sandbox_teardown::observed_states::FACET_SANDBOX_INVENTORY)
    .bind(pplx_space_sandbox_teardown::observed_states::SANDBOX_GUEST_EXECUTION_KEY)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Deletes the stopped Direct sandboxes a node reported absent, and detaches
/// their snapshots' storage locations.
///
/// The delete reads the node's absence as proof that its local rootfs, a
/// stopped sandbox's only copy, is gone. That doesn't hold for a stopped
/// sandbox released from the node once its pinned artifact was durable, so
/// [`pplx_space_sandbox_portability::stopped_artifact_durable`] exempts it,
/// the same term that keeps [`prune_census_absent_sandboxes`]'s
/// `marked_deleted` arm off it.
///
/// The candidates are locked (`FOR UPDATE`) before anything is detached or
/// deleted. Without the lock, a row a concurrent writer moved out of `stopped`
/// after this statement's snapshot was still selected, and the `DELETE`, which
/// rechecks only its join to the CTE after waiting on the row, deleted it.
/// Locking makes Postgres re-evaluate the whole condition against the row that
/// writer committed; only the durability `EXISTS`'s own table scans keep the
/// statement's snapshot.
///
/// Built once: every input is bound.
static DELETE_ABSENT_STOPPED_SANDBOXES: LazyLock<String> = LazyLock::new(|| {
    let released_with_durable_artifact =
        pplx_space_sandbox_portability::stopped_artifact_durable("s");
    sql!(
        format!(
            "WITH deleted AS MATERIALIZED (
                 SELECT s.id
                 FROM sandboxes s
                 WHERE s.active_node_id = $1
                   AND s.managed_by = $3
                   AND s.lifecycle = 'stopped'
                   AND s.id = ANY($2)
                   AND NOT {released_with_durable_artifact}
                 FOR UPDATE OF s
             ),
             detached_storage AS (
                 UPDATE snapshot_storage_locations ssl
                 SET snapshot_id = NULL, orphaned_at = NOW()
                 WHERE ssl.snapshot_id IN (
                     SELECT snapshots.id
                     FROM snapshots
                     JOIN deleted ON deleted.id = snapshots.sandbox_id
                 )
                 RETURNING 1
             )
             DELETE FROM sandboxes s
             USING deleted
             WHERE s.id = deleted.id
             RETURNING s.id"
        )
        .as_str()
    )
});

/// Delete the stopped Direct rows on `node_id` among `absent_sandbox_ids`, the
/// sandboxes its publication reported absent, detaching their snapshots'
/// storage locations, and return the ids deleted. It keeps a row whose
/// `'stop'`-origin pinned artifact is durable
/// ([`pplx_space_sandbox_portability::stopped_artifact_durable`]) and compares
/// the lifecycle exactly (`lifecycle = 'stopped'`). **Inference**: the control
/// plane reads a node's report that a stopped sandbox is absent as proof its
/// only copy is gone.
///
/// The statement takes its own row locks (`FOR UPDATE OF s` in its `deleted`
/// CTE), so they are part of the statement rather than the caller's. Rows
/// with a foreign key to `sandboxes` cascade with the row. Unlike
/// [`crate::delete::delete_with_dependents`] it deletes no row that does not
/// cascade. In the same transaction the caller forgets the node's
/// observations of the absent sandboxes and retires the deleted ones' claimed
/// warm-pool slots. The caller does not run that helper's reconcile-state
/// cleanup either, so their `node_reconcile_queue` and `node_facet_conditions`
/// rows are not deleted here. The caller must pass its open transaction.
pub async fn delete_published_absent_stopped<C>(
    tx: &mut C,
    node_id: NodeId,
    absent_sandbox_ids: &[SandboxId],
) -> Result<Vec<SandboxId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(
        DELETE_ABSENT_STOPPED_SANDBOXES.as_str(),
    ))
    .bind(node_id)
    .bind(absent_sandbox_ids)
    .bind(SubstrateKind::Space)
    .fetch_all(tx.into_sqlx())
    .await?)
}
