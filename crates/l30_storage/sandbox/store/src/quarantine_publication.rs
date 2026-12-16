//! The internal API's locks of the `sandboxes` rows a node's state
//! publication recovers or projects, taken in the publication's transaction:
//! the rows (and their `sandbox_quarantine_state` episodes) leaving an
//! sbx-manager pause-failed quarantine or, with their active execution, a
//! resident-resume-failed quarantine the node recovered, and the rows taking a published
//! `suspended` projection or quarantine-recovery receipt.
//!
//! The caller keeps its publication transaction and the checks it runs on
//! each locked row, and decides on and issues the recovery and projection
//! writes, such as [`crate::ingest::recover_published_pause_failed`] and
//! [`crate::ingest::finalize_suspended`].

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{
    SandboxCleanupEpisodeId, SandboxId, SandboxLifecycle, SandboxQuarantineHistoryAction,
    SandboxQuarantineReasonCode, SandboxQuarantineRecoveryPolicy, SandboxQuarantineSource,
    SandboxTransitionReceiptKind,
};

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::{
    capture_registered_at, current_suspend_origin_marker_snapshot_ready,
    exact_marker_capture_backup_current, newest_suspend_capture_agreed,
    node_published_execution_identity_matches, node_published_suspend_evidence,
    pre_quarantine_suspend_capture_agreed, started_suspend_finalize_eligibility,
    suspended_projection_lifecycle_eligible_with_node_evidence,
};
use pplx_space_sql_locator::sql;
use sqlx::types::{Json, JsonValue};
use uuid::Uuid;

use crate::ingest::TRANSITION_RECEIPT_RECORD_COLUMNS;

/// One locked pause-failed recovery candidate.
#[derive(Debug, sqlx::FromRow)]
pub struct PauseFailedRecoveryCandidate {
    pub id: SandboxId,
    pub quarantine_id: Uuid,
    /// The lifecycle the node published, `started` or `paused`.
    pub published_lifecycle: String,
    /// The row's stored lifecycle, unparsed.
    pub lifecycle: String,
}

/// Lock, `FOR UPDATE OF s, qs`, each sandbox placed on `node_id` that the
/// node published in `rows_json` (`sandbox_id`, `published_lifecycle`) as
/// `started` or `paused` while it sits `quarantined` (compared trimmed and
/// lower-cased) under an episode of `quarantine_source` and
/// `quarantine_reason`, together with that episode's row. The locks last
/// until the caller's transaction ends. The caller must pass its open
/// transaction.
pub async fn lock_pause_failed_recovery_candidates<C>(
    tx: &mut C,
    node_id: NodeId,
    rows_json: JsonValue,
    quarantine_source: SandboxQuarantineSource,
    quarantine_reason: SandboxQuarantineReasonCode,
) -> Result<Vec<PauseFailedRecoveryCandidate>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_as(sql!(
        "SELECT s.id, qs.quarantine_id, input.published_lifecycle, s.lifecycle
           FROM sandboxes s
           JOIN jsonb_to_recordset($2::jsonb) AS input(
               sandbox_id UUID,
               published_lifecycle TEXT
           ) ON input.sandbox_id = s.id
           JOIN sandbox_quarantine_state qs ON qs.sandbox_id = s.id
          WHERE s.active_node_id = $1
            AND LOWER(TRIM(s.lifecycle)) = 'quarantined'
            AND input.published_lifecycle IN ('started', 'paused')
            AND qs.source = $3
            AND qs.reason_code = $4
          FOR UPDATE OF s, qs"
    ))
    .bind(node_id)
    .bind(Json(rows_json))
    .bind(quarantine_source.as_str())
    .bind(quarantine_reason.as_str())
    .fetch_all(tx.into_sqlx())
    .await?)
}

/// The lifecycle a node publishes for a sandbox it recovered from an
/// sbx-manager resident resume failure, which retires the control plane's
/// episode with the matching history action. Only `paused` is accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResidentResumeFailedRecoveryTarget {
    Paused,
}

impl ResidentResumeFailedRecoveryTarget {
    /// The published and recovered lifecycle.
    pub const fn lifecycle(self) -> SandboxLifecycle {
        match self {
            Self::Paused => SandboxLifecycle::Paused,
        }
    }

    /// The history action that records the recovery.
    pub const fn history_action(self) -> SandboxQuarantineHistoryAction {
        match self {
            Self::Paused => SandboxQuarantineHistoryAction::RecoveredToPaused,
        }
    }
}

/// One locked candidate of
/// [`lock_resident_resume_failed_paused_recovery_candidates`].
#[derive(Debug, sqlx::FromRow)]
pub struct ResidentResumeFailedPausedRecoveryCandidate {
    pub id: SandboxId,
    pub quarantine_id: Uuid,
    /// The row's stored lifecycle, unparsed.
    pub lifecycle: String,
    /// The active execution the node named, by generation and pod UID.
    pub execution_generation: i64,
    pub pod_uid: String,
}

/// Lock, `FOR UPDATE OF s, qs, execution` in sandbox id order, each sandbox placed on `node_id`
/// that sits `quarantined` (compared trimmed and lower-cased) under an
/// episode of `quarantine_source` and `quarantine_reason`, when the node
/// published it in `rows_json` (`sandbox_id`, `published_lifecycle`,
/// `state_changed_at`, `execution_generation`, `pod_uid`) as `target`, with
/// a `state_changed_at` strictly after the episode's `entered_at`, naming the
/// row's active Kubernetes execution exactly by generation and pod UID. That
/// execution must be `running`, or `recovery_failed` with a pod address, and
/// the row must carry no evacuation restore target. The locks last until
/// the caller's transaction ends. The caller must pass its open transaction.
///
/// The time fence binds the report to the episode: an episode is opened,
/// with `entered_at` the control plane's time, only for a row not already
/// quarantined, and a report the node made before that episode carries an
/// earlier `state_changed_at` unless the node's clock runs ahead of the
/// control plane's by more than the time between the two.
pub async fn lock_resident_resume_failed_paused_recovery_candidates<C>(
    tx: &mut C,
    node_id: NodeId,
    rows_json: JsonValue,
    quarantine_source: SandboxQuarantineSource,
    quarantine_reason: SandboxQuarantineReasonCode,
    target: ResidentResumeFailedRecoveryTarget,
) -> Result<Vec<ResidentResumeFailedPausedRecoveryCandidate>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static QUERY: LazyLock<String> =
        LazyLock::new(|| sql!(resident_resume_failed_recovery_candidates_query().as_str()));
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(node_id)
        .bind(Json(rows_json))
        .bind(quarantine_source.as_str())
        .bind(quarantine_reason.as_str())
        .bind(target.lifecycle().as_str())
        .bind(SubstrateKind::Kubernetes)
        .fetch_all(tx.into_sqlx())
        .await?)
}

fn resident_resume_failed_recovery_candidates_query() -> String {
    let identity = node_published_execution_identity_matches(
        "execution",
        "input.execution_generation",
        "NULLIF(BTRIM(input.pod_uid), '')",
        "FALSE",
    );
    format!(
        "SELECT s.id, qs.quarantine_id, s.lifecycle,
                execution.generation AS execution_generation,
                execution.pod_uid
           FROM sandboxes s
           JOIN jsonb_to_recordset($2::jsonb) AS input(
               sandbox_id UUID,
               published_lifecycle TEXT,
               state_changed_at TIMESTAMPTZ,
               execution_generation BIGINT,
               pod_uid TEXT
           ) ON input.sandbox_id = s.id
           JOIN sandbox_quarantine_state qs ON qs.sandbox_id = s.id
           JOIN sandbox_k8s_executions execution
             ON execution.sandbox_id = s.id
            AND execution.active
          WHERE s.active_node_id = $1
            AND s.managed_by = $6
            AND LOWER(TRIM(s.lifecycle)) = 'quarantined'
            AND s.evacuation_restore_target IS NULL
            AND qs.source = $3
            AND qs.reason_code = $4
            AND input.published_lifecycle = $5
            AND input.state_changed_at > qs.entered_at
            AND input.execution_generation IS NOT NULL
            AND NULLIF(BTRIM(input.pod_uid), '') IS NOT NULL
            AND {identity}
            AND (
                execution.state = 'running'
                OR (execution.state = 'recovery_failed' AND execution.pod_ip IS NOT NULL)
            )
          ORDER BY s.id
          FOR UPDATE OF s, qs, execution"
    )
}

/// The decoded row of [`lock_suspended_projection_candidates`], in `SELECT`
/// order: the sandbox id, `clear_marker`, the quarantine episode, the
/// receipt's reason and id, the prior lifecycle, the published artifact's id,
/// kind and origin, the published execution generation and pod UID, and
/// whether the matching running execution was missing its pod UID.
pub type SuspendedProjectionCandidateRow = (
    SandboxId,
    bool,
    Option<Uuid>,
    Option<String>,
    Option<SandboxCleanupEpisodeId>,
    SandboxLifecycle,
    Option<Uuid>,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<bool>,
);

/// The caller's receipt vocabulary, which
/// [`lock_suspended_projection_candidates`] binds as `$3` to `$6`. That
/// function binds `$7` itself, in both of its statements: the
/// `resident_resume_failed` reason the no-receipt recovery branch accepts.
/// The candidate statement also binds `$8`, the rows the prelock locked.
#[derive(Debug, Clone, Copy)]
pub struct SuspendedProjectionBinds {
    /// `$3`, the kind of a quarantine-recovery receipt.
    pub recovery_receipt_kind: SandboxTransitionReceiptKind,
    /// `$4`, the source of an episode a receipt may recover.
    pub quarantine_source: SandboxQuarantineSource,
    /// `$5`, the exact-suspend-artifact recovery policy.
    pub exact_policy: SandboxQuarantineRecoveryPolicy,
    /// `$6`, the exact-or-pre-quarantine-suspend-artifact recovery policy.
    pub exact_or_pre_quarantine_policy: SandboxQuarantineRecoveryPolicy,
}

fn suspended_projection_query(prelock: bool) -> String {
    // Finalizing records the node's suspend; it chooses no restore source.
    let eligibility = started_suspend_finalize_eligibility("s");
    let k8s_current = newest_suspend_capture_agreed("s", true);
    let clear_marker = eligibility.clear_marker;
    let eligible = eligibility.eligible;
    // Recovery may retire only the active execution whose generation the node
    // cleaned. The caller holds the sandbox row lock through finalization.
    let recovery_marker_current = exact_marker_capture_backup_current("s");
    let pre_quarantine_recovery_eligible =
        pre_quarantine_suspend_capture_agreed("s", "recovered_snapshot", "qs.entered_at");
    let committed_suspend_marker_current = current_suspend_origin_marker_snapshot_ready("s");
    let committed_suspend_evidence = format!(
        "input.current_local_artifact_id = s.current_local_artifact_id\n\
         AND input.current_local_artifact_kind = s.current_local_artifact_kind\n\
         AND input.current_local_artifact_origin = s.current_local_artifact_origin\n\
         AND input.current_local_artifact_origin = 'suspend'\n\
         AND ({committed_suspend_marker_current})"
    );
    let node_suspend_evidence = node_published_suspend_evidence("s", "input");
    // A resident resume failure (`$7`) the node later suspended: the node
    // publishes the exact active execution it tore down and a full suspend
    // capture it registered after the episode began. Pod UID is exact here.
    let resident_resume_identity = node_published_execution_identity_matches(
        "execution",
        "input.execution_generation",
        "input.pod_uid",
        "FALSE",
    );
    // The capture, not this backup row, must postdate the episode: a later
    // re-upload of an artifact captured before the quarantine registers
    // late but captured early.
    let rrf_capture_registered_at = capture_registered_at("rrf_snapshot");
    let lifecycle_eligible = suspended_projection_lifecycle_eligible_with_node_evidence(
        "s",
        &committed_suspend_evidence,
        Some("susp_ev.node_evidence"),
    );
    let select_list = if prelock {
        "s.id"
    } else {
        "s.id,
                CASE WHEN LOWER(TRIM(s.lifecycle)) = 'quarantined'
                     THEN FALSE ELSE susp_ev.clear_marker END AS clear_marker,
                CASE WHEN LOWER(TRIM(s.lifecycle)) = 'quarantined'
                     THEN qs.quarantine_id END AS quarantine_id,
                CASE WHEN input.has_unconsumed_recovery_receipt
                          AND LOWER(TRIM(s.lifecycle)) IN ('quarantined', 'restoring')
                     THEN input.transition_receipt_reason_code
                     WHEN susp_ev.resident_resume_evidence
                     THEN qs.reason_code END AS reason_code,
                CASE WHEN input.has_unconsumed_recovery_receipt
                          AND LOWER(TRIM(s.lifecycle)) IN ('quarantined', 'restoring')
                     THEN input.transition_receipt_id
                     WHEN susp_ev.resident_resume_evidence
                     THEN space_uuid_v7() END AS receipt_id,
                LOWER(TRIM(s.lifecycle)) AS prior_lifecycle,
                CASE WHEN susp_ev.node_evidence OR susp_ev.recovery_pins_artifact
                          OR susp_ev.resident_resume_evidence
                     THEN input.current_local_artifact_id END AS published_artifact_id,
                CASE WHEN susp_ev.node_evidence OR susp_ev.recovery_pins_artifact
                          OR susp_ev.resident_resume_evidence
                     THEN input.current_local_artifact_kind END AS published_artifact_kind,
                CASE WHEN susp_ev.node_evidence OR susp_ev.recovery_pins_artifact
                          OR susp_ev.resident_resume_evidence
                     THEN input.current_local_artifact_origin END AS published_artifact_origin,
                CASE WHEN susp_ev.node_evidence OR susp_ev.resident_resume_evidence
                     THEN input.execution_generation END AS published_execution_generation,
                CASE WHEN susp_ev.node_evidence OR susp_ev.resident_resume_evidence
                     THEN input.pod_uid END AS published_pod_uid,
                CASE WHEN susp_ev.resident_resume_evidence
                     THEN FALSE
                     WHEN susp_ev.node_evidence
                     THEN EXISTS (
                         SELECT 1
                           FROM sandbox_k8s_executions execution
                          WHERE execution.sandbox_id = s.id
                            AND execution.active
                            AND execution.state = 'running'
                            AND execution.generation = input.execution_generation
                            AND execution.pod_uid IS NULL
                     ) END AS published_pod_uid_was_missing"
    };
    let locked_and_dispatch_guard = if prelock {
        ""
    } else {
        "s.id = ANY($8::uuid[])
            AND (
                LOWER(TRIM(s.lifecycle)) = 'quarantined'
                OR (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = s.id
                       AND d.settled_at IS NULL
                ) IS NULL
            )
            AND "
    };
    let tail = if prelock {
        "ORDER BY s.id\n            FOR UPDATE OF s"
    } else {
        "FOR UPDATE OF s"
    };
    format!(
        "WITH input AS (
             SELECT published.*,
                    published.transition_receipt_kind = $3
                    AND published.transition_receipt_id IS NOT NULL
                    AND NOT EXISTS (
                        SELECT 1
                          FROM sandbox_quarantine_history consumed
                         WHERE consumed.id = published.transition_receipt_id
                    ) AS has_unconsumed_recovery_receipt
               FROM jsonb_to_recordset($2::jsonb) AS published({TRANSITION_RECEIPT_RECORD_COLUMNS})
         )
         SELECT {select_list}
           FROM sandboxes s
           JOIN input ON input.sandbox_id = s.id
           LEFT JOIN sandbox_quarantine_state qs ON qs.sandbox_id = s.id
           CROSS JOIN LATERAL (
               SELECT ({node_suspend_evidence}) AS node_evidence,
                      ({clear_marker}) AS clear_marker,
                      (
                          LOWER(TRIM(s.lifecycle)) = 'quarantined'
                          AND s.current_local_artifact_id IS NULL
                          AND input.current_local_artifact_id IS NOT NULL
                          AND input.current_local_artifact_kind = 'full'
                          AND input.current_local_artifact_origin = 'suspend'
                      ) AS recovery_pins_artifact,
                      COALESCE((
                          LOWER(TRIM(s.lifecycle)) = 'quarantined'
                          AND qs.source = $4
                          AND qs.reason_code = $7
                          AND input.execution_generation IS NOT NULL
                          AND input.pod_uid IS NOT NULL
                          AND input.current_local_artifact_id IS NOT NULL
                          AND input.current_local_artifact_kind = 'full'
                          AND input.current_local_artifact_origin = 'suspend'
                          AND EXISTS (
                              SELECT 1
                                FROM sandbox_k8s_executions execution
                               WHERE execution.sandbox_id = s.id
                                 AND execution.active
                                 AND execution.state IN ('running', 'recovery_failed')
                                 AND {resident_resume_identity}
                          )
                          AND EXISTS (
                              SELECT 1
                                FROM snapshots rrf_snapshot
                                JOIN snapshot_storage_locations rrf_location
                                  ON rrf_location.snapshot_id = rrf_snapshot.id
                                 AND rrf_location.orphaned_at IS NULL
                               WHERE rrf_snapshot.sandbox_id = s.id
                                 AND rrf_snapshot.source_node_id = s.active_node_id
                                 AND rrf_snapshot.local_artifact_id = input.current_local_artifact_id
                                 AND rrf_snapshot.artifact_kind = 'full'
                                 AND rrf_snapshot.artifact_origin = 'suspend'
                                 AND rrf_snapshot.type = 'full'
                                 AND rrf_snapshot.state = 'ready'
                                 AND {rrf_capture_registered_at} >= qs.entered_at
                          )
                      ), FALSE) AS resident_resume_evidence
           ) susp_ev
          WHERE {locked_and_dispatch_guard}s.active_node_id = $1
            AND input.published_lifecycle = 'suspended'
            AND (
                (
                    {lifecycle_eligible}
                    AND (
                        NOT input.has_unconsumed_recovery_receipt
                        OR LOWER(TRIM(s.lifecycle)) != 'restoring'
                    )
                    AND {eligible}
                    AND (susp_ev.node_evidence
                         OR NOT (susp_ev.clear_marker OR s.current_local_artifact_id IS NULL)
                         OR {k8s_current})
                )
                OR (
                    susp_ev.resident_resume_evidence
                    AND input.has_unconsumed_recovery_receipt IS NOT TRUE
                )
                OR (
                    input.has_unconsumed_recovery_receipt
                    AND input.transition_receipt_kind = $3
                    AND input.transition_receipt_target_state = 'suspended'
                    AND input.transition_receipt_recovery_policy IN ($5, $6)
                    AND input.transition_receipt_execution_generation IS NOT NULL
                    AND LOWER(TRIM(s.lifecycle)) = 'quarantined'
                    AND qs.quarantine_id = input.transition_receipt_id
                    AND qs.source = $4
                    AND qs.reason_code = input.transition_receipt_reason_code
                    AND qs.entered_from_lifecycle = 'restoring'
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions execution
                         WHERE execution.sandbox_id = s.id
                           AND execution.active
                           AND execution.generation = input.transition_receipt_execution_generation
                    )
                    AND (
                        (
                            s.current_local_artifact_id = input.current_local_artifact_id
                            AND {recovery_marker_current}
                        )
                        OR (
                            input.transition_receipt_recovery_policy = $6
                            AND s.current_local_artifact_id IS NULL
                            AND (
                                (
                                    input.current_local_artifact_id IS NULL
                                    AND input.current_local_artifact_kind IS NULL
                                    AND input.current_local_artifact_origin IS NULL
                                )
                                OR (
                                    input.current_local_artifact_id IS NOT NULL
                                    AND input.current_local_artifact_kind = 'full'
                                    AND input.current_local_artifact_origin = 'suspend'
                                )
                            )
                            AND EXISTS (
                                SELECT 1
                                  FROM snapshots recovered_snapshot
                                  JOIN snapshot_storage_locations recovered_location
                                    ON recovered_location.snapshot_id = recovered_snapshot.id
                                   AND recovered_location.orphaned_at IS NULL
                                 WHERE recovered_snapshot.sandbox_id = s.id
                                   AND recovered_snapshot.local_artifact_id IS NOT DISTINCT FROM input.current_local_artifact_id
                                   AND {pre_quarantine_recovery_eligible}
                            )
                        )
                    )
                )
            )
          {tail}",
    )
}

fn suspended_projection_candidates_query() -> String {
    suspended_projection_query(false)
}

fn suspended_projection_prelock_query() -> String {
    suspended_projection_query(true)
}

/// Lock, `FOR UPDATE OF s`, the sandboxes placed on `node_id` that the node
/// published in `rows_json` (a recordset of
/// [`TRANSITION_RECEIPT_RECORD_COLUMNS`]) as `suspended`, when the row may
/// take the suspended projection or the published quarantine-recovery
/// receipt is fenced to its episode and active execution generation, or the
/// row is quarantined by an sbx-manager resident resume failure and the node
/// published the exact active execution it suspended with a full suspend
/// capture this node first registered after the episode began. That last
/// candidate carries the episode's reason and a fresh history id, so the
/// caller records and retires the episode as it does for a receipt. The
/// locks last until the caller's transaction ends. The caller must pass its
/// open transaction.
pub async fn lock_suspended_projection_candidates<C>(
    tx: &mut C,
    node_id: NodeId,
    rows_json: JsonValue,
    binds: SuspendedProjectionBinds,
) -> Result<Vec<SuspendedProjectionCandidateRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // Acquire `FOR UPDATE OF s` in a separate statement before checking
    // unsettled dispatches so READ COMMITTED takes a fresh snapshot. Preserve
    // suspending evidence and quarantined recovery fencing in the prelock so
    // ineligible rows are not held locked for the transaction.
    static PRELOCK_QUERY: LazyLock<String> =
        LazyLock::new(|| sql!(suspended_projection_prelock_query().as_str()));
    let locked: Vec<Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(PRELOCK_QUERY.as_str()))
        .bind(node_id)
        .bind(Json(&rows_json))
        .bind(binds.recovery_receipt_kind.as_str())
        .bind(binds.quarantine_source.as_str())
        .bind(binds.exact_policy.as_str())
        .bind(binds.exact_or_pre_quarantine_policy.as_str())
        .bind(SandboxQuarantineReasonCode::ResidentResumeFailed.as_str())
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
    if locked.is_empty() {
        return Ok(Vec::new());
    }
    static QUERY: LazyLock<String> =
        LazyLock::new(|| sql!(suspended_projection_candidates_query().as_str()));
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(node_id)
        .bind(Json(rows_json))
        .bind(binds.recovery_receipt_kind.as_str())
        .bind(binds.quarantine_source.as_str())
        .bind(binds.exact_policy.as_str())
        .bind(binds.exact_or_pre_quarantine_policy.as_str())
        .bind(SandboxQuarantineReasonCode::ResidentResumeFailed.as_str())
        .bind(&locked)
        .fetch_all(tx.into_sqlx())
        .await?)
}
