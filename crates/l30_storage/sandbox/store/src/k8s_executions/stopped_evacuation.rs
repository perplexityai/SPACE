//! Guarded execution reservation node drain's stopped evacuation takes on an
//! expired stay-stopped runtime upgrade under [`crate::row_locks::lock_id`].

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_durations::PositiveDuration;
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sandbox_portability::current_disk_artifact_backup_ready;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoppedEvacuationUpgradeGuard {
    BeforeClaim { allow_new_claims: bool },
    UnderClaim,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpiredUpgradeReservation {
    pub sandbox_id: SandboxId,
    pub source_node_id: NodeId,
    pub guard: StoppedEvacuationUpgradeGuard,
    pub generation: i64,
    pub expired: SandboxActivationAttemptId,
    pub reserved: SandboxActivationAttemptId,
    pub lease_ttl: PositiveDuration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpgradeReservationRefresh {
    pub sandbox_id: SandboxId,
    pub drain_guard: Option<(NodeId, StoppedEvacuationUpgradeGuard)>,
    pub generation: i64,
    pub reserved: SandboxActivationAttemptId,
    pub operation_id: Uuid,
    pub lease_ttl: PositiveDuration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiredUpgradeReservationOutcome {
    Reserved,
    ClaimMoved,
    GuardLost,
}

static RESERVE_EXPIRED_UPGRADE: LazyLock<String> = LazyLock::new(|| {
    let durable = current_disk_artifact_backup_ready("s");
    // Separate CTEs distinguish a lost drain/residency guard from a moved claim in one round-trip.
    sql!(format!(
        "WITH eligible AS (
             SELECT s.id FROM sandboxes s
              WHERE s.id = $1 AND s.active_node_id = $2 AND s.lifecycle = 'stopped'
                AND (($3 AND s.evacuation_restore_target = 'stopped')
                     OR (NOT $3 AND s.evacuation_restore_target IS NULL AND $4
                         AND (s.current_local_artifact_id IS NULL OR {durable})))
                AND EXISTS (SELECT 1 FROM nodes n
                             WHERE n.id = $2 AND n.drain_phase = $5
                               AND n.drain_mode = $6 AND n.drain_engine IS NULL)
         ),
         reserved AS (
             UPDATE sandbox_k8s_executions e
                SET activation_attempt_id = $9,
                    activation_attempt_expires_at = GREATEST(NOW(), clock_timestamp()) + make_interval(secs => $10),
                    updated_at = GREATEST(NOW(), clock_timestamp(), e.updated_at + INTERVAL '1 microsecond')
               FROM eligible
              WHERE e.sandbox_id = eligible.id AND e.active AND e.generation = $7
                AND e.activation_attempt_id = $8
                AND e.activation_attempt_target_state = 'stopped'
                AND e.activation_attempt_expires_at <= GREATEST(NOW(), clock_timestamp())
                AND e.runtime_upgrade_operation_id IS NOT NULL
             RETURNING 1
         )
         SELECT EXISTS (SELECT 1 FROM eligible), EXISTS (SELECT 1 FROM reserved)"
    ))
});

static REFRESH_UPGRADE_RESERVATION: LazyLock<String> = LazyLock::new(|| {
    let durable = current_disk_artifact_backup_ready("s");
    sql!(format!(
        "UPDATE sandbox_k8s_executions e
            SET activation_attempt_expires_at = GREATEST(NOW(), clock_timestamp()) + make_interval(secs => $10),
                updated_at = GREATEST(NOW(), clock_timestamp(), e.updated_at + INTERVAL '1 microsecond')
           FROM sandboxes s
          WHERE s.id = $1 AND e.sandbox_id = s.id AND e.active AND e.generation = $7
            AND e.activation_attempt_id = $8
            AND e.activation_attempt_target_state = 'stopped'
            AND e.runtime_upgrade_operation_id = $9
            AND e.activation_attempt_expires_at > GREATEST(NOW(), clock_timestamp())
            AND (($2::UUID IS NULL AND NOT (
                    s.lifecycle = 'stopped'
                    AND s.evacuation_restore_target IS NOT DISTINCT FROM 'stopped'
                    AND EXISTS (SELECT 1 FROM nodes n_fd
                                 WHERE n_fd.id = s.active_node_id AND n_fd.drain_phase = $5
                                   AND n_fd.drain_mode = $6 AND n_fd.drain_engine IS NULL)))
                 OR ($2::UUID IS NOT NULL AND s.active_node_id = $2 AND s.lifecycle = 'stopped'
                     AND (($3 AND s.evacuation_restore_target = 'stopped')
                          OR (NOT $3 AND s.evacuation_restore_target IS NULL AND $4
                              AND (s.current_local_artifact_id IS NULL OR {durable})))
                     AND EXISTS (SELECT 1 FROM nodes n
                                  WHERE n.id = $2 AND n.drain_phase = $5
                                    AND n.drain_mode = $6 AND n.drain_engine IS NULL)))"
    ))
});

/// Reserve `reservation.expired`'s ended stay-stopped upgrade claim while
/// `reservation.guard` holds; `tx` must be an open transaction in which
/// [`crate::row_locks::lock_id`] has locked `reservation.sandbox_id`.
pub async fn reserve_expired_upgrade<C>(
    tx: &mut C,
    reservation: ExpiredUpgradeReservation,
) -> Result<ExpiredUpgradeReservationOutcome, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (under_claim, allow_new_claims) = match reservation.guard {
        StoppedEvacuationUpgradeGuard::UnderClaim => (true, false),
        StoppedEvacuationUpgradeGuard::BeforeClaim { allow_new_claims } => {
            (false, allow_new_claims)
        }
    };
    let (guard_held, reserved_row): (bool, bool) =
        sqlx::query_as(sqlx::AssertSqlSafe(RESERVE_EXPIRED_UPGRADE.as_str()))
            .bind(reservation.sandbox_id)
            .bind(reservation.source_node_id)
            .bind(under_claim)
            .bind(allow_new_claims)
            .bind(NodeDrainPhase::Draining.as_str())
            .bind(NodeDrainMode::Forced.as_str())
            .bind(reservation.generation)
            .bind(reservation.expired)
            .bind(reservation.reserved)
            .bind(reservation.lease_ttl.get().as_secs_f64())
            .fetch_one(tx.into_sqlx())
            .await?;
    Ok(match (guard_held, reserved_row) {
        (false, _) => ExpiredUpgradeReservationOutcome::GuardLost,
        (true, false) => ExpiredUpgradeReservationOutcome::ClaimMoved,
        (true, true) => ExpiredUpgradeReservationOutcome::Reserved,
    })
}

/// Renew `refresh.reserved`'s live stay-stopped upgrade reservation right
/// before a pod delete or node abandon; `tx` must be an open transaction in
/// which [`crate::row_locks::lock_id`] has locked `refresh.sandbox_id`.
pub async fn refresh_upgrade_reservation<C>(
    tx: &mut C,
    refresh: UpgradeReservationRefresh,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (source_node_id, under_claim, allow_new_claims) = match refresh.drain_guard {
        Some((node_id, StoppedEvacuationUpgradeGuard::UnderClaim)) => (Some(node_id), true, false),
        Some((node_id, StoppedEvacuationUpgradeGuard::BeforeClaim { allow_new_claims })) => {
            (Some(node_id), false, allow_new_claims)
        }
        None => (None, false, false),
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(REFRESH_UPGRADE_RESERVATION.as_str()))
        .bind(refresh.sandbox_id)
        .bind(source_node_id)
        .bind(under_claim)
        .bind(allow_new_claims)
        .bind(NodeDrainPhase::Draining.as_str())
        .bind(NodeDrainMode::Forced.as_str())
        .bind(refresh.generation)
        .bind(refresh.reserved)
        .bind(refresh.operation_id)
        .bind(refresh.lease_ttl.get().as_secs_f64())
        .execute(tx.into_sqlx())
        .await?
        .rows_affected();
    Ok(rows == 1)
}
