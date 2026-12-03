//! Rows an older release wrote: a value or a column combination the current
//! writers no longer produce, which this release still reads after an
//! upgrade or a rollback.
//!
//! Each function names the older release's writer it stands in for. No
//! current verb writes these rows, since the writer changed.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

use crate::{DbError, Executor, wrote_a_row};

/// A `sandboxes.lifecycle` value that the initial public release's writers
/// and sweepers name and no current control-plane writer stores.
///
/// Only the values a caller seeds are listed; add a variant with its first
/// caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegacyLifecycle {
    /// `starting`: the initial public release's transient-lifecycle sweeper
    /// ages it out (`starting_age`), and no writer stores it today.
    Starting,
    /// `pausing`: aged out by that sweeper's `pausing_age`; no writer stores
    /// it today.
    Pausing,
    /// `resuming`: aged out by that sweeper's `resuming_age`; no writer
    /// stores it today.
    Resuming,
    /// `checkpointing`: aged out by that sweeper's `checkpointing_age`; no
    /// writer stores it today.
    Checkpointing,
    /// `stopping`: no control-plane writer sets it today, so only a row an
    /// older writer left holds it (`action_stamp`'s module docs). A node's
    /// stopped report converges it (`ingest::converge_published_stopped`),
    /// and the transient-lifecycle sweeper's `stopping_age`, already in the
    /// initial public release, ages it out.
    Stopping,
}

impl LegacyLifecycle {
    /// Every value.
    pub const ALL: [Self; 5] = [
        Self::Starting,
        Self::Pausing,
        Self::Resuming,
        Self::Checkpointing,
        Self::Stopping,
    ];

    /// The stored text.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Pausing => "pausing",
            Self::Resuming => "resuming",
            Self::Checkpointing => "checkpointing",
            Self::Stopping => "stopping",
        }
    }

    /// The value whose stored text is `stored`, if it is one of these.
    pub fn from_stored(stored: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|value| value.as_str() == stored)
    }
}

/// A row [`legacy_row`] or [`legacy_row_with_seed_template`] inserts: `on_node`
/// on `active_node_id` when it has one, else unplaced.
#[derive(Clone, Copy, Debug)]
pub struct LegacyRow {
    pub id: SandboxId,
    pub user_id: UserId,
    pub org_id: OrgId,
    pub lifecycle: LegacyLifecycle,
    pub active_node_id: Option<NodeId>,
}

impl LegacyRow {
    fn placement(&self) -> &'static str {
        if self.active_node_id.is_some() {
            "on_node"
        } else {
            "unplaced"
        }
    }
}

/// Insert `row` as a Kubernetes sandbox with no template.
///
/// Stands in for a row an older release left in one of the
/// [`LegacyLifecycle`] values, which the initial public release's
/// transient-lifecycle sweeper ages out: no current writer stores them, so
/// no verb inserts a row in one.
pub async fn legacy_row(executor: impl Executor<'_>, row: LegacyRow) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement,
             active_node_id, network_policy_generation
         )
         VALUES ($1, $2, $3, 'k8s', $4, $5, $6, 1)"
        ))
        .bind(row.id)
        .bind(row.user_id)
        .bind(row.org_id)
        .bind(row.lifecycle.as_str())
        .bind(row.placement())
        .bind(row.active_node_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Insert `row` on the `managed_by` substrate, of template `seed` with
/// content hash `hash-seed`.
///
/// Stands in for the same older-release rows as [`legacy_row`], for a reader
/// that also reads the row's template.
pub async fn legacy_row_with_seed_template(
    executor: impl Executor<'_>,
    row: LegacyRow,
    managed_by: SubstrateKind,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement,
             active_node_id, template_id, content_hash, network_policy_generation
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'seed', 'hash-seed', 1)"
        ))
        .bind(row.id)
        .bind(row.user_id)
        .bind(row.org_id)
        .bind(managed_by)
        .bind(row.lifecycle.as_str())
        .bind(row.placement())
        .bind(row.active_node_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Store `lifecycle` on `sandbox_id`'s row, through the lifecycle triggers,
/// leaving every other column the triggers don't clear as it is. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for an older writer's write of that lifecycle on a live row. No
/// current control-plane writer stores these values.
pub async fn legacy_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lifecycle: LegacyLifecycle,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(sandbox_id)
            .bind(lifecycle.as_str())
            .execute(executor.into_sqlx())
            .await?,
    )
}

/// Unplace `sandbox_id`'s row whatever its lifecycle: clear `placement`,
/// `active_node_id` and `target_node_id`, and stamp `placement_changed_at`
/// with `NOW()`. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist. The row's executions, and the `k8s_node_name` they recorded, stay
/// as they are.
///
/// Stands in for the pod teardown's unplace before it refused `stopped`
/// rows: the initial public release's statement in `clear_pod_tracking_in`
/// (the api's Kubernetes store, under the bumping placement clock), and
/// `pod_tracking::unplace_after_pod_teardown` after the statement moved
/// there, until that verb gained its `lifecycle <> 'stopped'` guard. Both
/// matched on the id alone, so they unplaced a `stopped` row as any other,
/// evacuation marker or not. Today that unplace and its clock-preserving
/// twin refuse a `stopped` row, and the drain releases one only once it is
/// marked, durable and unexecuted
/// (`pod_tracking::release_published_stopped_evacuation`). The activation
/// rollback (`quarantine::converge_activation_rollback`) can leave a
/// `stopped` row unplaced, but leaves `target_node_id` set: it keeps an
/// existing target, or fills it from the active node.
pub async fn stopped_row_unplaced_by_pod_teardown(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement = 'unplaced',
                    active_node_id = NULL,
                    target_node_id = NULL,
                    placement_changed_at = NOW()
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}
