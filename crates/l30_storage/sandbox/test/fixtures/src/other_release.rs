//! Rows another release wrote: a value or a column combination the current
//! writers no longer produce, or one a newer release adds, which this
//! release still reads after an upgrade or a rollback.
//!
//! Each function names the other release's writer it stands in for. No
//! current verb writes these rows, since the writer changed or is newer.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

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

/// Put a restore lease under `token`, expiring five minutes from now, on
/// `sandbox_id`'s row, but only while it is `restoring` with an evacuation
/// marker. Fails with `DbErrorKind::NotFound` when no such row exists.
///
/// Stands in for an earlier release's evacuation restore claim, which kept
/// the lease a memory drop's seal (`memory_drop::seal`) held on the
/// `suspended` row as it moved the row to `restoring`. This release's claim
/// (`restore_lease::claim_evacuation_restore`) refuses a sealed row, so no
/// current verb leaves a marked `restoring` row leased.
pub async fn evacuation_restore_kept_seal_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE id = $1
            AND lifecycle = 'restoring'
            AND evacuation_restore_target IS NOT NULL"
        ))
        .bind(sandbox_id)
        .bind(token)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Clear `pod_materialized_at` on `sandbox_id`'s execution at `generation`,
/// only while it holds a pod UID. Fails with `DbErrorKind::NotFound` when no
/// such execution exists.
///
/// Stands in for an execution whose pod UID the initial public release's
/// execution store recorded before the `pod_materialized_at` column existed,
/// and which no backfill has stamped since. Today's writers
/// (`materialize::record_pod_metadata` and the writers that clear a UID)
/// stamp the column in the statement that records or clears the UID, so no
/// current verb leaves a UID without it.
pub async fn pod_recorded_before_materialization_record(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET pod_materialized_at = NULL
              WHERE sandbox_id = $1 AND generation = $2 AND pod_uid IS NOT NULL"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Record pod UID `pod-uid-6` on `sandbox_id`'s execution at generation 6,
/// leaving `pod_materialized_at` as it is. Fails with
/// `DbErrorKind::NotFound` when that execution doesn't exist.
///
/// Stands in for the same older writer as
/// [`pod_recorded_before_materialization_record`], on an execution retired
/// without a pod: the initial public release's execution store recorded a
/// UID without stamping a column it didn't have yet, which no current verb
/// does.
pub async fn generation_6_pod_uid_recorded_unstamped(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET pod_uid = 'pod-uid-6'
                  WHERE sandbox_id = $1 AND generation = 6"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Store `text`, a lifecycle outside the stored vocabulary, on `sandbox_id`'s
/// row through the lifecycle triggers. Fails with `DbErrorKind::NotFound`
/// when the row doesn't exist.
///
/// Stands in for two kinds of row a reader meets after an upgrade or a
/// rollback. One is a non-canonical spelling of a stored value (padded or
/// differently cased), which writers before the stored vocabulary could
/// leave: `sandboxes.lifecycle` has no CHECK, and the readers have compared
/// it trimmed and lower-cased since the initial public release. The other
/// is a lifecycle a newer release adds, read by a binary that predates it,
/// which the reader under test has an unknown-lifecycle arm for. No current
/// writer stores either.
pub async fn unrecognized_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    text: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(sandbox_id)
            .bind(text)
            .execute(executor.into_sqlx())
            .await?,
    )
}

/// Replace the action of the first stage of `sandbox_id`'s stored
/// auto-lifecycle policy with `future_delete`. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a policy a newer release's create or update stored, with an
/// action this build's `AutoLifecyclePolicy` can't parse, read by this
/// binary after a rollback: the delete-completion consumer defers such a
/// receipt as an unreadable policy rather than acknowledging it. This
/// release's writers store only the actions it parses.
pub async fn auto_lifecycle_action_from_a_newer_release(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET auto_lifecycle_json = jsonb_set(
                auto_lifecycle_json,
                '{stages,0,action}',
                '\"future_delete\"'::jsonb
            )
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Record `pod_uid` on `sandbox_id`'s execution at `generation` in `state`,
/// with no `pod_materialized_at`. Fails with `DbErrorKind::NotFound` when
/// that execution doesn't exist.
///
/// Stands in for the same older writer as
/// [`pod_recorded_before_materialization_record`]: the initial public
/// release's execution store recorded a pod UID, and the `created` or
/// `running` state it moved to, before the stamp column existed. Today's
/// writers stamp the column in the statement that records the UID.
pub async fn pod_uid_recorded_unstamped(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
    state: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET pod_uid = $3, state = $4, pod_materialized_at = NULL
          WHERE sandbox_id = $1 AND generation = $2"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .bind(pod_uid)
        .bind(state)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Clear `pod_materialized_at` on `sandbox_id`'s execution at `generation`,
/// whatever its pod UID. Fails with `DbErrorKind::NotFound` when that
/// execution doesn't exist.
///
/// Stands in for the same older writer as
/// [`pod_recorded_before_materialization_record`], for a caller that has
/// just recorded the UID through a current writer: no current verb clears
/// the stamp.
pub async fn pod_materialized_at_cleared(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET pod_materialized_at = NULL
          WHERE sandbox_id = $1 AND generation = $2"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Clear the pod UID and IP of `sandbox_id`'s active execution at
/// `generation` and return it to `creating`, leaving `pod_materialized_at`
/// as it is. Fails with `DbErrorKind::NotFound` when no such active
/// execution exists.
///
/// Stands in for the re-materialization clear of a release from before the
/// `pod_materialized_at` record, run by an older replica after a rollback:
/// it cleared the pod without touching a column it didn't know. Today's
/// clear (`k8s_executions::claim::reset_to_creating`) stamps the pod it
/// clears, so no current verb leaves this write.
pub async fn rematerialization_clear_before_the_record(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET pod_uid = NULL, pod_ip = NULL, state = 'creating', updated_at = NOW()
          WHERE sandbox_id = $1 AND generation = $2 AND active"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Insert `sandbox_id`'s active execution at generation 7 for `pod_name` in
/// namespace `space`, state `created` with pod UID `started-pod-uid` and IP
/// `10.90.0.7`, its activation attempt and route both `route`.
///
/// Stands in for a start from a release before the selected-route refresh
/// promoted such an execution: it stored the pod's IP and left the
/// execution `created`. Today's pod record
/// (`materialize::record_pod_metadata`) and placement refresh
/// (`k8s_executions::pod_placement`) move an execution with an IP to
/// `running`, so no current verb leaves it `created`.
pub async fn created_execution_with_pod_ip(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    pod_name: &str,
    route: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
                 (sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_ip,
                  state, active, activation_attempt_id, route_activation_id)
             VALUES ($1, 7, $2, 'space', 'started-pod-uid', '10.90.0.7',
                     'created', TRUE, $3, $3)"
        ))
        .bind(sandbox_id)
        .bind(pod_name)
        .bind(route)
        .execute(executor.into_sqlx())
        .await?,
    )
}
