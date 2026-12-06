use std::collections::BTreeMap;

use pplx_space_accounts::{ClientId, NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;
use sqlx::types::JsonValue;
use uuid::Uuid;

use crate::{SandboxMetadata, SandboxRecord, SandboxStoreError};

/// Ownership witness captured by an on-demand cold or restore `create`,
/// fencing rollback teardown and row deletion so a lost create cannot tear
/// down or delete a sandbox already claimed by a successor activation or an
/// explicit delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreateRollbackFence {
    pub created_at: time::OffsetDateTime,
    pub active_node_id: Option<NodeId>,
    pub restore_lease_token: Option<Uuid>,
    pub execution_generation: Option<i64>,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    /// When `true`, only a `failed` row (with `restore_lease_token IS NULL`)
    /// matches — used after `finalize_created` loses its CAS, when any live
    /// `creating`, `restoring`, or `started` row belongs to another writer.
    pub only_failed: bool,
}

/// Commit-attributed witness for a `deleting` transition written by
/// [`claim_failed_create_for_delete`].
///
/// Combines the claiming transaction's 64-bit PostgreSQL `xid8`, the tuple's
/// `xmin`, and `sandboxes.lifecycle_changed_at` so compensation and retry
/// re-claims survive ordinary non-lifecycle updates while rejecting aborted
/// claim transactions, current-version [`crate::delete::mark_deleting`]
/// updates, and rolling-upgrade `mark_deleting` updates from older replicas
/// executing a running `delete_sandbox` operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreateRollbackDeleteClaim {
    pub xact_id: u64,
    pub tuple_xmin: u32,
    pub lifecycle_changed_at: time::OffsetDateTime,
}

/// Disposition of [`restore_failed_create_from_deleting`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreRollbackClaimOutcome {
    /// The claim owned `deleting` and restored the row to `failed`.
    Restored,
    /// `allow_restore` was `false`, and the claim still owns `deleting` with no
    /// running `delete_sandbox` blocker.
    StillClaimed,
    /// The row is gone, moved off `deleting`, or belongs to a newer claim.
    Superseded,
    /// A running `delete_sandbox` operation may still be executing on an older
    /// replica (or in preflight before `mark_deleting`); retain the claim and
    /// retry after it finishes.
    DeferredByRunningDelete,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ClaimProgress {
    #[default]
    Unmutated,
    DestructiveDispatched,
    NodeDeleteAdmitted,
    TeardownConfirmed,
}

#[derive(Clone, Copy, Debug, Default)]
struct ClaimSlotState {
    confirmed: Option<CreateRollbackDeleteClaim>,
    tentative: Option<CreateRollbackDeleteClaim>,
    progress: ClaimProgress,
    cancelled: bool,
}

/// Shared slot recording confirmed and in-flight [`CreateRollbackDeleteClaim`]
/// witnesses across retry attempts and asynchronous caller cancellation.
#[derive(Debug, Default)]
pub struct CreateRollbackClaimSlot(std::sync::Mutex<ClaimSlotState>);

impl CreateRollbackClaimSlot {
    pub const fn new() -> Self {
        Self(std::sync::Mutex::new(ClaimSlotState {
            confirmed: None,
            tentative: None,
            progress: ClaimProgress::Unmutated,
            cancelled: false,
        }))
    }

    pub fn is_empty(&self) -> bool {
        let state = *self.0.lock().unwrap_or_else(|p| p.into_inner());
        state.confirmed.is_none() && state.tentative.is_none()
    }

    pub fn confirmed(&self) -> Option<CreateRollbackDeleteClaim> {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).confirmed
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).cancelled
    }

    pub fn cancel_if_undispatched(&self) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        state.cancelled = true;
        state.progress == ClaimProgress::Unmutated
    }

    pub fn try_mark_destructive_dispatched(&self) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if state.progress == ClaimProgress::Unmutated {
            if state.cancelled {
                return false;
            }
            state.progress = ClaimProgress::DestructiveDispatched;
        }
        true
    }

    pub fn clear_unconfirmed_dispatch(&self) {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if state.progress == ClaimProgress::DestructiveDispatched {
            state.progress = ClaimProgress::Unmutated;
        }
    }

    pub fn is_node_delete_admitted(&self) -> bool {
        matches!(
            self.0.lock().unwrap_or_else(|p| p.into_inner()).progress,
            ClaimProgress::NodeDeleteAdmitted | ClaimProgress::TeardownConfirmed
        )
    }

    pub fn mark_node_delete_admitted(&self) {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if matches!(
            state.progress,
            ClaimProgress::Unmutated | ClaimProgress::DestructiveDispatched
        ) {
            state.progress = ClaimProgress::NodeDeleteAdmitted;
        }
    }

    pub fn is_teardown_confirmed(&self) -> bool {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).progress
            == ClaimProgress::TeardownConfirmed
    }

    pub fn mark_teardown_confirmed(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).progress =
            ClaimProgress::TeardownConfirmed;
    }

    pub fn candidates(&self) -> impl Iterator<Item = CreateRollbackDeleteClaim> {
        let state = *self.0.lock().unwrap_or_else(|p| p.into_inner());
        let second = state.confirmed.filter(|c| Some(*c) != state.tentative);
        state.tentative.into_iter().chain(second)
    }

    pub fn set_tentative(&self, claim: CreateRollbackDeleteClaim) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).tentative = Some(claim);
    }

    pub fn confirm(&self, claim: CreateRollbackDeleteClaim) {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        state.confirmed = Some(claim);
        state.tentative = None;
    }

    pub fn clear(&self) {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        *state = ClaimSlotState {
            cancelled: state.cancelled,
            ..Default::default()
        };
    }
}

/// Whether `record` still matches `fence` prior to claiming `deleting`.
pub fn create_rollback_row_matches(record: &SandboxRecord, fence: CreateRollbackFence) -> bool {
    let lifecycle_ok = match record.lifecycle.as_str() {
        "restoring" => {
            !fence.only_failed
                && fence.restore_lease_token.is_some()
                && record.restore_lease_token == fence.restore_lease_token
        }
        "failed" => record.restore_lease_token.is_none(),
        "started" => !fence.only_failed && record.restore_lease_token.is_none(),
        "creating" => {
            !fence.only_failed
                && fence.restore_lease_token.is_none()
                && record.restore_lease_token.is_none()
        }
        _ => false,
    };
    let node_ok = fence.active_node_id.is_none_or(|expected| {
        record
            .active_node_id
            .is_none_or(|actual| actual == expected)
    });
    record.created_at == fence.created_at && lifecycle_ok && node_ok
}

/// Values shared by cold creation and warm-pool adoption.
#[derive(Debug)]
pub struct SandboxCreate<'a> {
    pub id: SandboxId,
    pub name: Option<&'a str>,
    pub user_id: UserId,
    pub org_id: OrgId,
    pub managed_by: &'a str,
    pub template: &'a str,
    pub content_hash: &'a str,
    pub vcpu: Option<i32>,
    pub memory_mib: Option<i32>,
    pub disk_mib: Option<i32>,
    pub disk_io_limits: DiskIoLimits,
    pub env: &'a BTreeMap<String, String>,
    pub metadata: &'a SandboxMetadata,
    pub auto_lifecycle: &'a AutoLifecyclePolicy,
    pub network_policy_override_json: Option<&'a JsonValue>,
    pub egress_profiles: &'a [&'a str],
    /// The client whose activation creates the sandbox's first runtime: the
    /// ECW caller's id, or `native`. Written to `activating_client_id`;
    /// `None` (an activation with no client to attribute) leaves it `NULL`.
    pub activating_client_id: Option<&'a ClientId>,
}

/// Insert an unplaced sandbox. A restore token starts it in `restoring` and
/// sets the lease against the database clock; otherwise it starts in `creating`.
pub async fn insert_unplaced(
    executor: impl Executor<'_>,
    input: &SandboxCreate<'_>,
    volume_encryption: bool,
    restore_lease_token: Option<Uuid>,
    restore_lease_seconds: i64,
) -> Result<(), SandboxStoreError> {
    insert_unplaced_at(
        executor,
        input,
        volume_encryption,
        restore_lease_token,
        restore_lease_seconds,
    )
    .await
    .map(drop)
}

/// [`insert_unplaced`], returning the inserted row's `created_at`.
pub async fn insert_unplaced_at(
    executor: impl Executor<'_>,
    input: &SandboxCreate<'_>,
    volume_encryption: bool,
    restore_lease_token: Option<Uuid>,
    restore_lease_seconds: i64,
) -> Result<time::OffsetDateTime, SandboxStoreError> {
    Ok(sqlx::query_scalar(sql!(
        "INSERT INTO sandboxes (
            id, name, user_id, org_id, managed_by, lifecycle, placement,
            template_id, content_hash, vcpu, memory_mib, disk_mib,
            disk_io_max_operations_per_sec,
            disk_io_max_bandwidth_mib_per_sec, env,
            metadata, auto_lifecycle_json, network_policy_override_json,
            network_policy_generation, volume_encryption,
            restore_lease_token, restore_lease_expires_at,
            preserve_local_artifact_on_restore_failure, egress_profiles,
            activating_client_id
        ) VALUES (
            $1, $2, $3, $4, $5,
            CASE WHEN $18::uuid IS NULL THEN 'creating' ELSE 'restoring' END,
            'unplaced', $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, 1, $17,
            $18,
            CASE WHEN $18::uuid IS NULL
                 THEN NULL
                 ELSE NOW() + make_interval(secs => $19::double precision)
            END,
            $18::uuid IS NOT NULL, $20, $21
        )
        RETURNING created_at"
    ))
    .bind(input.id)
    .bind(input.name)
    .bind(input.user_id)
    .bind(input.org_id)
    .bind(input.managed_by)
    .bind(input.template)
    .bind(input.content_hash)
    .bind(input.vcpu)
    .bind(input.memory_mib)
    .bind(input.disk_mib)
    .bind(i64::try_from(input.disk_io_limits.max_operations_per_sec()).unwrap_or(i64::MAX))
    .bind(i64::try_from(input.disk_io_limits.max_bandwidth_mib_per_sec()).unwrap_or(i64::MAX))
    .bind(sqlx::types::Json(input.env))
    .bind(sqlx::types::Json(input.metadata))
    .bind(sqlx::types::Json(input.auto_lifecycle))
    .bind(input.network_policy_override_json)
    .bind(volume_encryption)
    .bind(restore_lease_token)
    .bind(restore_lease_seconds)
    .bind(input.egress_profiles)
    .bind(input.activating_client_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Insert a sandbox adopted from a warm pool with its existing placement.
/// Substrates without a database node row pass no active node id.
/// The caller owns the transaction that also records the pool claim. The
/// caller must pass its open transaction.
pub async fn insert_pooled<C>(
    tx: &mut C,
    input: &SandboxCreate<'_>,
    active_node_id: Option<NodeId>,
) -> Result<(), SandboxStoreError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
            id, name, user_id, org_id, managed_by, lifecycle, placement,
            active_node_id, target_node_id, placement_changed_at,
            template_id, content_hash, vcpu, memory_mib, disk_mib,
            disk_io_max_operations_per_sec,
            disk_io_max_bandwidth_mib_per_sec, env, metadata,
            auto_lifecycle_json, network_policy_override_json, network_policy_generation,
            egress_profiles, activating_client_id
        )
        VALUES (
            $1, $2, $3, $4, $5, 'paused', 'on_node',
            $6, $6, NOW(),
            $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, 1, $18, $19
        )"
    ))
    .bind(input.id)
    .bind(input.name)
    .bind(input.user_id)
    .bind(input.org_id)
    .bind(input.managed_by)
    .bind(active_node_id)
    .bind(input.template)
    .bind(input.content_hash)
    .bind(input.vcpu)
    .bind(input.memory_mib)
    .bind(input.disk_mib)
    .bind(i64::try_from(input.disk_io_limits.max_operations_per_sec()).unwrap_or(i64::MAX))
    .bind(i64::try_from(input.disk_io_limits.max_bandwidth_mib_per_sec()).unwrap_or(i64::MAX))
    .bind(sqlx::types::Json(input.env))
    .bind(sqlx::types::Json(input.metadata))
    .bind(sqlx::types::Json(input.auto_lifecycle))
    .bind(input.network_policy_override_json)
    .bind(input.egress_profiles)
    .bind(input.activating_client_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Finish a create (or a create that restores from a snapshot) by moving the
/// row to the `lifecycle`, `placement` and `active_node_id` the substrate
/// reported. An **operation step**: it ends the create's in-flight work.
/// Returns whether the row matched; `false` is a lost compare-and-set, not an
/// error.
///
/// The `WHERE` is the guard, and it accepts three rows:
///
/// * a plain create (`restore_operation_id` is `None`) still `creating` with
///   no conflicting `active_node_id`;
/// * a restoring create still `restoring` under that operation's
///   `restore_lease_token`, finishing as `started` or `failed`;
/// * a row already `started` at this placement and node, which a matching
///   activation-completion receipt may have converged while the create waited
///   for command readiness. The write is then idempotent.
///
/// In the third case the row already has the reported lifecycle, placement
/// and node, so a create whose row is already `started` on a different node
/// or placement loses the compare-and-set. When a restoring create matches
/// that case and reports `on_node` with a node, the write also sets
/// `placement_changed_at` to `NOW()` if it is still null; no other case
/// changes that column. `command_ready_pending` is set to `!command_ready`
/// only while the row is `creating` (a row trigger clears it again when the
/// write moves the row to a lifecycle other than `started`). The `WHERE`
/// alone guards the write: it needs no row lock from its caller.
pub async fn finalize_created(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lifecycle: &str,
    placement: &str,
    active_node_id: Option<NodeId>,
    command_ready: bool,
    restore_operation_id: Option<Uuid>,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "UPDATE sandboxes
         SET lifecycle = CASE
                 WHEN $6::uuid IS NOT NULL
                      AND lifecycle = 'started'
                      AND placement = 'on_node'
                      AND active_node_id IS NOT NULL
                 THEN lifecycle
                 ELSE $1
             END,
             placement = CASE
                 WHEN $6::uuid IS NOT NULL
                      AND lifecycle = 'started'
                      AND placement = 'on_node'
                      AND active_node_id IS NOT NULL
                 THEN placement
                 ELSE $2
             END,
             active_node_id = CASE
                 WHEN $6::uuid IS NOT NULL
                      AND lifecycle = 'started'
                      AND placement = 'on_node'
                      AND active_node_id IS NOT NULL
                 THEN active_node_id
                 ELSE $3
             END,
             placement_changed_at = CASE
                 WHEN $6::uuid IS NOT NULL
                      AND $1 = 'started'
                      AND $2 = 'on_node'
                      AND $3 IS NOT NULL
                      AND lifecycle = 'started'
                      AND placement = 'on_node'
                      AND active_node_id IS NOT DISTINCT FROM $3
                 THEN COALESCE(placement_changed_at, NOW())
                 ELSE placement_changed_at
             END,
             command_ready_pending = CASE
                 WHEN lifecycle = 'creating' THEN $5
                 ELSE command_ready_pending
             END,
             preserve_local_artifact_on_restore_failure = CASE
                 WHEN lifecycle = 'restoring' AND $1 IN ('started', 'failed') THEN FALSE
                 ELSE preserve_local_artifact_on_restore_failure
             END
         WHERE id = $4
           AND (
               ($6::uuid IS NULL AND lifecycle = 'creating' AND (active_node_id IS NULL OR active_node_id = $3))
               OR (
                   $6::uuid IS NOT NULL
                   AND lifecycle = 'restoring'
                   AND restore_lease_token = $6
                   AND $1 IN ('started', 'failed')
               )
               OR (
                   $1 = 'started'
                   AND lifecycle = 'started'
                   AND placement = $2
                   AND active_node_id IS NOT DISTINCT FROM $3
               )
           )"
    ))
    .bind(lifecycle)
    .bind(placement)
    .bind(active_node_id)
    .bind(sandbox_id.as_uuid())
    .bind(!command_ready)
    .bind(restore_operation_id)
    .execute(executor.into_sqlx())
    .await?;

    Ok(result.rows_affected() == 1)
}

/// Record the node a just-created sandbox landed on and stamp
/// `placement_changed_at`. An **observed projection** of the substrate's
/// create outcome.
///
/// No lifecycle predicate of its own: the `WHERE` checks only the id. It
/// relies on running between a create's substrate call and
/// [`finalize_created`], on the row that create inserted.
pub async fn record_created_placement(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE sandboxes
                 SET active_node_id = $1,
                     placement_changed_at = NOW()
                 WHERE id = $2"
    ))
    .bind(active_node_id)
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Record post-create `active_node_id` and `placement_changed_at` while the row
/// is still `creating` and unplaced.
pub async fn record_created_placement_if_unplaced_creating(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE sandboxes
         SET active_node_id = $1,
             placement_changed_at = NOW()
         WHERE id = $2
           AND lifecycle = 'creating'
           AND active_node_id IS NULL"
    ))
    .bind(active_node_id)
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Delete the row of a create that failed or was rolled back. An
/// **operation step**: the create's compensation.
///
/// No lifecycle predicate: it deletes the row whatever its lifecycle, relying
/// on the caller to pass only the id its own create inserted. Unlike
/// [`crate::delete::delete_with_dependents`] it clears no dependents beyond
/// what cascades from the row; reconcile state, which does not cascade, is left
/// to the caller. The statement carries no `sql!` locator,
/// as at the call sites it moved from.
pub async fn delete_failed_create(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    sqlx::query("DELETE FROM sandboxes WHERE id = $1")
        .bind(sandbox_id.as_uuid())
        .execute(executor.into_sqlx())
        .await?;
    Ok(())
}

/// Delete a failed `create`'s `sandboxes` row under `FOR UPDATE` when it is
/// still owned by this create and holds no active Kubernetes execution.
/// Returns `true` when the row was deleted or already absent.
///
/// The caller must pass its open transaction.
pub async fn delete_failed_create_if_unclaimed<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_lease_token: Option<Uuid>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if crate::row_locks::lock_lifecycle(&mut *tx, sandbox_id)
        .await?
        .is_none()
    {
        return Ok(true);
    }
    let deleted = sqlx::query(sql!(
        "DELETE FROM sandboxes s
         WHERE s.id = $1
           AND s.active_node_id IS NULL
           AND s.placement = 'unplaced'
           AND (
               ($2::uuid IS NULL AND s.lifecycle = 'creating')
               OR ($2::uuid IS NOT NULL AND s.lifecycle = 'restoring' AND s.restore_lease_token = $2)
           )
           AND NOT EXISTS (
               SELECT 1 FROM sandbox_k8s_executions e
               WHERE e.sandbox_id = s.id AND e.active
           )"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(restore_lease_token)
    .execute(tx.into_sqlx())
    .await?;
    Ok(deleted.rows_affected() > 0)
}

macro_rules! rollback_ownership_where {
    () => {
        "s.id = $1 AND s.created_at = $2
         AND ($3::uuid IS NULL OR s.active_node_id IS NULL OR s.active_node_id = $3)
         AND (
             ($6::text IS NOT NULL AND s.restore_lease_token IS NULL AND s.lifecycle = 'deleting'
              AND (COALESCE(pg_xact_status($6::xid8) = 'committed', TRUE)
                   OR $6::xid8 = pg_current_xact_id_if_assigned())
              AND s.lifecycle_changed_at = $7
              AND (s.xmin::text = $8 OR NOT EXISTS (
                  SELECT 1 FROM public_operations op
                   WHERE op.org_id = s.org_id AND op.target_type = 'sandbox'
                     AND op.target_id IN (s.id::text, 'sbx_' || s.id::text)
                     AND op.kind = 'delete_sandbox' AND op.state = 'running')))
             OR ($6::text IS NULL AND (
                 (s.lifecycle = 'restoring' AND NOT $5::bool AND $4::uuid IS NOT NULL AND s.restore_lease_token = $4)
                 OR (s.restore_lease_token IS NULL AND (
                     s.lifecycle = 'failed'
                     OR (NOT $5::bool AND (s.lifecycle = 'started' OR ($4::uuid IS NULL AND s.lifecycle = 'creating')))))))
         )
         AND ($9::bigint IS NULL OR NOT EXISTS (
             SELECT 1 FROM sandbox_k8s_executions e
              WHERE e.sandbox_id = s.id AND e.generation > $9
         ))"
    };
}

fn bind_rollback_ownership(
    query: &'static str,
    sandbox_id: SandboxId,
    fence: CreateRollbackFence,
    claim: Option<CreateRollbackDeleteClaim>,
) -> sqlx::query::Query<'static, sqlx::Postgres, sqlx::postgres::PgArguments> {
    sqlx::query(query)
        .bind(sandbox_id.as_uuid())
        .bind(fence.created_at)
        .bind(fence.active_node_id)
        .bind(fence.restore_lease_token)
        .bind(fence.only_failed)
        .bind(claim.map(|c| c.xact_id.to_string()))
        .bind(claim.map(|c| c.lifecycle_changed_at))
        .bind(claim.map(|c| c.tuple_xmin.to_string()))
        .bind(fence.execution_generation)
}

/// Lock a failed create's `sandboxes` row and mark it `deleting` when it still
/// matches `fence` (or `prior_claim`'s committed `deleting` transition),
/// returning the commit-attributed [`CreateRollbackDeleteClaim`] witness.
///
/// The caller must pass its open transaction.
pub async fn claim_failed_create_for_delete<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    fence: CreateRollbackFence,
    prior_claim: Option<CreateRollbackDeleteClaim>,
) -> Result<Option<CreateRollbackDeleteClaim>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    use sqlx::Row;
    let query = concat!(
        sql!(
            "UPDATE sandboxes s
             SET lifecycle = 'deleting', restore_lease_token = NULL, restore_lease_expires_at = NULL
             WHERE "
        ),
        rollback_ownership_where!(),
        " RETURNING pg_current_xact_id()::text, s.xmin::text, s.lifecycle_changed_at"
    );
    let row = bind_rollback_ownership(query, sandbox_id, fence, prior_claim)
        .fetch_optional(tx.into_sqlx())
        .await?;
    row.map(|r| {
        let decode = |e| sqlx::Error::Decode(Box::new(e));
        Ok(CreateRollbackDeleteClaim {
            xact_id: r.try_get::<String, _>(0)?.parse().map_err(decode)?,
            tuple_xmin: r.try_get::<String, _>(1)?.parse().map_err(decode)?,
            lifecycle_changed_at: r.try_get(2)?,
        })
    })
    .transpose()
}

/// Compensate or inspect a create-rollback delete claim under `FOR UPDATE`
/// (waiting out any unacknowledged in-flight claim commit or abort). When
/// `allow_restore` is `true`, restores `lifecycle` from `deleting` to `failed`
/// only when `claim` committed, `fence` still matches, and no newer explicit
/// delete or successor execution took ownership; when `false`, reports
/// [`RestoreRollbackClaimOutcome::StillClaimed`],
/// [`RestoreRollbackClaimOutcome::DeferredByRunningDelete`], or
/// [`RestoreRollbackClaimOutcome::Superseded`].
///
/// The caller must pass its open transaction.
pub async fn restore_failed_create_from_deleting<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    fence: CreateRollbackFence,
    claim: CreateRollbackDeleteClaim,
    require_no_active_k8s_exec: bool,
    allow_restore: bool,
) -> Result<RestoreRollbackClaimOutcome, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if crate::row_locks::lock_lifecycle(&mut *tx, sandbox_id)
        .await?
        .is_none()
    {
        return Ok(RestoreRollbackClaimOutcome::Superseded);
    }
    let (restored, can_restore, deferred) = sqlx::query_as::<_, (bool, bool, bool)>(sql!(
        "WITH target AS (
             SELECT s.id,
                    (s.xmin::text = $5 OR NOT EXISTS (
                        SELECT 1 FROM public_operations op
                         WHERE op.org_id = s.org_id AND op.target_type = 'sandbox'
                           AND op.target_id IN (s.id::text, 'sbx_' || s.id::text)
                           AND op.kind = 'delete_sandbox' AND op.state = 'running'
                    )) AS can_restore
               FROM sandboxes s
              WHERE s.id = $1 AND s.created_at = $2
                AND s.restore_lease_token IS NULL AND s.lifecycle = 'deleting'
                AND ($6::uuid IS NULL OR s.active_node_id IS NULL OR s.active_node_id = $6)
                AND (COALESCE(pg_xact_status($3::xid8) = 'committed', TRUE)
                     OR $3::xid8 = pg_current_xact_id_if_assigned())
                AND s.lifecycle_changed_at = $4
                AND ($7::bigint IS NULL OR NOT EXISTS (
                    SELECT 1 FROM sandbox_k8s_executions e
                     WHERE e.sandbox_id = s.id AND e.generation > $7))
                AND (NOT $8::bool OR NOT EXISTS (
                    SELECT 1 FROM sandbox_k8s_executions e
                     WHERE e.sandbox_id = s.id AND e.active))
         ),
         updated AS (
             UPDATE sandboxes s
                SET lifecycle = 'failed', lifecycle_changed_at = NOW(),
                    restore_lease_token = NULL, restore_lease_expires_at = NULL, updated_at = NOW()
               FROM target
              WHERE s.id = target.id AND target.can_restore AND $9::bool
             RETURNING s.id
         )
         SELECT EXISTS (SELECT 1 FROM updated),
                EXISTS (SELECT 1 FROM target WHERE can_restore),
                EXISTS (SELECT 1 FROM target WHERE NOT can_restore)"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(fence.created_at)
    .bind(claim.xact_id.to_string())
    .bind(claim.lifecycle_changed_at)
    .bind(claim.tuple_xmin.to_string())
    .bind(fence.active_node_id)
    .bind(fence.execution_generation)
    .bind(require_no_active_k8s_exec)
    .bind(allow_restore)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(match (restored, can_restore, deferred) {
        (true, _, _) => RestoreRollbackClaimOutcome::Restored,
        (false, true, _) => RestoreRollbackClaimOutcome::StillClaimed,
        (false, false, true) => RestoreRollbackClaimOutcome::DeferredByRunningDelete,
        (false, false, false) => RestoreRollbackClaimOutcome::Superseded,
    })
}

/// Delete a failed create's `sandboxes` row under `FOR UPDATE` when it matches
/// `fence` (or `claim`'s committed `deleting` transition) and no active or
/// successor execution owns the sandbox.
///
/// The caller must pass its open transaction.
pub async fn delete_failed_create_if_owned_or_claimed<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    fence: CreateRollbackFence,
    claim: Option<CreateRollbackDeleteClaim>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if crate::row_locks::lock_lifecycle(&mut *tx, sandbox_id)
        .await?
        .is_none()
    {
        return Ok(false);
    }
    let query = concat!(
        sql!("DELETE FROM sandboxes s WHERE "),
        rollback_ownership_where!(),
        " AND NOT EXISTS (
              SELECT 1 FROM sandbox_k8s_executions e WHERE e.sandbox_id = s.id AND e.active
          )"
    );
    let deleted = bind_rollback_ownership(query, sandbox_id, fence, claim)
        .execute(tx.into_sqlx())
        .await?;
    Ok(deleted.rows_affected() > 0)
}

/// Whether `sandbox_k8s_executions` records any execution strictly newer than
/// `generation` (including retired successor generations).
///
/// The caller must pass its open transaction.
pub async fn has_k8s_execution_after<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
             SELECT 1 FROM sandbox_k8s_executions
              WHERE sandbox_id = $1 AND generation > $2
         )"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation)
    .fetch_one(tx.into_sqlx())
    .await?)
}
