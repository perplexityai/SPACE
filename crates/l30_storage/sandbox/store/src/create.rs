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

/// Ownership witness captured by an on-demand cold or restore `create` to fence
/// rollback teardown and row deletion against successor activations or deletes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreateRollbackFence {
    pub created_at: time::OffsetDateTime,
    pub active_node_id: Option<NodeId>,
    pub restore_lease_token: Option<Uuid>,
    pub execution_generation: Option<i64>,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    /// Match only a `failed` row with `restore_lease_token IS NULL` (lost CAS).
    pub only_failed: bool,
}

/// Commit-attributed witness (`xid8` + `xmin` + `lifecycle_changed_at`) for a
/// `deleting` transition written by [`claim_failed_create_for_delete`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreateRollbackDeleteClaim {
    pub xact_id: u64,
    pub tuple_xmin: u32,
    pub lifecycle_changed_at: time::OffsetDateTime,
}

/// Disposition of [`restore_failed_create_from_deleting`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreRollbackClaimOutcome {
    Restored,
    StillClaimed,
    Superseded,
    DeferredByRunningDelete,
}

#[derive(Clone, Copy, Debug, Default)]
struct ClaimSlotState {
    confirmed: Option<CreateRollbackDeleteClaim>,
    tentative: Option<CreateRollbackDeleteClaim>,
    dispatched: bool,
    uncertain_until: Option<std::time::Instant>,
    in_flight_ambiguous: bool,
    worker_admitted: bool,
    pod_deleted: bool,
    pods_swept: bool,
    teardown_confirmed: bool,
    cancelled: bool,
}

/// Shared slot recording confirmed and in-flight [`CreateRollbackDeleteClaim`]
/// witnesses across retry attempts and asynchronous caller cancellation.
#[derive(Debug, Default)]
pub struct CreateRollbackClaimSlot {
    state: std::sync::Mutex<ClaimSlotState>,
    #[cfg(any(test, feature = "test-support"))]
    clock: Option<std::sync::Mutex<std::time::Instant>>,
}

impl CreateRollbackClaimSlot {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn new_paused_for_tests() -> Self {
        Self {
            state: std::sync::Mutex::new(ClaimSlotState::default()),
            clock: Some(std::sync::Mutex::new(std::time::Instant::now())),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn advance_clock_for_tests(&self, delta: std::time::Duration) {
        if let Some(clock) = &self.clock {
            let mut now = clock.lock().unwrap_or_else(|p| p.into_inner());
            *now += delta;
        }
    }

    fn now(&self) -> std::time::Instant {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(clock) = &self.clock {
            return *clock.lock().unwrap_or_else(|p| p.into_inner());
        }
        std::time::Instant::now()
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, ClaimSlotState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn is_empty(&self) -> bool {
        let s = *self.inner();
        s.confirmed.is_none() && s.tentative.is_none()
    }

    pub fn confirmed(&self) -> Option<CreateRollbackDeleteClaim> {
        self.inner().confirmed
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner().cancelled
    }

    const fn is_unmutated(s: &ClaimSlotState) -> bool {
        let mut_flag = s.dispatched
            || s.in_flight_ambiguous
            || s.worker_admitted
            || s.pod_deleted
            || s.pods_swept;
        !mut_flag && !s.teardown_confirmed && s.uncertain_until.is_none()
    }

    pub fn cancel_if_undispatched(&self) -> bool {
        let mut s = self.inner();
        s.cancelled = true;
        Self::is_unmutated(&s)
    }

    pub fn try_mark_destructive_dispatched(&self) -> bool {
        let mut s = self.inner();
        if Self::is_unmutated(&s) {
            if s.cancelled {
                return false;
            }
            s.dispatched = true;
        }
        true
    }

    pub fn clear_unconfirmed_dispatch(&self) {
        self.inner().dispatched = false;
    }

    pub fn has_uncertain_dispatch(&self) -> bool {
        let s = *self.inner();
        s.uncertain_until.is_some() || s.in_flight_ambiguous
    }

    pub fn has_in_flight_ambiguous_dispatch(&self) -> bool {
        self.inner().in_flight_ambiguous
    }

    pub fn mark_uncertain_dispatch(&self, window: std::time::Duration) {
        let (dl, mut s) = (self.now() + window, self.inner());
        (s.dispatched, s.uncertain_until) =
            (false, Some(s.uncertain_until.map_or(dl, |d| d.max(dl))));
    }

    pub fn mark_in_flight_uncertain_dispatch(&self, window: std::time::Duration) {
        let (dl, mut s) = (self.now() + window, self.inner());
        s.dispatched = false;
        s.in_flight_ambiguous = true;
        s.uncertain_until = Some(s.uncertain_until.map_or(dl, |d| d.max(dl)));
    }

    pub fn clear_expired_uncertain_dispatch(&self) {
        let (now, mut s) = (self.now(), self.inner());
        if !s.in_flight_ambiguous && s.uncertain_until.is_some_and(|d| now >= d) {
            (s.uncertain_until, s.dispatched) = (None, false);
        }
    }

    pub fn clear_fence_serialized_uncertain_dispatch(&self) {
        let (now, mut s) = (self.now(), self.inner());
        if s.uncertain_until.is_none_or(|d| now >= d) {
            (s.uncertain_until, s.in_flight_ambiguous, s.dispatched) = (None, false, false);
        }
    }

    pub fn uncertain_dispatch_remaining(&self) -> Option<std::time::Duration> {
        let (now, u) = (self.now(), self.inner().uncertain_until);
        u.and_then(|d| d.checked_duration_since(now))
            .filter(|d| !d.is_zero())
    }

    pub fn is_worker_delete_admitted(&self) -> bool {
        let s = *self.inner();
        s.worker_admitted || s.teardown_confirmed
    }

    pub fn mark_worker_delete_admitted(&self) {
        let mut s = self.inner();
        (s.worker_admitted, s.uncertain_until) = (true, None);
        (s.in_flight_ambiguous, s.dispatched) = (false, false);
    }

    pub fn mark_pod_deleted(&self) {
        let mut s = self.inner();
        (s.pod_deleted, s.dispatched) = (true, false);
    }

    pub fn are_pods_deleted(&self) -> bool {
        let s = *self.inner();
        s.pods_swept || s.teardown_confirmed
    }

    pub fn mark_pods_deleted(&self) {
        let mut s = self.inner();
        (s.pods_swept, s.dispatched) = (true, false);
    }

    pub fn is_teardown_confirmed(&self) -> bool {
        self.inner().teardown_confirmed
    }

    pub fn mark_teardown_confirmed(&self) {
        let mut s = self.inner();
        (s.teardown_confirmed, s.uncertain_until) = (true, None);
        (s.in_flight_ambiguous, s.dispatched) = (false, false);
    }

    pub fn blocks_claim_release(&self) -> bool {
        let s = *self.inner();
        s.worker_admitted
            || s.uncertain_until.is_some()
            || s.in_flight_ambiguous
            || s.pod_deleted
            || s.teardown_confirmed
    }

    pub fn candidates(&self) -> impl Iterator<Item = CreateRollbackDeleteClaim> {
        let s = *self.inner();
        let (t, c) = (s.tentative, s.confirmed);
        t.into_iter().chain(c.filter(move |x| Some(*x) != t))
    }

    pub fn set_tentative(&self, claim: CreateRollbackDeleteClaim) {
        self.inner().tentative = Some(claim);
    }

    pub fn confirm(&self, claim: CreateRollbackDeleteClaim) {
        let mut s = self.inner();
        (s.confirmed, s.tentative) = (Some(claim), None);
    }

    pub fn clear(&self) {
        let mut s = self.inner();
        (s.confirmed, s.tentative) = (None, None);
        (s.dispatched, s.uncertain_until, s.in_flight_ambiguous) = (false, None, false);
        (s.worker_admitted, s.pod_deleted) = (false, false);
        (s.pods_swept, s.teardown_confirmed) = (false, false);
    }
}

/// Whether `record` still matches `fence` prior to claiming `deleting`.
pub fn create_rollback_row_matches(r: &SandboxRecord, f: CreateRollbackFence) -> bool {
    let (tok, ft) = (r.restore_lease_token, f.restore_lease_token);
    let lc_ok = match r.lifecycle.as_str() {
        "restoring" => !f.only_failed && ft.is_some() && tok == ft,
        "failed" => tok.is_none(),
        "started" => !f.only_failed && tok.is_none(),
        "creating" => !f.only_failed && ft.is_none() && tok.is_none(),
        _ => false,
    };
    let node_ok = f
        .active_node_id
        .is_none_or(|e| r.active_node_id.is_none_or(|a| a == e));
    r.created_at == f.created_at && lc_ok && node_ok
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

/// Outcome of attempting to mark a failed-create (`creating` or disk-fork
/// `restoring`) sandbox `deleting` when cleanup could not disarm the active
/// execution attempt in time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CleanupDeletingMarkOutcome {
    /// This attempt owned the sandbox and transitioned it to `deleting`.
    MarkedDeleting,
    /// The sandbox exists, but its lifecycle, restore lease, or active
    /// `(generation, activation_attempt_id)` no longer matches this attempt.
    AttemptNoLongerEligible,
    /// No sandbox row exists for `sandbox_id`.
    SandboxMissing,
}

/// Mark a `creating` sandbox (or a disk-fork `restoring` sandbox matching
/// `restore_lease_token`) `deleting` when failed-create cleanup could not
/// disarm the active execution attempt in time. Prevents late
/// activation-completion receipts (`ingest::release_completed_activations`) from
/// moving the sandbox to `started` and leaves a durable `deleting` state for
/// orphan reconciliation.
pub async fn mark_failed_create_sandbox_deleting_for_cleanup<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    activation_attempt_id: SandboxActivationAttemptId,
    restore_lease_token: Option<Uuid>,
) -> Result<CleanupDeletingMarkOutcome, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // Lock the sandbox row first so the guarded UPDATE below takes a fresh
    // READ COMMITTED snapshot after any concurrent takeover commits.
    let locked: Option<i32> =
        sqlx::query_scalar(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(sandbox_id.as_uuid())
            .fetch_optional(tx.into_sqlx())
            .await?;
    if locked.is_none() {
        return Ok(CleanupDeletingMarkOutcome::SandboxMissing);
    }
    let updated = sqlx::query(sql!(
        "UPDATE sandboxes s
            SET lifecycle = 'deleting',
                restore_lease_token = NULL,
                restore_lease_expires_at = NULL
          WHERE s.id = $1
            AND (
                ($4::uuid IS NULL AND LOWER(TRIM(s.lifecycle)) = 'creating' AND s.restore_lease_token IS NULL)
                OR ($4::uuid IS NOT NULL AND LOWER(TRIM(s.lifecycle)) = 'restoring' AND s.restore_lease_token = $4)
            )
            AND EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions e
                 WHERE e.sandbox_id = s.id
                   AND e.active
                   AND e.generation = $2
                   AND e.activation_attempt_id = $3
            )"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation)
    .bind(activation_attempt_id.as_uuid())
    .bind(restore_lease_token)
    .execute(tx.into_sqlx())
    .await?;
    if updated.rows_affected() > 0 {
        Ok(CleanupDeletingMarkOutcome::MarkedDeleting)
    } else {
        Ok(CleanupDeletingMarkOutcome::AttemptNoLongerEligible)
    }
}

pub async fn fence_late_started_failed_create_for_cleanup<C>(
    tx: &mut C,
    (sid, g, att_id): (SandboxId, i64, SandboxActivationAttemptId),
    pod_uid: Option<&str>,
    restore_lease_token: Option<Uuid>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let q = sql!(
        "WITH sbx AS (SELECT id FROM sandboxes WHERE id = $1 AND LOWER(TRIM(lifecycle)) = 'started' AND restore_lease_token IS NULL AND last_external_activated_at IS NULL AND last_external_stopped_at IS NULL FOR UPDATE), ex AS (SELECT e.sandbox_id FROM sandbox_k8s_executions e JOIN sbx ON sbx.id = e.sandbox_id WHERE e.active AND e.generation = $2 AND e.route_activation_id IS NOT NULL AND e.activation_attempt_id IS NULL AND e.activation_attempt_expires_at = TIMESTAMPTZ '0001-01-01 00:00:00+00' + ((('x' || SUBSTRING(md5($3::uuid::text || ':' || COALESCE($5::uuid::text, '')), 1, 13))::bit(52)::bigint) * INTERVAL '1 microsecond') AND ($4::text IS NULL OR (NULLIF(BTRIM($4::text), '') IS NOT NULL AND NULLIF(BTRIM(e.pod_uid), '') = NULLIF(BTRIM($4::text), ''))) FOR UPDATE OF e), demote AS (UPDATE sandbox_k8s_executions e SET pod_ip = NULL, pod_uid = COALESCE(NULLIF(BTRIM(e.pod_uid), ''), NULLIF(BTRIM($4::text), '')), state = CASE WHEN e.state = 'running' THEN 'created' ELSE e.state END, activation_attempt_id = $3, activation_attempt_target_state = NULL, activation_attempt_expires_at = LEAST(NOW(), clock_timestamp()) FROM ex WHERE e.sandbox_id = ex.sandbox_id AND e.active AND e.generation = $2 RETURNING e.sandbox_id) UPDATE sandboxes s SET lifecycle = CASE WHEN $5::uuid IS NULL THEN 'creating' ELSE 'restoring' END, restore_lease_token = $5, restore_lease_expires_at = CASE WHEN $5::uuid IS NULL THEN NULL ELSE NOW() + INTERVAL '60 seconds' END, command_ready_pending = TRUE FROM demote WHERE s.id = demote.sandbox_id"
    );
    let b = sqlx::query(q)
        .bind(sid.as_uuid())
        .bind(g)
        .bind(att_id.as_uuid())
        .bind(pod_uid)
        .bind(restore_lease_token);
    Ok(b.execute(tx.into_sqlx()).await?.rows_affected() > 0)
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
/// matches `fence` or `prior_claim` inside `tx`.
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

/// Compensate or inspect a create-rollback delete claim under `FOR UPDATE` in `tx`.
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
