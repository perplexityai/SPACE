use std::collections::BTreeMap;

use pplx_space_accounts::{ClientId, NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::types::JsonValue;
use uuid::Uuid;

use crate::{SandboxMetadata, SandboxStoreError};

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
    sqlx::query(sql!(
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
        )"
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
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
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
/// reported (preserving an existing non-null `active_node_id` when a plain
/// create reports `on_node` after a fenced readiness write already recorded
/// placement). An **operation step**: it ends the create's in-flight work.
/// Returns whether the row matched; `false` is a lost compare-and-set, not an
/// error.
///
/// The `WHERE` is the guard, and it accepts three rows:
///
/// * a plain create (`restore_operation_id` is `None`) still `creating`;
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
                 WHEN $6::uuid IS NULL
                      AND $2 = 'on_node'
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
               ($6::uuid IS NULL AND lifecycle = 'creating')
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
/// `placement_changed_at` when the substrate has not already persisted node
/// placement in-band. An **observed projection** of the substrate's create
/// outcome.
///
/// Guarded by `lifecycle = 'creating' AND active_node_id IS NULL`: Direct
/// creates start with `active_node_id IS NULL` and publish here, whereas
/// Kubernetes creates persist placement under the `(generation, pod_uid)`
/// execution fence before returning. Requiring `active_node_id IS NULL` and
/// `lifecycle = 'creating'` prevents this post-create publish from overwriting
/// a newer fenced placement recorded for a successor pod or mutating a row
/// already transitioned out of `creating`.
pub async fn record_created_placement(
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

/// Delete the `sandboxes` row of a failed `create` only when no active
/// `sandbox_k8s_executions` claim remains for `sandbox_id`. The caller must
/// pass its open transaction so the `FOR UPDATE` lock on `sandboxes` spans the
/// `sandbox_k8s_executions` check.
///
/// Locks `sandboxes` (`FOR UPDATE`) before checking `sandbox_k8s_executions`
/// (preserving the `sandboxes` -> `sandbox_k8s_executions` lock order) so:
/// - a create that joined an already-in-flight activation (`ActivationInFlight`)
///   or timed out while another activation still owns an active execution row
///   cannot cascade-delete the owner's `sandbox_k8s_executions` row underneath
///   its live carrier pod, and
/// - a create that intentionally kept its own active claim for deferred
///   `orphaned_sandboxes` reconciliation (`CancelCause::NodeMgrUnreachable` or
///   an uncertain in-flight `POST /pods`) preserves both rows for the sweeper.
///
/// Returns `true` when the row is absent or was deleted, and `false` when an
/// active execution claim prevented deletion.
pub async fn delete_failed_create_if_unclaimed<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let exists =
        sqlx::query_scalar::<_, i32>(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(sandbox_id.as_uuid())
            .fetch_optional(conn.into_sqlx())
            .await?;
    if exists.is_none() {
        return Ok(true);
    }
    let deleted = sqlx::query(sql!(
        "DELETE FROM sandboxes s
          WHERE s.id = $1
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions e
                 WHERE e.sandbox_id = s.id
                   AND e.active
            )"
    ))
    .bind(sandbox_id.as_uuid())
    .execute(conn.into_sqlx())
    .await?
    .rows_affected()
        > 0;
    Ok(deleted)
}
