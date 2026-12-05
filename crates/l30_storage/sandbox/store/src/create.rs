use std::collections::BTreeMap;

use pplx_space_accounts::{ClientId, NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::types::JsonValue;
use uuid::Uuid;

use crate::{SandboxMetadata, SandboxRecord, SandboxStoreError};

type RbIds = (Option<NodeId>, Option<Uuid>, Option<i64>);
type RbAtt = Option<pplx_space_sandbox_model::SandboxActivationAttemptId>;
pub type CreateRollbackFence = (time::OffsetDateTime, RbIds, RbAtt, bool);
type RbFence = CreateRollbackFence;
type InsAt = Result<time::OffsetDateTime, SandboxStoreError>;

pub fn create_rollback_row_matches(r: &SandboxRecord, f: CreateRollbackFence) -> bool {
    let ((at, (node, tok, _), _, only_f), lc) = (f, r.lifecycle.as_str());
    let lc_ok = (!only_f && matches!(lc, "creating" | "restoring" | "started")) || lc == "failed";
    let n_ok = node.is_none_or(|n| r.active_node_id.is_none_or(|a| a == n));
    r.created_at == at && lc_ok && r.restore_lease_token == tok && n_ok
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
    let v = volume_encryption;
    let (t, s) = (restore_lease_token, restore_lease_seconds);
    insert_unplaced_at(executor, input, v, t, s).await.map(drop)
}

/// [`insert_unplaced`], returning the inserted row's `created_at`.
pub async fn insert_unplaced_at(
    executor: impl Executor<'_>,
    input: &SandboxCreate<'_>,
    volume_encryption: bool,
    restore_lease_token: Option<Uuid>,
    restore_lease_seconds: i64,
) -> InsAt {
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

/// Record post-create `active_node_id` and `placement_changed_at` while `creating` and unplaced.
pub async fn record_created_placement_if_unplaced_creating(
    ex: impl Executor<'_>,
    id: SandboxId,
    node: NodeId,
) -> Result<(), DbError> {
    let u = sql!(
        "UPDATE sandboxes SET active_node_id = $1, placement_changed_at = NOW() WHERE id = $2 AND lifecycle = 'creating' AND active_node_id IS NULL"
    );
    let q = sqlx::query(u).bind(node).bind(id);
    Ok(q.execute(ex.into_sqlx()).await.map(drop)?)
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

type DbB = Result<bool, DbError>;
/// Delete a failed `create`'s `sandboxes` row if still owned and holding no active execution (`FOR UPDATE`).
pub async fn delete_failed_create_if_unclaimed<C>(c: &mut C, id: SandboxId, t: Option<Uuid>) -> DbB
where
    for<'a> &'a mut C: Executor<'a>,
{
    let q = sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE");
    let lk = sqlx::query_scalar::<_, i32>(q).bind(id.as_uuid());
    if lk.fetch_optional(c.into_sqlx()).await?.is_none() {
        return Ok(true);
    }
    let del = sql!(
        "DELETE FROM sandboxes s WHERE s.id = $1 AND (($2::uuid IS NULL AND s.lifecycle = 'creating') OR ($2::uuid IS NOT NULL AND s.lifecycle = 'restoring' AND s.restore_lease_token = $2)) AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions e WHERE e.sandbox_id = s.id AND e.active)"
    );
    let q = sqlx::query(del).bind(id.as_uuid()).bind(t);
    Ok(q.execute(c.into_sqlx()).await?.rows_affected() > 0)
}
/// Lock a failed create's `sandboxes` row and mark it `deleting` when it still matches `f`.
pub async fn claim_failed_create_for_delete<C>(c: &mut C, i: SandboxId, f: RbFence, a: bool) -> DbB
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (at, (node, tok, _), _, only_f) = f;
    let claim = sql!(
        "UPDATE sandboxes s SET lifecycle = 'deleting' WHERE s.id = $1 AND s.created_at = $2 AND ($3::uuid IS NULL OR s.active_node_id IS NULL OR s.active_node_id = $3) AND (($4::uuid IS NULL AND s.restore_lease_token IS NULL) OR s.restore_lease_token = $4) AND (($6::bool AND s.lifecycle = 'deleting') OR ($5::bool AND s.lifecycle = 'failed') OR (NOT $5::bool AND s.lifecycle IN ('creating', 'restoring', 'failed', 'started'))) RETURNING TRUE"
    );
    let q = sqlx::query_scalar::<_, bool>(claim).bind(i.as_uuid());
    let q = q.bind(at).bind(node).bind(tok).bind(only_f).bind(a);
    Ok(q.fetch_optional(c.into_sqlx()).await?.unwrap_or(false))
}
/// Delete a failed create's `sandboxes` row under `FOR UPDATE` when it matches `f`.
pub async fn delete_failed_create_if_owned<C>(c: &mut C, i: SandboxId, f: RbFence) -> DbB
where
    for<'a> &'a mut C: Executor<'a>,
{
    delete_failed_create_if_owned_or_claimed(c, i, f, false).await
}
/// Like [`delete_failed_create_if_owned`], also matching `deleting` when claimed by [`claim_failed_create_for_delete`].
pub async fn delete_failed_create_if_owned_or_claimed<C>(
    c: &mut C,
    i: SandboxId,
    f: RbFence,
    d: bool,
) -> DbB
where
    for<'a> &'a mut C: Executor<'a>,
{
    let lk = sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE");
    let lkq = sqlx::query_scalar::<_, i32>(lk).bind(i.as_uuid());
    if lkq.fetch_optional(c.into_sqlx()).await?.is_none() {
        return Ok(false);
    }
    let (at, (node, tok, _), _, only_f) = f;
    let del = sql!(
        "DELETE FROM sandboxes s WHERE s.id = $1 AND s.created_at = $2 AND ($3::uuid IS NULL OR s.active_node_id IS NULL OR s.active_node_id = $3) AND (($4::uuid IS NULL AND s.restore_lease_token IS NULL) OR s.restore_lease_token = $4) AND (($6::bool AND s.lifecycle = 'deleting') OR ($5::bool AND s.lifecycle = 'failed') OR (NOT $5::bool AND s.lifecycle IN ('creating', 'restoring', 'failed', 'started'))) AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions e WHERE e.sandbox_id = s.id AND e.active)"
    );
    let q = sqlx::query(del).bind(i.as_uuid()).bind(at);
    let q = q.bind(node).bind(tok).bind(only_f).bind(d);
    Ok(q.execute(c.into_sqlx()).await?.rows_affected() > 0)
}
