//! Locks on `node_groups` that a caller takes in its own transaction and
//! relies on after the statement: each lock lasts until the caller's
//! transaction ends. Lock-timeout settings stay with the caller.

use pplx_space_node_model::NodeGroupId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

/// Domain key hashed by `hashtextextended` to serialize admin mutations that
/// change the cluster's `(generic_count, dedicated_count)` balance.
const GENERIC_GROUP_INVARIANT_LOCK_KEY: &str = "admin/node_groups/generic_group_invariant";

/// Take the transaction-scoped advisory lock that serializes node-group scope
/// transitions (`create_node_group`, `apply_assign_org`, `delete_node_group`)
/// before any row lock on `node_groups` is taken.
///
/// Taking this advisory lock ahead of `groups::lock_node_group` keeps a strict
/// lock order across the scope-mutating routes without taking a table-level
/// lock on `node_groups` that would conflict with concurrent `:set-default` or
/// `/template-policy` updates. The lock lasts until the caller's transaction
/// ends; the caller must pass its open transaction.
pub async fn lock_generic_group_invariant<C>(tx: &mut C) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
    ))
    .bind(GENERIC_GROUP_INVARIANT_LOCK_KEY)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Lock the default group's row `FOR UPDATE`, if there is one, and return
/// its id. The lock lasts until the caller's transaction ends, so a move of
/// the default that takes it first serializes behind any other. The caller
/// must pass its open transaction.
pub async fn lock_default_node_group<C>(tx: &mut C) -> Result<Option<NodeGroupId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, NodeGroupId>(sql!(
        "SELECT id FROM node_groups WHERE is_default FOR UPDATE"
    ))
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Lock the `node_groups` table in `SHARE ROW EXCLUSIVE` mode, which
/// conflicts with the `ROW EXCLUSIVE` lock every insert, update and delete
/// takes, but not with plain reads. The lock lasts until the caller's
/// transaction ends; the caller must pass its open transaction.
pub async fn lock_node_groups_share_row_exclusive<C>(tx: &mut C) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!("LOCK TABLE node_groups IN SHARE ROW EXCLUSIVE MODE"))
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
