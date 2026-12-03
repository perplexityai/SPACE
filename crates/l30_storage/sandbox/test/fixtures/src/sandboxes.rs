//! `sandboxes` rows: [`seed_sandbox`], and `force_sandbox` for this crate's
//! own tests.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sql_locator::sql;

use crate::{DbError, DbTime, Executor};

/// A `sandboxes.lifecycle` value to write. The column is CHECK-less `text`,
/// so besides the stored vocabulary it can hold a value no current release
/// writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lifecycle {
    /// A value of the stored vocabulary, a live state or the tombstone.
    Stored(StoredSandboxLifecycle),
    /// Any other text: a value an older release wrote, or one of the
    /// non-canonical rows (`pplx_space_sandbox_store::test_support`'s
    /// `NON_CANONICAL_ROWS`) a stored-lifecycle matrix sweeps.
    Text(String),
}

impl Lifecycle {
    fn as_str(&self) -> &str {
        match self {
            Self::Stored(lifecycle) => lifecycle.as_str(),
            Self::Text(text) => text,
        }
    }
}

impl Default for Lifecycle {
    /// `creating`, the column default.
    fn default() -> Self {
        Self::Stored(StoredSandboxLifecycle::Live(SandboxLifecycle::Creating))
    }
}

impl From<SandboxLifecycle> for Lifecycle {
    fn from(lifecycle: SandboxLifecycle) -> Self {
        Self::Stored(StoredSandboxLifecycle::Live(lifecycle))
    }
}

impl From<StoredSandboxLifecycle> for Lifecycle {
    fn from(lifecycle: StoredSandboxLifecycle) -> Self {
        Self::Stored(lifecycle)
    }
}

/// A `sandboxes.placement` value to write.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Placement {
    /// `unplaced`, the column default.
    #[default]
    Unplaced,
    /// `on_node`.
    OnNode,
    /// Any other text the CHECK-less column can hold, such as a value an
    /// older release wrote.
    Text(String),
}

impl Placement {
    fn as_str(&self) -> &str {
        match self {
            Self::Unplaced => "unplaced",
            Self::OnNode => "on_node",
            Self::Text(text) => text,
        }
    }
}

/// The row [`seed_sandbox`] inserts. [`Default`] gives a fresh id, the
/// migrations' seed user and org, and for every other field what the
/// column default writes, with `network_policy_generation` (which has
/// none) at 1. Columns not listed here take their column defaults.
#[derive(Clone, Debug)]
pub struct SandboxSeed {
    pub id: SandboxId,
    pub user_id: UserId,
    pub org_id: OrgId,
    /// `space` by default, as the column's default is.
    pub managed_by: SubstrateKind,
    pub lifecycle: Lifecycle,
    pub placement: Placement,
    pub active_node_id: Option<NodeId>,
    pub target_node_id: Option<NodeId>,
    pub template_id: Option<String>,
    pub content_hash: Option<String>,
    pub network_policy_generation: i64,
    pub created_at: DbTime,
    pub updated_at: DbTime,
    pub lifecycle_changed_at: DbTime,
    /// `None` writes SQL NULL, the column default.
    pub placement_changed_at: Option<DbTime>,
}

impl Default for SandboxSeed {
    fn default() -> Self {
        Self {
            id: SandboxId::new(),
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: SubstrateKind::Space,
            lifecycle: Lifecycle::default(),
            placement: Placement::default(),
            active_node_id: None,
            target_node_id: None,
            template_id: None,
            content_hash: None,
            network_policy_generation: 1,
            created_at: DbTime::Now,
            updated_at: DbTime::Now,
            lifecycle_changed_at: DbTime::Now,
            placement_changed_at: None,
        }
    }
}

/// Insert the `sandboxes` row `seed` describes and return its id.
///
/// Stands in for a row whose state no store verb can create from a test:
/// one created long ago (backdated timestamps, for time passing), one left
/// in a lifecycle or placement by a crash mid-transition, or one an older
/// release wrote (a [`Lifecycle::Text`] or [`Placement::Text`] value). A
/// test that only needs a new sandbox should create it with
/// `pplx-space-sandbox-store`'s `insert_unplaced` or `insert_pooled`, and
/// one that needs a state a store verb produces should run that verb.
pub async fn seed_sandbox(
    executor: impl Executor<'_>,
    seed: SandboxSeed,
) -> Result<SandboxId, DbError> {
    let id = sqlx::query_scalar::<_, SandboxId>(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement,
             active_node_id, target_node_id, template_id, content_hash,
             network_policy_generation,
             created_at, updated_at, lifecycle_changed_at, placement_changed_at
         )
         VALUES (
             $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
             NOW() + $12::BIGINT * INTERVAL '1 microsecond',
             NOW() + $13::BIGINT * INTERVAL '1 microsecond',
             NOW() + $14::BIGINT * INTERVAL '1 microsecond',
             NOW() + $15::BIGINT * INTERVAL '1 microsecond'
         )
         RETURNING id"
    ))
    .bind(seed.id)
    .bind(seed.user_id)
    .bind(seed.org_id)
    .bind(seed.managed_by)
    .bind(seed.lifecycle.as_str())
    .bind(seed.placement.as_str())
    .bind(seed.active_node_id)
    .bind(seed.target_node_id)
    .bind(seed.template_id)
    .bind(seed.content_hash)
    .bind(seed.network_policy_generation)
    .bind(seed.created_at.offset_micros())
    .bind(seed.updated_at.offset_micros())
    .bind(seed.lifecycle_changed_at.offset_micros())
    .bind(seed.placement_changed_at.map(DbTime::offset_micros))
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(id)
}

/// The columns [`force_sandbox`] sets; `None` leaves a column as it is. A
/// nullable column takes `Some(None)` to write SQL NULL.
///
/// The row's triggers still run (see the crate docs): a forced `lifecycle`
/// change stamps `lifecycle_changed_at` with `NOW()`, so [`force_sandbox`]
/// refuses to force both in one call, and clears the columns the lifecycle
/// triggers clear; any change moves `updated_at` to `NOW()` unless
/// `updated_at` is forced to a value other than the row's current one.
/// Inside one transaction `NOW()` does not move, so forcing the offset that
/// wrote the current value does not count.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct SandboxForce {
    pub lifecycle: Option<Lifecycle>,
    pub placement: Option<Placement>,
    pub managed_by: Option<SubstrateKind>,
    pub active_node_id: Option<Option<NodeId>>,
    pub target_node_id: Option<Option<NodeId>>,
    pub updated_at: Option<DbTime>,
    pub lifecycle_changed_at: Option<DbTime>,
    pub placement_changed_at: Option<Option<DbTime>>,
}

/// Set the columns `force` names on `sandbox_id`'s row, with no guard.
/// Fails if no such row exists.
///
/// Stands in for a state that only time passing, a crash between two
/// writes, or an older release could leave on an existing row: a timestamp
/// aged past a retention or deadline, a lifecycle or placement a transition
/// never finished, a substrate an older release wrote. A test should run
/// the store verb that makes the transition whenever one can produce the
/// state; the guard it keeps is part of what the test exercises.
///
/// Crate-private, and built only for this crate's tests: outside this crate,
/// the only raw writes it offers to an existing row are the reason modules'
/// scenarios, which name why.
///
/// # Panics
///
/// If `force` sets both `lifecycle` and `lifecycle_changed_at`: the
/// lifecycle trigger would overwrite the forced timestamp with `NOW()`.
/// Force `lifecycle_changed_at` in a second call after the lifecycle.
#[cfg(test)]
pub(crate) async fn force_sandbox(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    force: SandboxForce,
) -> Result<(), DbError> {
    assert!(
        force.lifecycle.is_none() || force.lifecycle_changed_at.is_none(),
        "force_sandbox: the lifecycle trigger stamps lifecycle_changed_at with NOW() when \
         lifecycle changes; force lifecycle_changed_at in a second call after the lifecycle"
    );
    sqlx::query_scalar::<_, SandboxId>(sql!(
        "UPDATE sandboxes
            SET lifecycle = COALESCE($2, lifecycle),
                placement = COALESCE($3, placement),
                managed_by = COALESCE($4, managed_by),
                active_node_id = CASE WHEN $5 THEN $6 ELSE active_node_id END,
                target_node_id = CASE WHEN $7 THEN $8 ELSE target_node_id END,
                updated_at = COALESCE(
                    NOW() + $9::BIGINT * INTERVAL '1 microsecond',
                    updated_at
                ),
                lifecycle_changed_at = COALESCE(
                    NOW() + $10::BIGINT * INTERVAL '1 microsecond',
                    lifecycle_changed_at
                ),
                placement_changed_at = CASE
                    WHEN $11 THEN NOW() + $12::BIGINT * INTERVAL '1 microsecond'
                    ELSE placement_changed_at
                END
          WHERE id = $1
          RETURNING id"
    ))
    .bind(sandbox_id)
    .bind(force.lifecycle.as_ref().map(Lifecycle::as_str))
    .bind(force.placement.as_ref().map(Placement::as_str))
    .bind(force.managed_by)
    .bind(force.active_node_id.is_some())
    .bind(force.active_node_id.flatten())
    .bind(force.target_node_id.is_some())
    .bind(force.target_node_id.flatten())
    .bind(force.updated_at.map(DbTime::offset_micros))
    .bind(force.lifecycle_changed_at.map(DbTime::offset_micros))
    .bind(force.placement_changed_at.is_some())
    .bind(
        force
            .placement_changed_at
            .flatten()
            .map(DbTime::offset_micros),
    )
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(())
}
