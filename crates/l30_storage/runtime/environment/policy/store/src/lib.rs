//! Data access for the cluster-wide execution environment policy
//! (`runtime_environment_policy` and `runtime_environment_states`).
//!
//! The policy is one seeded row naming the cluster default, the legacy
//! permission and a generation, plus a state and memory-retirement flag per
//! environment. [`get`] reads
//! all of it in one statement ([`get_record`] adds who changed each row and
//! why), so a reader never sees a default from one
//! policy and states from another. The write verbs ([`set_default`],
//! [`set_environment_state`], [`set_environment_memory_retired`],
//! [`set_legacy_unbound_allowed`], [`set_upgrade_on_restore_enabled`]) take
//! the caller's open transaction, lock the policy row first, and increment the
//! generation in the same transaction as the change. They don't tell nodes
//! about the change: the admin API's write handlers queue the node
//! reconciles in that same transaction. [`set_legacy_unbound_allowed`] has no
//! handler yet; the one that calls it has to queue them too.
//! [`set_upgrade_on_restore_enabled`] has no handler yet either, and nothing
//! on the restore path calls [`get_upgrade_on_restore_enabled`] yet. It's also
//! the one verb that takes the caller's expected generation and refuses a
//! stale one before writing.
//!
//! # Rules the store enforces
//!
//! * **The default can be replaced, never cleared.** No verb writes a `NULL`
//!   default. A replaced default keeps its `allowed` state. The schema doesn't
//!   enforce this: direct SQL can still clear the column, as the migration's
//!   rollback procedure requires.
//! * **The default stays `allowed`.** Setting a default records the
//!   environment as `allowed`, refuses one that is `blocked` or memory-retired,
//!   and no state write may move the default off `allowed`. The composite
//!   foreign key on the policy row backs this up: it refuses a non-null default
//!   whose state isn't `allowed`.
//! * **Blocking or retiring memory requires a cluster default.** Without one,
//!   state rows narrow nothing and activation upgrades don't move sandboxes.
//! * **Memory retirement applies only while `deprecated`, and unretiring is
//!   allowed until `blocked`.** Promoting a memory-retired environment back to
//!   `allowed` or default requires unretiring its memory first.
//! * **Upgrade on restore is off unless this cluster enabled it.** It's
//!   permission for a suspended sandbox to restore onto a newer runtime
//!   environment, so anything short of a stored `TRUE` reads as off: the
//!   column's default, a schema without the column (before its migration or
//!   after its rollback) and, for [`get_upgrade_on_restore_enabled`]'s caller,
//!   any read error.
//! * **The singleton row must exist.** Nothing in the schema protects it from
//!   a `DELETE`, so a missing row is an error for readers and writers alike,
//!   never the bootstrap policy.
//!
//! # What the columns don't mean
//!
//! `updated_at` on the policy row and on `runtime_environment_states` is
//! trigger-maintained on state writes (`state`, `updated_by_user_id`, `reason`)
//! and also changes when a user is deleted (the `ON DELETE SET NULL` cascade
//! fires the trigger), so it isn't policy history. Memory writes stamp
//! `memory_updated_at` directly without moving `updated_at`. The generation
//! restarts at 0 if the schema is rolled back and reapplied, so it orders and
//! identifies versions only within one schema lifetime: across a rollback,
//! equal generations can name different policies.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

use pplx_space_accounts::UserId;
use pplx_space_content_digest::DigestParseError;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

mod write;

pub use write::{
    PolicyChange, PolicyChangeReason, PolicyChangeReasonError, SetDefaultError,
    SetEnvironmentMemoryError, SetEnvironmentStateError, SetLegacyUnboundAllowedError,
    SetUpgradeOnRestoreError, set_default, set_environment_memory_retired, set_environment_state,
    set_legacy_unbound_allowed, set_upgrade_on_restore_enabled,
};

/// The cluster's state for one execution environment.
///
/// Closed: a stored value outside it fails the read rather than being
/// treated as any of these.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum RuntimeEnvironmentState {
    /// Executes; existing work is left alone.
    Allowed,
    /// Executes. Moving existing work off it, where that's free, is a future
    /// upgrade reconciler's job; this crate only records the state.
    Deprecated,
    /// Never executes.
    Blocked,
}

impl RuntimeEnvironmentState {
    /// Every state, for error messages and exhaustive iteration.
    pub const ALL: [Self; 3] = [Self::Allowed, Self::Deprecated, Self::Blocked];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Allowed => "allowed",
            Self::Deprecated => "deprecated",
            Self::Blocked => "blocked",
        }
    }

    /// Whether work may execute on an environment in this state.
    pub const fn executes(self) -> bool {
        match self {
            Self::Allowed | Self::Deprecated => true,
            Self::Blocked => false,
        }
    }
}

impl fmt::Display for RuntimeEnvironmentState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unknown runtime environment state {0:?}")]
pub struct UnknownRuntimeEnvironmentState(String);

impl FromStr for RuntimeEnvironmentState {
    type Err = UnknownRuntimeEnvironmentState;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "allowed" => Ok(Self::Allowed),
            "deprecated" => Ok(Self::Deprecated),
            "blocked" => Ok(Self::Blocked),
            other => Err(UnknownRuntimeEnvironmentState(other.to_owned())),
        }
    }
}

/// The whole cluster policy, as of one statement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeEnvironmentPolicy {
    /// Incremented by every write. See the crate docs for what it can't be
    /// used for.
    pub generation: u64,
    /// `None` until the first default is written: each node keeps its
    /// configured default.
    pub default_environment: Option<EnvironmentReference>,
    /// `None` until first written: each node keeps its configured permission.
    pub legacy_unbound_allowed: Option<bool>,
    /// Every environment with a state, the default included.
    pub environments: BTreeMap<EnvironmentReference, RuntimeEnvironmentState>,
}

impl RuntimeEnvironmentPolicy {
    /// The environments that may execute (`allowed` and `deprecated`), in
    /// `EnvironmentReference` order. Includes the default.
    pub fn executing(&self) -> impl Iterator<Item = EnvironmentReference> + '_ {
        self.environments
            .iter()
            .filter(|(_, state)| state.executes())
            .map(|(environment, _)| *environment)
    }
}

/// Reading the policy failed. Every variant fails closed: the caller gets no
/// policy rather than a partial or default one.
#[derive(Debug, thiserror::Error)]
pub enum GetPolicyError {
    #[error("the runtime environment policy row is missing")]
    PolicyRowMissing,
    #[error("runtime environment policy generation {0} is negative")]
    InvalidGeneration(i64),
    #[error("stored environment reference {value:?} is invalid")]
    InvalidEnvironmentReference {
        value: String,
        #[source]
        source: DigestParseError,
    },
    #[error("environment {environment} has an unknown stored state")]
    UnknownState {
        environment: EnvironmentReference,
        #[source]
        source: UnknownRuntimeEnvironmentState,
    },
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Who last changed a row, when and why, as the row records it. Not policy
/// history: see the crate docs for what `updated_at` can't be used for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedChange {
    pub updated_at: time::OffsetDateTime,
    /// `None` for a change no user made, or once that user was deleted.
    pub updated_by: Option<UserId>,
    pub reason: String,
}

/// The policy as [`get`] reads it, plus each row's [`RecordedChange`] and memory-retirement state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeEnvironmentPolicyRecord {
    pub policy: RuntimeEnvironmentPolicy,
    /// Environments in [`RuntimeEnvironmentPolicy::environments`] with `memory_retired = TRUE`.
    pub memory_retired_environments: BTreeSet<EnvironmentReference>,
    /// The policy row's last change. `None` at the bootstrap generation, which
    /// no writer made and which carries no reason.
    pub last_change: Option<RecordedChange>,
    /// The last change of each environment's state, keyed like
    /// [`RuntimeEnvironmentPolicy::environments`].
    pub environment_changes: BTreeMap<EnvironmentReference, RecordedChange>,
    /// Last memory-policy change per environment (`retire` or `unretire`), absent until first write.
    pub environment_memory_changes: BTreeMap<EnvironmentReference, RecordedChange>,
}

impl RuntimeEnvironmentPolicyRecord {
    /// Whether `environment`'s checkpoints have their memory retired.
    pub fn is_memory_retired(&self, environment: EnvironmentReference) -> bool {
        self.memory_retired_environments.contains(&environment)
    }
}

#[derive(sqlx::FromRow)]
struct PolicyStateRow {
    generation: i64,
    default_environment_ref: Option<String>,
    legacy_unbound_allowed: Option<bool>,
    policy_updated_at: time::OffsetDateTime,
    policy_updated_by_user_id: Option<UserId>,
    policy_reason: Option<String>,
    environment_ref: Option<String>,
    state: Option<String>,
    state_updated_at: Option<time::OffsetDateTime>,
    state_updated_by_user_id: Option<UserId>,
    state_reason: Option<String>,
    memory_retired: Option<bool>,
    memory_updated_at: Option<time::OffsetDateTime>,
    memory_updated_by_user_id: Option<UserId>,
    memory_reason: Option<String>,
}

/// Read the whole policy. Accepts a pool or a transaction connection; takes
/// no lock.
pub async fn get(executor: impl Executor<'_>) -> Result<RuntimeEnvironmentPolicy, GetPolicyError> {
    Ok(get_record(executor).await?.policy)
}

/// Acquire `FOR KEY SHARE` on `runtime_environment_policy` and read the policy record in a
/// `READ COMMITTED` transaction `tx` (lock held until `tx` ends).
pub async fn get_key_share_locked<C>(
    tx: &mut C,
) -> Result<RuntimeEnvironmentPolicyRecord, GetPolicyError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let q = sql!("SELECT singleton FROM runtime_environment_policy WHERE singleton FOR KEY SHARE");
    let row = sqlx::query_scalar::<_, bool>(q)
        .fetch_optional((&mut *tx).into_sqlx())
        .await;
    if row.map_err(DbError::from)?.is_none() {
        return Err(GetPolicyError::PolicyRowMissing);
    }
    get_record(tx).await
}

/// Read the whole policy with who changed each row, when and why. Same
/// snapshot and failure rules as [`get`], which reads through it.
pub async fn get_record(
    executor: impl Executor<'_>,
) -> Result<RuntimeEnvironmentPolicyRecord, GetPolicyError> {
    // One statement, so the policy row and the states come from one snapshot
    // even under READ COMMITTED. The LEFT JOIN keeps the policy row when no
    // environment has a state, and yields no rows when the policy row is gone.
    // `to_jsonb(s)` reads the memory-retirement columns when their migration
    // has run and yields `NULL` before it has (or after its down migration),
    // so policy reads stay available across mixed schema rollouts.
    let rows = sqlx::query_as::<_, PolicyStateRow>(sql!(
        "SELECT p.generation, p.default_environment_ref, p.legacy_unbound_allowed,
                p.updated_at AS policy_updated_at,
                p.updated_by_user_id AS policy_updated_by_user_id,
                p.reason AS policy_reason,
                s.environment_ref, s.state,
                s.updated_at AS state_updated_at,
                s.updated_by_user_id AS state_updated_by_user_id,
                s.reason AS state_reason,
                (to_jsonb(s) ->> 'memory_retired')::boolean AS memory_retired,
                (to_jsonb(s) ->> 'memory_updated_at')::timestamptz AS memory_updated_at,
                (to_jsonb(s) ->> 'memory_updated_by_user_id')::uuid AS memory_updated_by_user_id,
                to_jsonb(s) ->> 'memory_reason' AS memory_reason
         FROM runtime_environment_policy p
         LEFT JOIN runtime_environment_states s ON TRUE"
    ))
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;

    let Some(first) = rows.first() else {
        return Err(GetPolicyError::PolicyRowMissing);
    };
    let generation = u64::try_from(first.generation)
        .map_err(|_| GetPolicyError::InvalidGeneration(first.generation))?;
    let default_environment = first
        .default_environment_ref
        .as_deref()
        .map(parse_environment)
        .transpose()?;
    let legacy_unbound_allowed = first.legacy_unbound_allowed;
    // Every writer stamps a reason with its generation bump, so a policy row
    // without one is the migration's seed.
    let last_change = first.policy_reason.clone().map(|reason| RecordedChange {
        updated_at: first.policy_updated_at,
        updated_by: first.policy_updated_by_user_id,
        reason,
    });

    let mut environments = BTreeMap::new();
    let mut memory_retired_environments = BTreeSet::new();
    let mut environment_changes = BTreeMap::new();
    let mut environment_memory_changes = BTreeMap::new();
    for row in rows {
        // The state table's non-memory columns are NOT NULL; they're optional
        // here only because of the LEFT JOIN, which fills all of them or none.
        let (Some(environment), Some(state), Some(updated_at), Some(reason)) = (
            row.environment_ref,
            row.state,
            row.state_updated_at,
            row.state_reason,
        ) else {
            continue;
        };
        let environment = parse_environment(&environment)?;
        let state = state
            .parse()
            .map_err(|source| GetPolicyError::UnknownState {
                environment,
                source,
            })?;
        environments.insert(environment, state);
        if row.memory_retired == Some(true) {
            memory_retired_environments.insert(environment);
        }
        environment_changes.insert(
            environment,
            RecordedChange {
                updated_at,
                updated_by: row.state_updated_by_user_id,
                reason,
            },
        );
        if let (Some(updated_at), Some(reason)) = (row.memory_updated_at, row.memory_reason) {
            let ch = RecordedChange {
                updated_at,
                updated_by: row.memory_updated_by_user_id,
                reason,
            };
            environment_memory_changes.insert(environment, ch);
        }
    }

    Ok(RuntimeEnvironmentPolicyRecord {
        policy: RuntimeEnvironmentPolicy {
            generation,
            default_environment,
            legacy_unbound_allowed,
            environments,
        },
        memory_retired_environments,
        last_change,
        environment_changes,
        environment_memory_changes,
    })
}

/// Read only the cluster default, without the state rows. Unlike [`get`], an
/// environment whose stored state this build can't read doesn't fail it, so a
/// caller that needs only the default can still act while that row awaits
/// repair. Takes no lock.
pub async fn get_default(
    executor: impl Executor<'_>,
) -> Result<Option<EnvironmentReference>, GetPolicyError> {
    let row = sqlx::query_as::<_, (Option<String>,)>(sql!(
        "SELECT default_environment_ref FROM runtime_environment_policy WHERE singleton"
    ))
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some((default,)) = row else {
        return Err(GetPolicyError::PolicyRowMissing);
    };
    default.as_deref().map(parse_environment).transpose()
}

/// [`get_default`] under a share lock on the policy row, held until the
/// caller's transaction ends. Every write here takes the row `FOR UPDATE`
/// first, so no write changes the default between this read and the
/// caller's commit; two callers holding the share lock don't block each
/// other. The caller must pass its open transaction.
pub async fn share_lock_default<C>(
    tx: &mut C,
) -> Result<Option<EnvironmentReference>, GetPolicyError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let row = sqlx::query_as::<_, (Option<String>,)>(sql!(
        "SELECT default_environment_ref FROM runtime_environment_policy WHERE singleton FOR SHARE"
    ))
    .fetch_optional(tx.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some((default,)) = row else {
        return Err(GetPolicyError::PolicyRowMissing);
    };
    default.as_deref().map(parse_environment).transpose()
}

/// Read only the policy generation, for a caller deciding whether a write
/// conditional on one could still apply. Like [`get_default`], an unreadable
/// state row doesn't fail it. Takes no lock.
pub async fn get_generation(executor: impl Executor<'_>) -> Result<u64, GetPolicyError> {
    let row = sqlx::query_as::<_, (i64,)>(sql!(
        "SELECT generation FROM runtime_environment_policy WHERE singleton"
    ))
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some((generation,)) = row else {
        return Err(GetPolicyError::PolicyRowMissing);
    };
    u64::try_from(generation).map_err(|_| GetPolicyError::InvalidGeneration(generation))
}

/// [`get_generation`] under the policy row lock, which every write here takes
/// first and holds until `tx` ends. A caller that reads before writing in the
/// same transaction takes it first, so no other policy write lands between
/// its read and its write. The caller must pass its open transaction.
pub async fn lock_generation<C>(tx: &mut C) -> Result<u64, GetPolicyError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let row = sqlx::query_as::<_, (i64,)>(sql!(
        "SELECT generation FROM runtime_environment_policy WHERE singleton FOR UPDATE"
    ))
    .fetch_optional(tx.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some((generation,)) = row else {
        return Err(GetPolicyError::PolicyRowMissing);
    };
    u64::try_from(generation).map_err(|_| GetPolicyError::InvalidGeneration(generation))
}

/// Whether this cluster lets a suspended sandbox upgrade to a newer runtime
/// environment when it restores. `false` until [`set_upgrade_on_restore_enabled`]
/// enables it, and `false` on a schema without the column, so a binary that
/// runs before the column's migration or after its rollback never reads a
/// permission no one granted. A missing policy row is an error, never `false`
/// or `true`; a caller deciding whether to upgrade treats every error as
/// "don't". Takes no lock, and the flag isn't part of [`get_record`]: a
/// caller that reports it together with the generation (as an `ETag` for a
/// later conditional write) reads both in one snapshot, such as one
/// `REPEATABLE READ` transaction, or after [`lock_generation`].
pub async fn get_upgrade_on_restore_enabled(
    executor: impl Executor<'_>,
) -> Result<bool, GetPolicyError> {
    // `to_jsonb(p)` yields `NULL` for the column before its migration has run
    // (or after its down migration), which reads as off.
    let row = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT COALESCE((to_jsonb(p) ->> 'upgrade_on_restore_enabled')::boolean, FALSE)
         FROM runtime_environment_policy p
         WHERE p.singleton"
    ))
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    row.ok_or(GetPolicyError::PolicyRowMissing)
}

/// Read the `deprecated` or `blocked` environments with `memory_retired = true`
/// (`false` before the memory-retirement migration has run).
pub async fn memory_retired_environments(
    executor: impl Executor<'_>,
) -> Result<BTreeSet<EnvironmentReference>, GetPolicyError> {
    let rows = sqlx::query_as::<_, (String,)>(sql!(
        "SELECT s.environment_ref FROM runtime_environment_states s
          WHERE s.state IN ('deprecated', 'blocked')
            AND COALESCE((to_jsonb(s) ->> 'memory_retired')::boolean, FALSE)"
    ))
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    rows.into_iter().map(|(r,)| parse_environment(&r)).collect()
}

/// Lock `environment`'s `runtime_environment_states` row `FOR SHARE` in `tx`
/// (held until `tx` ends; don't lock `runtime_environment_policy` afterward in `tx`).
pub async fn environment_is_memory_retired_for_share<C>(
    tx: &mut C,
    environment: EnvironmentReference,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "SELECT COALESCE((SELECT COALESCE((to_jsonb(s) ->> 'memory_retired')::boolean, FALSE)
            FROM runtime_environment_states s WHERE s.environment_ref = $1 FOR SHARE), FALSE)"
    ))
    .bind(environment.to_string())
    .fetch_one((&mut *tx).into_sqlx())
    .await?)
}

/// Whether `runtime_environment_states.memory_retired` exists in the schema.
pub async fn memory_retirement_schema_migrated(
    executor: impl Executor<'_>,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute
          WHERE attrelid = 'runtime_environment_states'::regclass
            AND attname = 'memory_retired' AND NOT attisdropped)"
    ))
    .fetch_one(executor.into_sqlx())
    .await?)
}

fn parse_environment(value: &str) -> Result<EnvironmentReference, GetPolicyError> {
    value
        .parse()
        .map_err(|source| GetPolicyError::InvalidEnvironmentReference {
            value: value.to_owned(),
            source,
        })
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

#[cfg(test)]
mod tests;
