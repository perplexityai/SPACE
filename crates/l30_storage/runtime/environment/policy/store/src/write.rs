//! Policy writes. Each verb locks the policy row, checks the rules that span
//! writes, applies its change and increments the generation, all in the
//! caller's transaction. Holding the row lock until the caller commits
//! serializes writers, so a check can't be invalidated before its change lands.
//! Run them in a READ COMMITTED transaction: under REPEATABLE READ or
//! SERIALIZABLE, a write that another transaction commits after the caller's
//! snapshot makes the row lock fail with a serialization error once it's
//! acquired, rather than letting the verb see the new row.
//!
//! A write whose actor is being deleted at the same time fails with a
//! `Database` error: a foreign-key violation if the deletion commits first, or
//! a deadlock if the deleted user is also the actor already stamped on a row
//! the write locked. In that case the write holds the row and needs the user
//! row for its foreign key, while the deletion's `ON DELETE SET NULL` cascade
//! holds the user row and needs the locked one, and Postgres aborts one side.
//!
//! The verbs take the caller's open transaction rather than any executor:
//! each runs several statements under one row lock, which only a transaction
//! the caller commits can hold. Their bound refuses a pool but not a
//! connection without a transaction open, so pass the open transaction.

use pplx_space_accounts::UserId;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

use crate::{RuntimeEnvironmentState, UnknownRuntimeEnvironmentState};

/// Why a policy changed: 1 to 1024 characters, as the schema requires, and no
/// NUL, which Postgres text can't hold.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PolicyChangeReason(String);

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PolicyChangeReasonError {
    #[error("a policy change reason must not be empty")]
    Empty,
    #[error(
        "a policy change reason must be at most {max} characters, got {0}",
        max = PolicyChangeReason::MAX_CHARS
    )]
    TooLong(usize),
    #[error("a policy change reason must not contain a NUL character")]
    ContainsNul,
}

impl PolicyChangeReason {
    /// Upper bound on a reason, in characters, matching the schema's `CHECK`.
    pub const MAX_CHARS: usize = 1024;

    pub fn new(reason: impl Into<String>) -> Result<Self, PolicyChangeReasonError> {
        let reason = reason.into();
        if reason.contains('\0') {
            return Err(PolicyChangeReasonError::ContainsNul);
        }
        // Postgres `char_length` counts characters, as `chars()` does.
        match reason.chars().count() {
            0 => Err(PolicyChangeReasonError::Empty),
            count if count > Self::MAX_CHARS => Err(PolicyChangeReasonError::TooLong(count)),
            _ => Ok(Self(reason)),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Who made a change and why, recorded on every row the write touches.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PolicyChange {
    /// `None` for a change no user made.
    pub actor: Option<UserId>,
    pub reason: PolicyChangeReason,
}

#[derive(Debug, thiserror::Error)]
pub enum SetDefaultError {
    #[error("the runtime environment policy row is missing")]
    PolicyRowMissing,
    #[error("environment {0} is blocked and can't become the default")]
    Blocked(EnvironmentReference),
    #[error("environment {0}'s memory is retired and it can't become the default")]
    MemoryRetired(EnvironmentReference),
    #[error("environment {environment} has an unknown stored state")]
    UnknownState {
        environment: EnvironmentReference,
        #[source]
        source: UnknownRuntimeEnvironmentState,
    },
    #[error(transparent)]
    Database(#[from] DbError),
}

#[derive(Debug, thiserror::Error)]
pub enum SetEnvironmentStateError {
    #[error("the runtime environment policy row is missing")]
    PolicyRowMissing,
    #[error(
        "environment {environment} is the cluster default and must stay allowed, not {requested}"
    )]
    DefaultMustStayAllowed {
        environment: EnvironmentReference,
        requested: RuntimeEnvironmentState,
    },
    #[error("blocking environment {0} requires a cluster default")]
    BlockRequiresDefault(EnvironmentReference),
    #[error("environment {0}'s memory is retired and it can't become allowed")]
    MemoryRetired(EnvironmentReference),
    #[error("environment {0} is retired and must stay blocked")]
    Retired(EnvironmentReference),
    #[error(transparent)]
    Database(#[from] DbError),
}

#[derive(Debug, thiserror::Error)]
pub enum SetEnvironmentMemoryError {
    #[error("the runtime environment policy row is missing")]
    PolicyRowMissing,
    #[error("retiring environment {0}'s memory requires a cluster default")]
    RetireRequiresDefault(EnvironmentReference),
    #[error("environment {0} is the cluster default and its memory can't be retired")]
    CannotRetireDefault(EnvironmentReference),
    #[error(
        "{} environment {environment}'s memory requires state 'deprecated', got {}",
        if *.memory_retired { "retiring" } else { "unretiring" },
        match .current {
            Some(state) => format!("'{state}'"),
            None => "no recorded state".to_owned(),
        }
    )]
    RequiresDeprecated {
        environment: EnvironmentReference,
        current: Option<RuntimeEnvironmentState>,
        memory_retired: bool,
    },
    #[error(
        "environment {0} is blocked; unretiring its memory is allowed only while it is deprecated"
    )]
    BlockedCannotUnretire(EnvironmentReference),
    #[error("environment {environment} has an unknown stored state")]
    UnknownState {
        environment: EnvironmentReference,
        #[source]
        source: UnknownRuntimeEnvironmentState,
    },
    #[error("the runtime_environment_states memory-retirement migration has not been applied yet")]
    SchemaNotMigrated,
    #[error(transparent)]
    Database(#[from] DbError),
}

#[derive(Debug, thiserror::Error)]
pub enum RetireEnvironmentError {
    #[error("the runtime environment policy row is missing")]
    PolicyRowMissing,
    #[error(
        "retiring environment {environment} requires state 'blocked' and memory_retired = true, \
         got {} with memory_retired = {memory_retired}",
        match .current {
            Some(state) => format!("'{state}'"),
            None => "no recorded state".to_owned(),
        }
    )]
    RequiresBlockedAndMemoryRetired {
        environment: EnvironmentReference,
        current: Option<RuntimeEnvironmentState>,
        memory_retired: bool,
    },
    #[error("environment {0} is already retired")]
    AlreadyRetired(EnvironmentReference),
    #[error("environment {environment} has an unknown stored state")]
    UnknownState {
        environment: EnvironmentReference,
        #[source]
        source: UnknownRuntimeEnvironmentState,
    },
    #[error("the runtime_environment_states retirement migration has not been applied yet")]
    SchemaNotMigrated,
    #[error(transparent)]
    Database(#[from] DbError),
}

#[derive(Debug, thiserror::Error)]
pub enum SetLegacyUnboundAllowedError {
    #[error("the runtime environment policy row is missing")]
    PolicyRowMissing,
    #[error(transparent)]
    Database(#[from] DbError),
}

/// The policy row as seen under its row lock.
struct LockedPolicy {
    default_environment_ref: Option<String>,
}

/// Lock the policy row. `None` when the row is gone.
async fn lock_policy<C>(tx: &mut C) -> Result<Option<LockedPolicy>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let row = sqlx::query_as::<_, (Option<String>,)>(sql!(
        "SELECT default_environment_ref
         FROM runtime_environment_policy
         WHERE singleton
         FOR UPDATE"
    ))
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(row.map(|(default_environment_ref,)| LockedPolicy {
        default_environment_ref,
    }))
}

/// Make `environment` the cluster default, recording it as `allowed` if it
/// isn't already. A replaced default keeps its `allowed` state. Returns the
/// new generation. The caller must pass its open transaction.
pub async fn set_default<C>(
    tx: &mut C,
    environment: EnvironmentReference,
    change: &PolicyChange,
) -> Result<u64, SetDefaultError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if lock_policy(tx).await?.is_none() {
        return Err(SetDefaultError::PolicyRowMissing);
    }
    let environment_ref = environment.to_string();
    let current = sqlx::query_as::<_, (String, bool)>(sql!(
        "SELECT s.state, COALESCE((to_jsonb(s) ->> 'memory_retired')::boolean, FALSE)
         FROM runtime_environment_states s WHERE s.environment_ref = $1"
    ))
    .bind(&environment_ref)
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    let (current, memory_retired) = match current {
        Some((s, m)) => {
            let st = s.parse().map_err(|source| SetDefaultError::UnknownState {
                environment,
                source,
            })?;
            (Some(st), m)
        }
        None => (None, false),
    };
    match current {
        Some(RuntimeEnvironmentState::Blocked) => {
            return Err(SetDefaultError::Blocked(environment));
        }
        _ if memory_retired => return Err(SetDefaultError::MemoryRetired(environment)),
        Some(RuntimeEnvironmentState::Allowed) => {}
        None | Some(RuntimeEnvironmentState::Deprecated) => {
            upsert_state(
                tx,
                &environment_ref,
                RuntimeEnvironmentState::Allowed,
                change,
            )
            .await?;
        }
    }
    sqlx::query(sql!(
        "UPDATE runtime_environment_policy
         SET default_environment_ref = $1
         WHERE singleton"
    ))
    .bind(&environment_ref)
    .execute((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(bump_generation(tx, change).await?)
}

/// Record `state` for `environment`. The default must stay `allowed`, and
/// blocking requires a cluster default. Returns the new generation. The
/// caller must pass its open transaction.
///
/// It assigns the state without reading the old one, so it also replaces a
/// stored value this binary doesn't know. That's the repair for a state that
/// fails [`crate::get`]. [`set_default`] refuses such an environment instead,
/// since it would have to decide what the unknown state means.
pub async fn set_environment_state<C>(
    tx: &mut C,
    environment: EnvironmentReference,
    state: RuntimeEnvironmentState,
    change: &PolicyChange,
) -> Result<u64, SetEnvironmentStateError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let Some(locked) = lock_policy(tx).await? else {
        return Err(SetEnvironmentStateError::PolicyRowMissing);
    };
    let environment_ref = environment.to_string();
    match locked.default_environment_ref {
        Some(default)
            if default == environment_ref && state != RuntimeEnvironmentState::Allowed =>
        {
            return Err(SetEnvironmentStateError::DefaultMustStayAllowed {
                environment,
                requested: state,
            });
        }
        None if state == RuntimeEnvironmentState::Blocked => {
            return Err(SetEnvironmentStateError::BlockRequiresDefault(environment));
        }
        _ => {}
    }
    if state != RuntimeEnvironmentState::Blocked {
        // Read only `memory_retired` and `retired_at`, never `state`, so an
        // unknown stored `state` string can still be repaired by this write.
        // `to_jsonb(s)` defaults both to false/NULL before their migrations run.
        let flags = sqlx::query_as::<_, (bool, bool)>(sql!(
            "SELECT COALESCE((to_jsonb(s) ->> 'memory_retired')::boolean, FALSE),
                    (to_jsonb(s) ->> 'retired_at') IS NOT NULL
             FROM runtime_environment_states s
             WHERE s.environment_ref = $1"
        ))
        .bind(&environment_ref)
        .fetch_optional((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        if let Some((memory_retired, retired)) = flags {
            if retired {
                return Err(SetEnvironmentStateError::Retired(environment));
            }
            if state == RuntimeEnvironmentState::Allowed && memory_retired {
                return Err(SetEnvironmentStateError::MemoryRetired(environment));
            }
        }
    }
    upsert_state(tx, &environment_ref, state, change).await?;
    Ok(bump_generation(tx, change).await?)
}

/// Retire (`true`) or unretire (`false`) `environment`'s checkpoint memory in
/// the caller's open transaction. Returns the new policy generation.
pub async fn set_environment_memory_retired<C>(
    tx: &mut C,
    environment: EnvironmentReference,
    memory_retired: bool,
    change: &PolicyChange,
) -> Result<u64, SetEnvironmentMemoryError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    use SetEnvironmentMemoryError as E;
    let Some(locked) = lock_policy(tx).await? else {
        return Err(E::PolicyRowMissing);
    };
    let env_ref = environment.to_string();
    if memory_retired {
        match locked.default_environment_ref.as_deref() {
            None => return Err(E::RetireRequiresDefault(environment)),
            Some(d) if d == env_ref => return Err(E::CannotRetireDefault(environment)),
            Some(_) => {}
        }
    }
    let q = sql!("SELECT state FROM runtime_environment_states WHERE environment_ref = $1");
    let current = sqlx::query_scalar::<_, String>(q)
        .bind(&env_ref)
        .fetch_optional((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?
        .map(|s| s.parse::<RuntimeEnvironmentState>())
        .transpose()
        .map_err(|source| E::UnknownState {
            environment,
            source,
        })?;
    match current {
        Some(RuntimeEnvironmentState::Deprecated) => {}
        Some(RuntimeEnvironmentState::Blocked) if !memory_retired => {
            return Err(E::BlockedCannotUnretire(environment));
        }
        other => {
            return Err(E::RequiresDeprecated {
                environment,
                current: other,
                memory_retired,
            });
        }
    }
    let upd = sql!(
        "UPDATE runtime_environment_states
         SET memory_retired = $2, memory_updated_at = NOW(),
             memory_updated_by_user_id = $3, memory_reason = $4
         WHERE environment_ref = $1"
    );
    if let Err(err) = sqlx::query(upd)
        .bind(&env_ref)
        .bind(memory_retired)
        .bind(change.actor)
        .bind(change.reason.as_str())
        .execute((&mut *tx).into_sqlx())
        .await
    {
        let db_err = DbError::from(err);
        if db_err.sqlstate() == Some("42703") {
            return Err(E::SchemaNotMigrated);
        }
        return Err(E::Database(db_err));
    }
    Ok(bump_generation(tx, change).await?)
}

/// Permanently retire `environment` in the caller's open transaction.
///
/// Requires `state = 'blocked'` and `memory_retired = true` and refuses an
/// already-retired environment. Locks the policy row `FOR UPDATE`, locks the
/// environment's state row `FOR UPDATE`, stamps `retired_at = NOW()` with the
/// actor and reason under the `WHERE` guard, and increments the policy
/// generation in the same transaction.
///
/// Callers that require zero runnable sandboxes and zero in-use template
/// releases check those populations in the same transaction before calling
/// this verb.
pub async fn retire_environment<C>(
    tx: &mut C,
    environment: EnvironmentReference,
    change: &PolicyChange,
) -> Result<u64, RetireEnvironmentError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    use RetireEnvironmentError as E;
    if lock_policy(tx).await?.is_none() {
        return Err(E::PolicyRowMissing);
    }
    let env_ref = environment.to_string();
    let row = sqlx::query_as::<_, (String, bool, bool)>(sql!(
        "SELECT s.state,
                COALESCE((to_jsonb(s) ->> 'memory_retired')::boolean, FALSE),
                (to_jsonb(s) ->> 'retired_at') IS NOT NULL
         FROM runtime_environment_states s
         WHERE s.environment_ref = $1
         FOR UPDATE"
    ))
    .bind(&env_ref)
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some((state, memory_retired, retired)) = row else {
        return Err(E::RequiresBlockedAndMemoryRetired {
            environment,
            current: None,
            memory_retired: false,
        });
    };
    let current = state
        .parse::<RuntimeEnvironmentState>()
        .map_err(|source| E::UnknownState {
            environment,
            source,
        })?;
    if retired {
        return Err(E::AlreadyRetired(environment));
    }
    if current != RuntimeEnvironmentState::Blocked || !memory_retired {
        return Err(E::RequiresBlockedAndMemoryRetired {
            environment,
            current: Some(current),
            memory_retired,
        });
    }
    let upd = sql!(
        "UPDATE runtime_environment_states
         SET retired_at = NOW(),
             retired_by_user_id = $2,
             retired_reason = $3
         WHERE environment_ref = $1
           AND state = 'blocked'
           AND memory_retired
           AND retired_at IS NULL"
    );
    let result = match sqlx::query(upd)
        .bind(&env_ref)
        .bind(change.actor)
        .bind(change.reason.as_str())
        .execute((&mut *tx).into_sqlx())
        .await
    {
        Ok(result) => result,
        Err(err) => {
            let db_err = DbError::from(err);
            if db_err.sqlstate() == Some("42703") {
                return Err(E::SchemaNotMigrated);
            }
            return Err(E::Database(db_err));
        }
    };
    if result.rows_affected() == 0 {
        return Err(E::RequiresBlockedAndMemoryRetired {
            environment,
            current: Some(current),
            memory_retired,
        });
    }
    Ok(bump_generation(tx, change).await?)
}

/// Set whether unbound historical contracts may execute. Returns the new
/// generation. The caller must pass its open transaction.
pub async fn set_legacy_unbound_allowed<C>(
    tx: &mut C,
    allowed: bool,
    change: &PolicyChange,
) -> Result<u64, SetLegacyUnboundAllowedError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if lock_policy(tx).await?.is_none() {
        return Err(SetLegacyUnboundAllowedError::PolicyRowMissing);
    }
    sqlx::query(sql!(
        "UPDATE runtime_environment_policy
         SET legacy_unbound_allowed = $1
         WHERE singleton"
    ))
    .bind(allowed)
    .execute((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(bump_generation(tx, change).await?)
}

async fn upsert_state<C>(
    tx: &mut C,
    environment_ref: &str,
    state: RuntimeEnvironmentState,
    change: &PolicyChange,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "INSERT INTO runtime_environment_states
             (environment_ref, state, updated_by_user_id, reason)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (environment_ref) DO UPDATE
         SET state = EXCLUDED.state,
             updated_by_user_id = EXCLUDED.updated_by_user_id,
             reason = EXCLUDED.reason"
    ))
    .bind(environment_ref)
    .bind(state.as_str())
    .bind(change.actor)
    .bind(change.reason.as_str())
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Raise the generation and stamp the change on the locked policy row. Every
/// write ends with this, in the same transaction as its change.
async fn bump_generation<C>(tx: &mut C, change: &PolicyChange) -> Result<u64, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (generation,) = sqlx::query_as::<_, (i64,)>(sql!(
        "UPDATE runtime_environment_policy
         SET generation = generation + 1,
             updated_by_user_id = $1,
             reason = $2
         WHERE singleton
         RETURNING generation"
    ))
    .bind(change.actor)
    .bind(change.reason.as_str())
    .fetch_one(tx.into_sqlx())
    .await?;
    // The schema keeps the generation non-negative, but it's still a stored
    // value: report a violation as a decode error rather than panicking.
    u64::try_from(generation).map_err(|_| {
        sqlx::Error::Decode(
            format!("runtime environment policy generation {generation} is negative").into(),
        )
        .into()
    })
}
