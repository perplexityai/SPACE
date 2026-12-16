//! The policy row's `config` object: typed settings that apply to the whole
//! cluster. The store reads the keys it knows and leaves every other key as
//! it's stored. Writes set one key at a time with `jsonb_set`, so they never
//! rewrite a key they don't name. [`ClusterRuntimeEnvironmentConfig`] lists
//! the rules that keep the object's shape compatible across versions.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use serde::{Deserialize, Deserializer};

/// The cluster's runtime environment settings from the policy row's `config`.
///
/// A key that isn't stored reads as its default. A stored key with the wrong
/// type, `null` included, fails the read with
/// [`GetRuntimeEnvironmentConfigError::InvalidConfig`] instead of reading as
/// the default. Keys the store doesn't know are ignored here and kept in the
/// row.
///
/// # Shape compatibility
///
/// During a rollout and through its rollback window, binaries of different
/// versions read and write the same object, so every change to its shape has
/// to work for both:
///
/// * **Add keys, optional and with a safe default.** A reader that finds the
///   key missing uses the default, so an object written before the key existed
///   (`{}` included) means what it meant then. For a permission, the default is
///   off.
/// * **Tolerate unknown keys, nested ones included.** A reader ignores any key
///   it doesn't know, at any depth, and a writer never rewrites one: it sets
///   only the key it names. An older binary can read and write an object a
///   newer one extended without dropping the newer keys.
/// * **Never rename, retype or change the meaning of a key in place.** An
///   older reader would misread it, or fail on it. A key with the wrong type
///   fails the read rather than reading as the default.
/// * **Change an incompatible shape in stages.** Add a new key with the new
///   shape, ship readers of it first, keep old writers of the old key working
///   until no binary that needs it can come back in a rollback, and only then
///   stop writing the old key.
///
/// There's no version field: these rules make one unnecessary.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
pub struct ClusterRuntimeEnvironmentConfig {
    #[serde(default, deserialize_with = "present_bool")]
    upgrade_on_restore_enabled: Option<bool>,
}

impl ClusterRuntimeEnvironmentConfig {
    /// Whether a suspended sandbox may restore onto a newer runtime
    /// environment. `false` unless the cluster stored `true`.
    pub fn upgrade_on_restore_enabled(&self) -> bool {
        self.upgrade_on_restore_enabled.unwrap_or(false)
    }
}

/// A stored key must hold a boolean. `Option<bool>` alone would read `null`
/// as unset.
fn present_bool<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: Deserializer<'de>,
{
    bool::deserialize(deserializer).map(Some)
}

#[derive(Debug, thiserror::Error)]
pub enum GetRuntimeEnvironmentConfigError {
    #[error("the runtime environment policy row is missing")]
    PolicyRowMissing,
    #[error("the runtime environment policy config is invalid")]
    InvalidConfig(#[source] serde_json::Error),
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Read the cluster's runtime environment config. Takes no lock, and the
/// config isn't part of [`get_record`](crate::get_record): a caller that
/// reports it together with the generation (as an `ETag` for a later
/// conditional write) reads both in one snapshot, such as one
/// `REPEATABLE READ` transaction, or after
/// [`lock_generation`](crate::lock_generation).
///
/// A schema without the `config` column (before its migration or after its
/// rollback) reads as the default config, so no setting reads as granted
/// before anyone could grant it. A missing policy row is an error.
pub async fn get_config(
    executor: impl Executor<'_>,
) -> Result<ClusterRuntimeEnvironmentConfig, GetRuntimeEnvironmentConfigError> {
    // `to_jsonb(p) -> 'config'` is `NULL` when the column doesn't exist.
    let row = sqlx::query_scalar::<_, Option<String>>(sql!(
        "SELECT (to_jsonb(p) -> 'config')::text
         FROM runtime_environment_policy p
         WHERE p.singleton"
    ))
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    match row {
        None => Err(GetRuntimeEnvironmentConfigError::PolicyRowMissing),
        Some(None) => Ok(ClusterRuntimeEnvironmentConfig::default()),
        Some(Some(config)) => {
            serde_json::from_str(&config).map_err(GetRuntimeEnvironmentConfigError::InvalidConfig)
        }
    }
}

/// Whether this cluster lets a suspended sandbox upgrade to a newer runtime
/// environment when it restores: [`get_config`]'s
/// [`upgrade_on_restore_enabled`](ClusterRuntimeEnvironmentConfig::upgrade_on_restore_enabled).
pub async fn get_upgrade_on_restore_enabled(
    executor: impl Executor<'_>,
) -> Result<bool, GetRuntimeEnvironmentConfigError> {
    Ok(get_config(executor).await?.upgrade_on_restore_enabled())
}
