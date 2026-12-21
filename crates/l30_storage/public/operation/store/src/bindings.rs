//! `public_sandbox_bindings`: a caller-chosen key bound to the one sandbox
//! create it may ever name, and whether the caller has released it.
//!
//! The table's primary key is the guard for both writers. [`bind_create`]
//! inserts and leaves an existing row alone; [`release`] inserts or stamps.
//! Whichever commits second waits for the first and then sees its row, so a
//! key holds at most one create and a released key takes none. Run
//! [`bind_create`] in the transaction that inserts the create's operation,
//! or the pairing can commit without the create it names.

use pplx_space_accounts::OrgId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_public_api::{OperationId, PublicSandboxId};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use uuid::Uuid;

/// What a key's row holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxBinding {
    /// The create bound to the key. `None` on a key released before any
    /// create was admitted.
    pub create: Option<BoundCreate>,
    pub released: bool,
}

/// The create a key is bound to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundCreate {
    pub sandbox_id: PublicSandboxId,
    /// Fingerprint of the request the key was bound with.
    pub request_fingerprint: String,
    /// The create's operation, which may no longer be retained.
    pub operation_id: OperationId,
}

#[derive(FromRow)]
struct BindingRow {
    sandbox_id: Option<Uuid>,
    request_fingerprint: Option<String>,
    operation_id: Option<Uuid>,
    released: bool,
}

impl From<BindingRow> for SandboxBinding {
    fn from(row: BindingRow) -> Self {
        Self {
            // The three are written together or not at all.
            create: row
                .sandbox_id
                .zip(row.request_fingerprint)
                .zip(row.operation_id)
                .map(
                    |((sandbox_id, request_fingerprint), operation_id)| BoundCreate {
                        sandbox_id: PublicSandboxId::from_uuid(sandbox_id),
                        request_fingerprint,
                        operation_id: OperationId::from_uuid(operation_id),
                    },
                ),
            released: row.released,
        }
    }
}

/// `org_id`'s row for `binding_key`, if it has one.
pub async fn find(
    executor: impl Executor<'_>,
    org_id: OrgId,
    binding_key: &str,
) -> Result<Option<SandboxBinding>, DbError> {
    Ok(sqlx::query_as::<_, BindingRow>(sql!(
        "SELECT sandbox_id, request_fingerprint, operation_id,
                released_at IS NOT NULL AS released
         FROM public_sandbox_bindings
         WHERE org_id = $1 AND binding_key = $2"
    ))
    .bind(org_id.as_uuid())
    .bind(binding_key)
    .fetch_optional(executor.into_sqlx())
    .await?
    .map(SandboxBinding::from))
}

/// A create to bind to a key.
#[derive(Clone, Copy, Debug)]
pub struct NewBoundCreate<'a> {
    pub org_id: OrgId,
    pub binding_key: &'a str,
    pub request_fingerprint: &'a str,
    pub operation_id: OperationId,
    pub sandbox_id: PublicSandboxId,
}

/// Bind `create.binding_key` to the create, if the key has no row. `false`
/// means it has one, bound or released, and nothing changed. Waits for a
/// concurrent writer of the same key to commit or roll back.
pub async fn bind_create(
    executor: impl Executor<'_>,
    create: NewBoundCreate<'_>,
) -> Result<bool, DbError> {
    let inserted = sqlx::query(sql!(
        "INSERT INTO public_sandbox_bindings
             (org_id, binding_key, request_fingerprint, operation_id, sandbox_id)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (org_id, binding_key) DO NOTHING"
    ))
    .bind(create.org_id.as_uuid())
    .bind(create.binding_key)
    .bind(create.request_fingerprint)
    .bind(create.operation_id.as_uuid())
    .bind(create.sandbox_id.as_uuid())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(inserted == 1)
}

/// Release `binding_key` and return what it holds. A key with no row gets
/// one that holds no create, so the key can no longer be bound; a key
/// already released keeps its first release time. Waits for a concurrent
/// writer of the same key to commit or roll back.
pub async fn release(
    executor: impl Executor<'_>,
    org_id: OrgId,
    binding_key: &str,
) -> Result<SandboxBinding, DbError> {
    Ok(sqlx::query_as::<_, BindingRow>(sql!(
        "INSERT INTO public_sandbox_bindings (org_id, binding_key, released_at)
         VALUES ($1, $2, NOW())
         ON CONFLICT (org_id, binding_key) DO UPDATE
             SET released_at = COALESCE(
                 public_sandbox_bindings.released_at, EXCLUDED.released_at)
         RETURNING sandbox_id, request_fingerprint, operation_id,
                   released_at IS NOT NULL AS released"
    ))
    .bind(org_id.as_uuid())
    .bind(binding_key)
    .fetch_one(executor.into_sqlx())
    .await?
    .into())
}
