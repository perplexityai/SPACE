//! Resolve validated upstream owners without coupling authentication to sandbox creation.

use super::{FederatedOwner, store};
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{Organization, User};
use pplx_space_postgres_pool::{Db, DbError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FederatedOwnerRecord {
    pub org_id: OrgId,
    pub user_id: UserId,
    pub email: String,
}

#[derive(Debug, thiserror::Error)]
pub enum MaterializeOwnerError {
    #[error("failed to start federated sandbox owner transaction: {0}")]
    Begin(#[source] DbError),
    #[error("failed to resolve federated organization owner: {0}")]
    Organization(#[source] DbError),
    #[error("failed to resolve federated user owner: {0}")]
    User(#[source] DbError),
    #[error("failed to commit federated sandbox owner transaction: {0}")]
    Commit(#[source] DbError),
}

impl MaterializeOwnerError {
    pub fn database_error(&self) -> &DbError {
        match self {
            Self::Begin(error)
            | Self::Organization(error)
            | Self::User(error)
            | Self::Commit(error) => error,
        }
    }

    pub fn context(&self) -> &'static str {
        match self {
            Self::Begin(_) => "failed to start federated sandbox owner transaction",
            Self::Organization(_) => "failed to resolve federated organization owner",
            Self::User(_) => "failed to resolve federated user owner",
            Self::Commit(_) => "failed to commit federated sandbox owner transaction",
        }
    }

    pub fn is_lock_contention(&self) -> bool {
        self.database_error().is_lock_contention()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ResolvePrincipalError {
    #[error("failed to look up federated principal: {0}")]
    Lookup(#[source] DbError),
    #[error(transparent)]
    Materialize(#[from] MaterializeOwnerError),
    #[error("failed to reload federated principal: {0}")]
    Reload(#[source] DbError),
}

/// Resolve the effective principal. Existing mappings take a read-only path:
/// repeated authentication must not rewrite or lock the tenant's identity rows.
pub async fn resolve_principal(
    db: &Db,
    owner: &FederatedOwner,
) -> Result<(User, Organization), ResolvePrincipalError> {
    if let Some(found) = store::find_federated_user_org(db, owner)
        .await
        .map_err(ResolvePrincipalError::Lookup)?
    {
        return Ok(found);
    }
    let effective = materialize_owner(db, owner).await?;
    store::get_user_org(db, effective.user_id)
        .await
        .map_err(ResolvePrincipalError::Reload)
}

/// Atomically materialize the organization and subject. This transaction commits
/// independently of any later sandbox creation; it never persists grant material.
pub async fn materialize_owner(
    db: &Db,
    owner: &FederatedOwner,
) -> Result<FederatedOwnerRecord, MaterializeOwnerError> {
    let mut tx = db.begin().await.map_err(MaterializeOwnerError::Begin)?;
    let result = store::materialize_owner_in_tx(&mut tx, owner).await?;
    tx.commit().await.map_err(MaterializeOwnerError::Commit)?;
    Ok(result)
}

#[cfg(test)]
mod tests;
