//! Sandbox-owner resolution, read through `pplx-space-sandbox-store` on the
//! credential-manager database connection.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_k8s_ids::{K8sNodeName, K8sNodeUid};
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_sandbox_model::SandboxId;

/// The owner identity a sandbox's credentials are resolved against.
#[derive(Debug, Clone, Copy)]
pub struct SandboxOwner {
    pub user_id: UserId,
    pub org_id: OrgId,
    /// The org's `organizations.byok_enabled` flag. The volume-encryption gate
    /// requires this in addition to an active KEK: an org may have a KEK for
    /// credential encryption without being a BYOK org, and toggling BYOK off
    /// in the dashboard must take effect even if a key row is left behind.
    pub byok_enabled: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum CredentialStoreError {
    #[error("credential query failed: {0}")]
    Query(#[from] DbError),
}

/// The authenticated authority used when resolving a sandbox's encryption keys.
/// Only the local root operator may perform an unrestricted lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SandboxOwnerScope {
    AuthorityOperator,
    KubernetesNode { name: K8sNodeName, uid: K8sNodeUid },
}

/// The key operation determines which recorded worker activity grants access.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxKeyUse {
    Volume,
    ArtifactIssue,
    /// Existing source artifacts may still be read by a restoring fork or
    /// the recorded worker finishing a pending upload.
    ArtifactUnwrap,
}

/// Sandbox-owner lookup. A trait so the handlers can be exercised without a
/// live Postgres.
#[tonic::async_trait]
pub trait CredentialStore: Send + Sync + 'static {
    /// Resolve the sandbox's owner, or `None` when the sandbox does not
    /// exist or is outside the authenticated caller's recorded work.
    async fn sandbox_owner(
        &self,
        sandbox_id: SandboxId,
        scope: SandboxOwnerScope,
        key_use: SandboxKeyUse,
    ) -> Result<Option<SandboxOwner>, CredentialStoreError>;
}

pub struct PgCredentialStore {
    pool: Db,
}

impl PgCredentialStore {
    pub fn new(pool: Db) -> Self {
        Self { pool }
    }
}

#[tonic::async_trait]
impl CredentialStore for PgCredentialStore {
    async fn sandbox_owner(
        &self,
        sandbox_id: SandboxId,
        scope: SandboxOwnerScope,
        key_use: SandboxKeyUse,
    ) -> Result<Option<SandboxOwner>, CredentialStoreError> {
        let row = match scope {
            SandboxOwnerScope::AuthorityOperator => {
                pplx_space_sandbox_store::row_reads::owner(&self.pool, sandbox_id).await?
            }
            SandboxOwnerScope::KubernetesNode { name, uid } => {
                use pplx_space_sandbox_store::k8s_node_attribution;
                match key_use {
                    SandboxKeyUse::ArtifactIssue => {
                        k8s_node_attribution::current_key_owner_for_k8s_node(
                            &self.pool, sandbox_id, &name, &uid,
                        )
                        .await?
                    }
                    SandboxKeyUse::ArtifactUnwrap => {
                        k8s_node_attribution::artifact_key_owner_for_k8s_node(
                            &self.pool, sandbox_id, &name, &uid,
                        )
                        .await?
                    }
                    SandboxKeyUse::Volume => {
                        k8s_node_attribution::volume_key_owner_for_k8s_node(
                            &self.pool, sandbox_id, &name, &uid,
                        )
                        .await?
                    }
                }
            }
        };
        Ok(row.map(|row| SandboxOwner {
            user_id: row.user_id,
            org_id: row.org_id,
            byok_enabled: row.byok_enabled,
        }))
    }
}
