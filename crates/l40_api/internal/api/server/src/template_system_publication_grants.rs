//! System publication grants are matched to the authorization carried by one
//! build, never selected from other submissions for the same template.

use pplx_space_accounts::SystemPublicationGrantId;
use pplx_space_postgres_pool::Tx;
use pplx_space_template_model::TemplateName;
use pplx_space_template_store::publication_grants;

#[derive(Debug, thiserror::Error)]
#[error("system publication grant storage failed: {0}")]
pub(super) struct GrantStorageError(#[from] pplx_space_postgres_pool::DbError);

/// Issue a fresh authorization under independently verified operator authority.
pub(super) async fn issue(
    tx: &mut Tx<'_>,
    template: &TemplateName,
) -> Result<SystemPublicationGrantId, GrantStorageError> {
    publication_grants::delete_expired_system_before_issue(&mut *tx).await?;
    let grant = SystemPublicationGrantId::new();
    publication_grants::insert_system(&mut *tx, grant, template).await?;
    Ok(grant)
}
