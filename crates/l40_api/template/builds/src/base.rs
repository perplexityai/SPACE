use pplx_space_accounts::OrgId;
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_template_model::{TemplateReference, TemplateSelector};

#[derive(Debug, thiserror::Error)]
pub enum ResolveBaseError {
    #[error("base template not found")]
    NotFound,
    #[error("base template requires a tag or full digest")]
    DigestPrefix,
    #[error("resolve base template: {0}")]
    Database(#[from] DbError),
    #[error("invalid stored base digest: {0}")]
    Digest(#[from] pplx_space_content_digest::DigestParseError),
}

pub async fn resolve_base(
    executor: impl Executor<'_>,
    reference: &TemplateReference,
    caller_org: OrgId,
) -> Result<ContentHash, ResolveBaseError> {
    resolve_base_release(executor, reference, caller_org)
        .await
        .map(|(_, hash)| hash)
}

pub(crate) async fn resolve_base_release(
    executor: impl Executor<'_>,
    reference: &TemplateReference,
    caller_org: OrgId,
) -> Result<(uuid::Uuid, ContentHash), ResolveBaseError> {
    let resolved = match reference.selector() {
        TemplateSelector::Tag(tag) => {
            pplx_space_template_release_store::lookup::resolve_by_tag(
                executor,
                reference.name(),
                tag,
                RuntimeKind::Firecracker,
                caller_org,
            )
            .await?
        }
        TemplateSelector::ArtifactDigest(digest) => {
            pplx_space_template_release_store::lookup::resolve_by_digest(
                executor,
                reference.name(),
                *digest,
                RuntimeKind::Firecracker,
                caller_org,
            )
            .await?
        }
        TemplateSelector::ArtifactDigestPrefix(_) => return Err(ResolveBaseError::DigestPrefix),
    };
    let (release_id, hash) = resolved.ok_or(ResolveBaseError::NotFound)?;
    Ok((release_id, hash.parse()?))
}
