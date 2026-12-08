use pplx_space_accounts::OrgId;
use pplx_space_content_digest::HashAlg;
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_template_model::{
    TemplateArtifactDigest, TemplateArtifactDigestPrefix, TemplateName,
};

// Build-base resolution moved to `pplx-space-template-builds`; api's tests
// still reach it here.
#[cfg(test)]
pub(crate) use pplx_space_template_builds::base::{ResolveBaseError, resolve_base};

/// The digests of the template's `runtime` releases the caller may resolve
/// that start with `prefix`, each once in canonical `<algorithm>:<hex>` form. Same
/// visibility predicate as the tag and digest lookups
/// (`pplx_space_template_release_store::lookup`). A legacy row stored as bare
/// hex is a SHA-256 digest, as in
/// [`pplx_space_template_release_store::lookup::resolve_by_digest`].
pub(crate) async fn template_release_digests_with_prefix(
    executor: impl Executor<'_>,
    template_name: &TemplateName,
    prefix: &TemplateArtifactDigestPrefix,
    runtime: RuntimeKind,
    caller_org: OrgId,
) -> Result<Vec<TemplateArtifactDigest>, DbError> {
    let hashes = pplx_space_template_release_store::lookup::visible_release_hashes_with_prefix(
        executor,
        template_name,
        prefix,
        runtime,
        caller_org,
    )
    .await?;
    // A stored hash that does not parse cannot be what the caller named. A
    // digest stored in both forms is one candidate, not an ambiguity.
    let digests: std::collections::BTreeSet<TemplateArtifactDigest> = hashes
        .iter()
        .filter_map(|hash| {
            if hash.contains(':') {
                hash.parse().ok()
            } else {
                format!("{}:{hash}", HashAlg::Sha256).parse().ok()
            }
        })
        .collect();
    Ok(digests.into_iter().collect())
}
