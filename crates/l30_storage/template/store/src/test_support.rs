//! Tag seeding, and reads of rows and columns production reads only inside a
//! predicate, for other crates' tests. Compiled for this crate's tests and
//! behind the `test-support` feature; enable it only from `[dev-dependencies]`.
//!
//! Production matches a base grant by its base template, organization,
//! builder and age inside the builder-authorization predicates, and a
//! publication grant by id, target and age (and, for a tenant grant, owner
//! and builder) in [`crate::publication_grants`]. It compares a build job's
//! `org_id` only in the ownership guards of [`crate::build_jobs`], and orders
//! releases by a tag's `modified_at` only inside the warm-pool reads. No
//! production verb returns a grant row, a build job's `org_id` or a tag's
//! `modified_at`. The reads here return them unfiltered, so a test can tell a
//! row that is gone from one a predicate filters out.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use sqlx::FromRow;
use time::OffsetDateTime;
use uuid::Uuid;

/// Point `tag` of `template_name` at `release`, as a tag written before the
/// shared original-release rule could: nothing here checks that `release` is
/// the digest original. Like a binary older than
/// `template_releases.first_mutable_tag_at`, it leaves that column alone; a
/// test that needs the mark tags through [`crate::release_tags`]. Tests over
/// `pplx_space_template_release_store::spelling_pairs` tag the pair's other
/// release with it.
pub async fn tag_release(
    executor: impl Executor<'_>,
    template_name: &str,
    release: Uuid,
    tag: &str,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO template_release_tags (template_release_id, template_name, tag)
         VALUES ($1, $2, $3)
         ON CONFLICT (template_name, tag) DO UPDATE
         SET template_release_id = EXCLUDED.template_release_id,
             modified_at = clock_timestamp()"
    ))
    .bind(release)
    .bind(template_name)
    .bind(tag)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// When `tag` of `template_name` last moved, or `None` when the template has
/// no such tag.
pub async fn tag_modified_at(
    executor: impl Executor<'_>,
    template_name: &str,
    tag: &str,
) -> Result<Option<OffsetDateTime>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT modified_at
         FROM template_release_tags
         WHERE template_name = $1 AND tag = $2"
    ))
    .bind(template_name)
    .bind(tag)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// One `template_build_base_grants` row, as [`base_grants`] reads it.
#[derive(Debug, PartialEq, Eq, FromRow)]
pub struct StoredBaseGrant {
    pub id: Uuid,
    /// The build's target template.
    pub template_id: String,
    pub base_template_name: String,
    pub org_id: Uuid,
    pub builder_node_id: Option<Uuid>,
    pub granted_at: OffsetDateTime,
}

/// Every recorded build-base grant, of any template and however old, oldest
/// first, then by id.
pub async fn base_grants(executor: impl Executor<'_>) -> Result<Vec<StoredBaseGrant>, DbError> {
    Ok(sqlx::query_as::<_, StoredBaseGrant>(sql!(
        "SELECT id, template_id, base_template_name, org_id, builder_node_id, granted_at
         FROM template_build_base_grants
         ORDER BY granted_at, id"
    ))
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// One `template_system_publication_grants` row, as
/// [`system_publication_grants`] reads it.
#[derive(Debug, PartialEq, Eq, FromRow)]
pub struct StoredSystemPublicationGrant {
    pub id: Uuid,
    pub template_name: String,
    pub granted_at: OffsetDateTime,
}

/// Every recorded system publication grant, of any template and however
/// old, oldest first, then by id.
pub async fn system_publication_grants(
    executor: impl Executor<'_>,
) -> Result<Vec<StoredSystemPublicationGrant>, DbError> {
    Ok(sqlx::query_as::<_, StoredSystemPublicationGrant>(sql!(
        "SELECT id, template_name, granted_at
         FROM template_system_publication_grants
         ORDER BY granted_at, id"
    ))
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// One `template_tenant_publication_grants` row, as
/// [`tenant_publication_grants`] reads it.
#[derive(Debug, PartialEq, Eq, FromRow)]
pub struct StoredTenantPublicationGrant {
    pub id: Uuid,
    pub template_name: String,
    pub org_id: Uuid,
    pub builder_node_id: Option<Uuid>,
}

/// Every recorded tenant publication grant, of any template, organization or
/// builder and however old, by id.
pub async fn tenant_publication_grants(
    executor: impl Executor<'_>,
) -> Result<Vec<StoredTenantPublicationGrant>, DbError> {
    Ok(sqlx::query_as::<_, StoredTenantPublicationGrant>(sql!(
        "SELECT id, template_name, org_id, builder_node_id
         FROM template_tenant_publication_grants
         ORDER BY id"
    ))
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// One `template_build_jobs` row, as [`build_jobs`] reads it.
#[derive(Debug, PartialEq, Eq, FromRow)]
pub struct StoredBuildJob {
    pub build_id: String,
    /// `None` for a row an older release recorded before jobs carried an
    /// owner.
    pub org_id: Option<Uuid>,
}

/// Every build row of `template`, whoever recorded it and whether or not a
/// builder accepted it, by build id.
pub async fn build_jobs(
    executor: impl Executor<'_>,
    template: &TemplateName,
) -> Result<Vec<StoredBuildJob>, DbError> {
    Ok(sqlx::query_as::<_, StoredBuildJob>(sql!(
        "SELECT build_id, org_id
         FROM template_build_jobs
         WHERE template_id = $1
         ORDER BY build_id"
    ))
    .bind(template.as_str())
    .fetch_all(executor.into_sqlx())
    .await?)
}
