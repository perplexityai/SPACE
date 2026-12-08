//! Time passing: a grant, release, tag or template delete stamped long
//! enough ago, or releases registered far enough apart to come in order.
//!
//! Every timestamp here is one that a store verb stamps from the database
//! clock when it writes, and that the code under test compares with `NOW()`
//! or with another row's stamp later. Production reaches these states by
//! waiting; no verb takes a time to stamp instead, so a test dates the row.
//! The in-order registrations date nothing: they take the caller's ids,
//! so releases a test registers within one millisecond keep their order
//! without waiting between them. The other columns are what the verb
//! would have written, except where a function's docs say otherwise.

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_sql_locator::sql;
use sqlx::types::{JsonValue, Uuid};

use crate::{DbError, DbTime, Executor, wrote_a_row};

/// Register a Firecracker release `id` of `template` at `hash`, owned by
/// `org_id`, with no execution metadata, at `at`.
///
/// Stands in for `registration::insert_release` run that long ago: it
/// stamps `created_at` with the insert's own clock time, and only waiting
/// makes a release days old. The id is the caller's, a `Uuid::now_v7`, so
/// releases a test registers in turn keep their order however their ages
/// are set; the verb takes no id. Unlike the verb, it doesn't take the
/// template's owner when `org_id` is `None`, and doesn't check the template
/// row exists, beyond what the foreign keys check.
pub async fn release_registered_with_id(
    executor: impl Executor<'_>,
    id: Uuid,
    template: &str,
    hash: &str,
    org_id: Option<OrgId>,
    at: DbTime,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_releases (id, template_name, type, hash, org_id, created_at)
             VALUES ($1, $2, 'fc', $3, $4, NOW() - $5::INTERVAL)"
        ))
        .bind(id)
        .bind(template)
        .bind(hash)
        .bind(org_id)
        .bind(at.interval_before_now())
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Register a Firecracker release of `template` at `hash`, owned by
/// `org_id`, with no execution metadata, at `at`, and return its id.
///
/// Stands in for `registration::insert_release` run that long ago; see
/// [`release_registered_with_id`]. The id is the column default's.
pub async fn release_registered(
    executor: impl Executor<'_>,
    template: &str,
    hash: &str,
    org_id: Option<OrgId>,
    at: DbTime,
) -> Result<Uuid, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "INSERT INTO template_releases (template_name, type, hash, org_id, created_at)
             VALUES ($1, 'fc', $2, $3, NOW() - $4::INTERVAL)
             RETURNING id"
    ))
    .bind(template)
    .bind(hash)
    .bind(org_id)
    .bind(at.interval_before_now())
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Move release `release_id` to registered an hour ago. Fails with
/// `DbErrorKind::NotFound` when there is no such release.
///
/// Stands in for an original that `registration::insert_release`
/// registered an hour before other releases of its build, which a test
/// inserts ahead of it, such as twins it wants first in the heap. The verb
/// stamps `created_at` with its own clock time and nothing writes it again,
/// so a release inserted after others is older than them only once it is
/// dated back.
pub async fn release_registered_an_hour_ago(
    executor: impl Executor<'_>,
    release_id: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_releases SET created_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
        ))
        .bind(release_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Register a Firecracker release `id` of `template` at `hash`, unowned,
/// recording `execution` as its execution metadata.
///
/// Stands in for a release registration (`registration::insert_release`)
/// that came after the test's earlier ones: `created_at` is the insert's
/// own clock time, as the verb's is, and the id is the caller's, a
/// `Uuid::now_v7` taken in registration order. The verb's id is the column
/// default, `space_uuid_v7()`, which orders releases registered within one
/// millisecond at random; production registers them further apart, so ids
/// ascend in registration order, and a test that leases releases by id
/// takes the ids in order rather than wait a millisecond between
/// registrations.
pub async fn release_registered_in_order(
    executor: impl Executor<'_>,
    id: Uuid,
    template: &str,
    hash: &str,
    execution: &JsonValue,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_releases (id, template_name, type, hash, execution_metadata, created_at)
             VALUES ($1, $2, 'fc', $3, $4, clock_timestamp())"
        ))
        .bind(id)
        .bind(template)
        .bind(hash)
        .bind(execution)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// [`release_registered_in_order`] of each of `ids` with the template and
/// hash at the same position of `templates` and `hashes`, all recording
/// `execution`, in one statement. Fails with `DbErrorKind::NotFound` when
/// `ids` is empty.
///
/// Stands in for one registration per release, in the order of `ids`; see
/// [`release_registered_in_order`] for why the ids are the caller's.
pub async fn releases_registered_in_order(
    executor: impl Executor<'_>,
    ids: &[Uuid],
    templates: &[&str],
    hashes: &[String],
    execution: &JsonValue,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_releases (id, template_name, type, hash, execution_metadata, created_at)
             SELECT id, template_name, 'fc', hash, $4, clock_timestamp()
             FROM unnest($1::uuid[], $2::text[], $3::text[]) AS build (id, template_name, hash)"
        ))
        .bind(ids)
        .bind(templates)
        .bind(hashes)
        .bind(execution)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Clear release `release_id`'s execution metadata. Fails with
/// `DbErrorKind::NotFound` when there is no such release.
///
/// Stands in for a release registered without execution metadata in turn
/// with others. This build's registration writes that row for a request
/// that carries none (`registration::insert_release` with `None`), as
/// builders did before builds recorded it, but the verb takes no id: tests
/// that lease releases in a fixed order register them with ids in that
/// order ([`release_registered_in_order`]) and clear the metadata after.
pub async fn release_without_execution_metadata(
    executor: impl Executor<'_>,
    release_id: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_releases SET execution_metadata = NULL WHERE id = $1"
        ))
        .bind(release_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `tag` of `template` to release `release_id`, as moved at `at`.
/// Fails with `DbErrorKind::NotFound` when the template has no such tag.
///
/// Stands in for `release_tags::upsert` retagging the release that long
/// ago: it stamps `modified_at` with the database clock when it moves the
/// tag, so only waiting ages the move. Unlike the verb, it leaves the
/// release's `first_mutable_tag_at` alone, as the template store's
/// `test_support::tag_release` does; a test that needs that mark moves the
/// tag through `release_tags`.
pub async fn tag_moved(
    executor: impl Executor<'_>,
    template: &str,
    tag: &str,
    release_id: Uuid,
    at: DbTime,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_release_tags
             SET template_release_id = $1, modified_at = NOW() - $4::INTERVAL
             WHERE template_name = $2 AND tag = $3"
        ))
        .bind(release_id)
        .bind(template)
        .bind(tag)
        .bind(at.interval_before_now())
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `stale_grant` to granted eight days ago, past the seven-day longest
/// validity, and every other build-base grant of `template` to granted two
/// hours ago, past the unpinned hour, in one statement. Fails with
/// `DbErrorKind::NotFound` when it matches no grant.
///
/// Stands in for grants `build_base_grants::insert` recorded that long ago:
/// it stamps `granted_at` with the database clock, and only waiting ages a
/// grant.
pub async fn stale_base_grant_and_template_grants_aged(
    executor: impl Executor<'_>,
    stale_grant: Uuid,
    template: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_build_base_grants
         SET granted_at = NOW() - CASE WHEN id = $1 THEN INTERVAL '8 days'
                                       ELSE INTERVAL '2 hours' END
         WHERE template_id = $2 OR id = $1"
        ))
        .bind(stale_grant)
        .bind(template)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every build-base grant to granted eight days ago, past the
/// seven-day longest validity. Fails with `DbErrorKind::NotFound` when
/// there is none.
///
/// Stands in for grants `build_base_grants::insert` recorded that long ago;
/// see [`stale_base_grant_and_template_grants_aged`].
pub async fn every_base_grant_granted_eight_days_ago(
    executor: impl Executor<'_>,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_build_base_grants SET granted_at = NOW() - INTERVAL '8 days'"
        ))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every build-base grant of `template` to granted eight days ago,
/// past the seven-day longest validity, pinned or not. Fails with
/// `DbErrorKind::NotFound` when the template has none.
///
/// Stands in for grants `build_base_grants::insert` recorded that long ago;
/// see [`stale_base_grant_and_template_grants_aged`]. Pinning one to a
/// builder (`build_base_grants::pin_to_builder`) leaves `granted_at` alone.
pub async fn base_grants_of_template_granted_eight_days_ago(
    executor: impl Executor<'_>,
    template: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_build_base_grants SET granted_at = NOW() - INTERVAL '8 days'
         WHERE template_id = $1"
        ))
        .bind(template)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Record build-base grant `grant` of `base` for a build of `template` by
/// `org_id`, unpinned, granted two hours ago, past the unpinned hour.
///
/// Stands in for `build_base_grants::insert` two hours ago: it stamps
/// `granted_at` with the database clock, and only waiting ages a grant.
pub async fn base_grant_issued_two_hours_ago(
    executor: impl Executor<'_>,
    grant: Uuid,
    template: &str,
    base: &str,
    org_id: OrgId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_build_base_grants
             (id, template_id, base_template_name, org_id, granted_at)
         VALUES ($1, $3, $4, $2, NOW() - INTERVAL '2 hours')"
        ))
        .bind(grant)
        .bind(org_id)
        .bind(template)
        .bind(base)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Record system publication grant `grant` for `template`, granted eight
/// days ago, past the seven-day validity.
///
/// Stands in for `publication_grants::insert_system` eight days ago: it
/// stamps `granted_at` with the database clock, and only waiting ages a
/// grant.
pub async fn system_publication_grant_issued_eight_days_ago(
    executor: impl Executor<'_>,
    grant: Uuid,
    template: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_system_publication_grants (id, template_name, granted_at)
         VALUES ($1, $2, NOW() - INTERVAL '8 days')"
        ))
        .bind(grant)
        .bind(template)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move system publication grant `grant` to granted eight days ago, past
/// the seven-day validity. Fails with `DbErrorKind::NotFound` when there is
/// no such grant.
///
/// Stands in for `publication_grants::insert_system` eight days ago; see
/// [`system_publication_grant_issued_eight_days_ago`].
pub async fn system_publication_grant_granted_eight_days_ago(
    executor: impl Executor<'_>,
    grant: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_system_publication_grants
             SET granted_at = NOW() - INTERVAL '8 days'
             WHERE id = $1"
        ))
        .bind(grant)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move tenant publication grant `grant` to granted eight days ago, past
/// the seven-day validity of a pinned grant and the hour of an unpinned
/// one. Fails with `DbErrorKind::NotFound` when there is no such grant.
///
/// Stands in for `publication_grants::insert_tenant` eight days ago: it
/// stamps `granted_at` with the database clock, and only waiting ages a
/// grant.
pub async fn tenant_publication_grant_granted_eight_days_ago(
    executor: impl Executor<'_>,
    grant: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_tenant_publication_grants
         SET granted_at = NOW() - INTERVAL '8 days'
         WHERE id = $1"
        ))
        .bind(grant)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Record tenant publication grant `grant` for `org_id`'s build of
/// `template`, pinned to `builder` when given, granted at `at`.
///
/// Stands in for `publication_grants::insert_tenant`, and
/// `publication_grants::pin_tenant_to_builder` once the builder accepted
/// the build, that long ago: the insert stamps `granted_at` with the
/// database clock and the pin leaves it alone, so only waiting ages a
/// grant.
pub async fn tenant_publication_grant_issued(
    executor: impl Executor<'_>,
    grant: Uuid,
    template: &str,
    org_id: OrgId,
    builder: Option<NodeId>,
    at: DbTime,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_tenant_publication_grants
                 (id, template_name, org_id, builder_node_id, granted_at)
             VALUES ($1, $2, $3, $4, NOW() - $5::INTERVAL)"
        ))
        .bind(grant)
        .bind(template)
        .bind(org_id)
        .bind(builder)
        .bind(at.interval_before_now())
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the delete request of template `name` to eight days ago. Fails
/// with `DbErrorKind::NotFound` when there is no such template.
///
/// Stands in for a delete (`templates::mark_deleting` or
/// `templates::request_delete`) requested eight days ago: each stamps
/// `delete_requested_at` with `NOW()` when it is first requested and keeps
/// it after, so only waiting ages the request past retention.
pub async fn template_delete_requested_eight_days_ago(
    executor: impl Executor<'_>,
    name: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE templates
            SET delete_requested_at = NOW() - INTERVAL '8 days'
          WHERE name = $1"
        ))
        .bind(name)
        .execute(executor.into_sqlx())
        .await?,
    )
}
