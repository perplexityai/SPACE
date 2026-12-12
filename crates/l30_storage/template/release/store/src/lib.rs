//! Data access for template releases (`template_releases`), their storage
//! locations (`template_release_storage_locations`), and the per-environment
//! `metadata.json` of a release's twin in object storage.
//!
//! A *twin* of a release is a second release of the same template name and
//! hash, bound to another execution environment in `execution_metadata`. It
//! shares its original's artifacts in object storage, so it shares its
//! storage locations too, and has its own `metadata.json` under the build's
//! `environments/<environment>/` key. A runtime upgrade campaign creates
//! twins; this store is the campaign's reader and writer of releases.
//!
//! Release registration (`RegisterTemplateRelease`, in internal-api) reads
//! and inserts releases and their storage locations through
//! [`registration`]'s verbs, the api's lookups and admin routes read them
//! through [`lookup`]'s, internal-api's template catalog reads them through
//! [`catalog`]'s, and the template and admin release deletes remove rows
//! through [`removal`]'s. The credential manager asks
//! [`release_published`] before it vends write credentials for a release's
//! storage, and refuses them for a published release. Of the other
//! statements against these tables:
//!
//! * the locking reads (`FOR UPDATE`) of registration and the admin routes
//!   are [`registration::lock_execution_metadata`],
//!   [`lookup::lock_release_of_present_template`] and
//!   [`removal::lock_releases_of_digest`]; each takes the caller's
//!   transaction, and its lock lasts until that transaction ends. The
//!   callers keep the order they take locks in and the re-checks those
//!   locks keep correct. Registration's fills of a release's execution
//!   metadata and of a found storage location's owner are
//!   [`registration`]'s, run under those locks. The template row locks
//!   they take first are `pplx-space-template-store`'s;
//! * statements that interpolate `digest_original` or `spelling_original`
//!   are this store's, except `pplx-space-cluster-pool`'s reads of the
//!   releases its pool policies retain and of observed demand: the api's
//!   create, base, placement and pool target resolvers, the admin release
//!   population, the tag move's original lookup and the release delete's tag
//!   and twin checks are [`lookup`]'s, internal-api's catalog lookups are
//!   [`catalog`]'s, and registration's original lookup is
//!   [`registration::original_release`];
//! * `pplx-space-template-store`'s tag verbs set `first_mutable_tag_at` on
//!   the release a tag lands on, in the statement that writes the tag, under
//!   a co-writer grant in `ARCHITECTURE.toml`;
//! * other reads of other tables that join a release, and test fixtures,
//!   stay where they are; the create's tag lookup, which reads the tags,
//!   is [`lookup::resolve_by_tag`].
//!
//! Tag writes never move here (see "No tags on twins" below).
//!
//! # Rules the store enforces
//!
//! [`insert_twin`] keeps these rules itself. [`registration::insert_release`]
//! stamps `clock_timestamp()` but checks nothing else: internal-api's
//! registration picks the original's spelling, checks the runtime and owner
//! against the original, and looks for the partition's release before it
//! inserts, all under its publication lock.
//!
//! * **Originals come first.** A build's original release is the earliest one
//!   registered for its digest, preferring an original that owns a storage
//!   location when both spellings of a SHA-256 digest have one. A twin's
//!   insert timestamps it with `clock_timestamp()`, after its original, and
//!   takes its original's exact `hash` spelling, owner and runtime.
//! * **One release per partition.** Nodes cache an unbound build and one bound
//!   to the initial environment in the same legacy partition, so a selector
//!   for the initial environment also matches an unbound release
//!   ([`PartitionSelector`]), and no twin is inserted into a partition that
//!   already has a usable release of the hash (an unattached release without
//!   storage under the original's exact spelling still conflicts on the
//!   partition's unique index; see [`InsertTwin`]).
//! * **Locks follow registration's.** A twin's insert locks its template's
//!   row (`FOR NO KEY UPDATE`) first, which conflicts with the `FOR UPDATE`
//!   registration holds while it inserts and with the lock the admin
//!   release delete takes before its twin check, but not with the key-share
//!   locks of foreign-key checks.
//! * **No tags on twins.** Tags resolve to originals; this store never
//!   writes `template_release_tags`.
//! * **Locks end with the caller's transaction.** [`insert_twin`] runs in a
//!   savepoint it opens inside the caller's transaction. When it succeeds,
//!   the locks it took last until that transaction ends; when it fails,
//!   rolling back the savepoint releases them once that rollback succeeds
//!   (when rolling back itself fails, the verb returns that error, and the
//!   driver queues the rollback again on drop). If the savepoint's open fails
//!   or is cancelled, the driver also queues a rollback of the caller's `Tx`.

use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

pub mod catalog;
pub mod lookup;
mod objects;
pub mod registration;
pub mod removal;
mod resolution;
mod twin;

pub use objects::{
    MAX_RELEASE_OBJECT_BYTES, ObjectAccessError, ReleaseObjects, S3ReleaseObjects,
    TwinMetadataTarget,
};
pub use resolution::{resolved_release, resolved_release_sql};
pub use twin::{InsertTwin, insert_twin};

#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

#[cfg(any(test, feature = "test-support"))]
pub mod spelling_pairs;

/// Which releases a lookup selects by execution environment: those bound to
/// `environment`, and, when the environment caches in the legacy partition
/// (the initial environment), those recorded without one.
///
/// The caller decides `includes_unbound` from the execution catalog
/// (`template_cache_partition`), which this layer doesn't depend on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartitionSelector {
    pub environment: EnvironmentReference,
    pub includes_unbound: bool,
}

impl PartitionSelector {
    /// Whether a release recording `environment`
    /// (`execution_metadata->>'environment'`, unparsed) is in this
    /// partition, as the store's statements select it.
    pub fn contains(&self, environment: Option<&str>) -> bool {
        match environment {
            Some(environment) => environment == self.environment.to_string(),
            None => self.includes_unbound,
        }
    }
}

/// The release a campaign item names, as the item's upgrade reads it.
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub struct ReleaseSubject {
    pub id: Uuid,
    pub template_name: String,
    /// The stored spelling of the hash, bare or `sha256:`.
    pub hash: String,
    pub execution_metadata: Option<serde_json::Value>,
    /// The environment `execution_metadata` binds, unparsed; `None` when
    /// unbound.
    pub environment: Option<String>,
    /// Whether the template is `present`, not being deleted.
    pub template_present: bool,
}

/// Up to `limit` releases selected by `source`, after `after`, by id. A
/// release's id is a UUIDv7, so the order is stable and roughly that of
/// registration.
///
/// When a build owns a storage location under either spelling of its SHA-256
/// digest, a release of that digest without one (an unattached original under
/// the other spelling) is skipped; a build with no storage locations on any
/// release still appears so the caller surfaces it.
pub async fn source_releases_page(
    executor: impl Executor<'_>,
    source: PartitionSelector,
    after: Option<Uuid>,
    limit: u32,
) -> Result<Vec<Uuid>, DbError> {
    Ok(sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT r.id
         FROM template_releases r
         WHERE (r.execution_metadata->>'environment' = $1
                OR ($2 AND r.execution_metadata->>'environment' IS NULL))
           AND ($3::UUID IS NULL OR r.id > $3)
           AND (EXISTS (
                    SELECT 1
                    FROM template_release_storage_locations l
                    WHERE l.template_release_id = r.id)
                OR NOT EXISTS (
                    SELECT 1
                    FROM template_releases any_r
                    JOIN template_release_storage_locations al
                      ON al.template_release_id = any_r.id
                    WHERE any_r.template_name = r.template_name
                      AND any_r.hash IN (
                          r.hash,
                          CASE
                              WHEN r.hash ~ '^sha256:[0-9a-f]{64}$'
                                  THEN substr(r.hash, 8)
                              ELSE r.hash
                          END,
                          CASE
                              WHEN r.hash ~ '^[0-9a-f]{64}$'
                                  THEN 'sha256:' || r.hash
                              ELSE r.hash
                          END)))
         ORDER BY r.id
         LIMIT $4"
    ))
    .bind(source.environment.to_string())
    .bind(source.includes_unbound)
    .bind(after)
    .bind(i64::from(limit))
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Up to `limit` releases selected by `source`, before `before`, newest-first
/// by id (`ORDER BY r.id DESC`), that do not already have a usable release of
/// the same digest (under either hash spelling) in `target`'s partition.
///
/// Walking descending by UUIDv7 `id` ensures campaigns with more than one
/// discovery page enroll the newest releases on the first tick so newest-first
/// leasing is not defeated by pagination.
///
/// Matches [`release_of_hash_in_partition`]'s usability rule: a storage-less
/// release in `target` when another release of the build owns a storage
/// location does not count as a twin, so the source release still surfaces and
/// triggers `InsertTwin::SlotTaken`.
pub async fn untwinned_source_releases_page(
    executor: impl Executor<'_>,
    source: PartitionSelector,
    target: PartitionSelector,
    before: Option<Uuid>,
    limit: u32,
) -> Result<Vec<Uuid>, DbError> {
    Ok(sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT r.id
         FROM template_releases r
         WHERE (r.execution_metadata->>'environment' = $1
                OR ($2 AND r.execution_metadata->>'environment' IS NULL))
           AND ($3::UUID IS NULL OR r.id < $3)
           AND (EXISTS (
                    SELECT 1
                    FROM template_release_storage_locations l
                    WHERE l.template_release_id = r.id)
                OR NOT EXISTS (
                    SELECT 1
                    FROM template_releases any_r
                    JOIN template_release_storage_locations al
                      ON al.template_release_id = any_r.id
                    WHERE any_r.template_name = r.template_name
                      AND any_r.hash IN (
                          r.hash,
                          CASE
                              WHEN r.hash ~ '^sha256:[0-9a-f]{64}$'
                                  THEN substr(r.hash, 8)
                              ELSE r.hash
                          END,
                          CASE
                              WHEN r.hash ~ '^[0-9a-f]{64}$'
                                  THEN 'sha256:' || r.hash
                              ELSE r.hash
                          END)))
           AND NOT EXISTS (
               SELECT 1
               FROM template_releases tw
               WHERE tw.template_name = r.template_name
                 AND tw.hash IN (
                     r.hash,
                     CASE
                         WHEN r.hash ~ '^sha256:[0-9a-f]{64}$'
                             THEN substr(r.hash, 8)
                         ELSE r.hash
                     END,
                     CASE
                         WHEN r.hash ~ '^[0-9a-f]{64}$'
                             THEN 'sha256:' || r.hash
                         ELSE r.hash
                     END)
                 AND (tw.execution_metadata->>'environment' = $5
                      OR ($6 AND tw.execution_metadata->>'environment' IS NULL))
                 AND (EXISTS (
                          SELECT 1
                          FROM template_release_storage_locations tl
                          WHERE tl.template_release_id = tw.id)
                      OR NOT EXISTS (
                          SELECT 1
                          FROM template_releases any_t
                          JOIN template_release_storage_locations atl
                            ON atl.template_release_id = any_t.id
                          WHERE any_t.template_name = tw.template_name
                            AND any_t.hash IN (
                                r.hash,
                                CASE
                                    WHEN r.hash ~ '^sha256:[0-9a-f]{64}$'
                                        THEN substr(r.hash, 8)
                                    ELSE r.hash
                                END,
                                CASE
                                    WHEN r.hash ~ '^[0-9a-f]{64}$'
                                        THEN 'sha256:' || r.hash
                                    ELSE r.hash
                                END))))
         ORDER BY r.id DESC
         LIMIT $4"
    ))
    .bind(source.environment.to_string())
    .bind(source.includes_unbound)
    .bind(before)
    .bind(i64::from(limit))
    .bind(target.environment.to_string())
    .bind(target.includes_unbound)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// The release `release_id`, or `None` when there is none. Takes no lock.
pub async fn release_subject(
    executor: impl Executor<'_>,
    release_id: Uuid,
) -> Result<Option<ReleaseSubject>, DbError> {
    Ok(sqlx::query_as::<_, ReleaseSubject>(sql!(
        "SELECT r.id,
                r.template_name,
                r.hash,
                r.execution_metadata,
                r.execution_metadata->>'environment' AS environment,
                t.desired_state = 'present' AS template_present
         FROM template_releases r
         JOIN templates t ON t.name = r.template_name
         WHERE r.id = $1"
    ))
    .bind(release_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The original of release `release_id` when it's a twin, as registration
/// finds it: of the earliest release under each spelling of its hash (bare
/// or `sha256:<hex>`), the one owning a storage location, then the earliest,
/// when `release_id` is bound to an environment other than that original's.
/// A twin copies its original's hash and is registered after it, so it's
/// never one, even with a storage location its original lacks. `None` when
/// `release_id` is in its original's environment (an original, or the
/// build's other spelling beside it) or gone. `initial_environment` is the
/// initial environment, which unbound releases count as. Takes no lock.
pub async fn twin_original(
    executor: impl Executor<'_>,
    release_id: Uuid,
    initial_environment: EnvironmentReference,
) -> Result<Option<Uuid>, DbError> {
    Ok(sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT o.id
         FROM template_releases r
         CROSS JOIN LATERAL (
             SELECT o.id, o.execution_metadata
             FROM template_releases o
             WHERE o.template_name = r.template_name
               AND o.hash IN (
                   r.hash,
                   CASE
                       WHEN r.hash ~ '^sha256:[0-9a-f]{64}$' THEN substr(r.hash, 8)
                       ELSE r.hash
                   END,
                   CASE
                       WHEN r.hash ~ '^[0-9a-f]{64}$' THEN 'sha256:' || r.hash
                       ELSE r.hash
                   END)
               AND NOT EXISTS (
                   SELECT 1
                   FROM template_releases e
                   WHERE e.template_name = o.template_name
                     AND e.hash = o.hash
                     AND (e.created_at, e.id) < (o.created_at, o.id))
             ORDER BY
                 EXISTS (
                     SELECT 1
                     FROM template_release_storage_locations l
                     WHERE l.template_release_id = o.id) DESC,
                 o.created_at,
                 o.id
             LIMIT 1) o
         WHERE r.id = $1
           AND COALESCE(r.execution_metadata->>'environment', $2)
               IS DISTINCT FROM COALESCE(o.execution_metadata->>'environment', $2)"
    ))
    .bind(release_id)
    .bind(initial_environment.to_string())
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The twins of release `original`: the releases of its template at its
/// hash, under either spelling, bound to an environment other than its own,
/// in id order. `initial_environment` is the initial environment, which
/// unbound releases count as, so a release of the build in the original's
/// own environment (the build's other spelling, registered before the prefix
/// was required) isn't one. Empty when `original` is gone or has no twins.
/// The caller decides that `original` is an original; of a twin, this
/// returns the other releases outside the twin's environment. Takes no lock.
pub async fn twin_releases(
    executor: impl Executor<'_>,
    original: Uuid,
    initial_environment: EnvironmentReference,
) -> Result<Vec<Uuid>, DbError> {
    Ok(sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT r.id
         FROM template_releases o
         JOIN template_releases r
           ON r.template_name = o.template_name
          AND r.hash IN (
              o.hash,
              CASE
                  WHEN o.hash ~ '^sha256:[0-9a-f]{64}$' THEN substr(o.hash, 8)
                  ELSE o.hash
              END,
              CASE
                  WHEN o.hash ~ '^[0-9a-f]{64}$' THEN 'sha256:' || o.hash
                  ELSE o.hash
              END)
          AND COALESCE(r.execution_metadata->>'environment', $2)
              IS DISTINCT FROM COALESCE(o.execution_metadata->>'environment', $2)
         WHERE o.id = $1
         ORDER BY r.id"
    ))
    .bind(original)
    .bind(initial_environment.to_string())
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// The release of `template_name` at `hash` that `selector` selects, under
/// either spelling of the hash, bare or `sha256:<hex>`, whichever `hash` is
/// (a release registered before the prefix was required is stored bare, and
/// one registered since under the canonical spelling), preferring `hash`'s
/// own spelling, or `None`.
///
/// Registration never attaches to the other spelling's original, so a digest
/// can carry an unattached release without storage alongside storage-backed
/// releases under the preferred spelling; when any release of the build owns a
/// storage location, a release without one is ignored here so it neither
/// blocks a twin insert nor stands in for a base release. A derived build
/// names its base by template and hash, so this finds the base's release in a
/// campaign's source partition, an original or a twin. Takes no lock.
pub async fn release_of_hash_in_partition(
    executor: impl Executor<'_>,
    template_name: &str,
    hash: &str,
    selector: PartitionSelector,
) -> Result<Option<Uuid>, DbError> {
    let other_spelling = match objects::sha256_hex(hash) {
        Some(hex) if hash.starts_with("sha256:") => hex.to_owned(),
        Some(hex) => format!("sha256:{hex}"),
        None => hash.to_owned(),
    };
    Ok(sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT r.id
         FROM template_releases r
         WHERE r.template_name = $1
           AND r.hash IN ($2, $3)
           AND (r.execution_metadata->>'environment' = $4
                OR ($5 AND r.execution_metadata->>'environment' IS NULL))
           AND (EXISTS (
                    SELECT 1
                    FROM template_release_storage_locations l
                    WHERE l.template_release_id = r.id)
                OR NOT EXISTS (
                    SELECT 1
                    FROM template_releases any_r
                    JOIN template_release_storage_locations al
                      ON al.template_release_id = any_r.id
                    WHERE any_r.template_name = r.template_name
                      AND any_r.hash IN ($2, $3)))
         ORDER BY (r.hash = $2) DESC, r.created_at, r.id
         LIMIT 1"
    ))
    .bind(template_name)
    .bind(hash)
    .bind(&other_spelling)
    .bind(selector.environment.to_string())
    .bind(selector.includes_unbound)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Every release of `template_name`'s build in `selector`'s partition under
/// either spelling of the hash, bare or `sha256:<hex>`, newest first (by
/// `created_at`, then id). Unlike [`release_of_hash_in_partition`], a release
/// without storage locations is included: its pool configs serve creates of
/// its spelling too. Takes no lock.
pub async fn releases_of_hash_in_partition(
    executor: impl Executor<'_>,
    template_name: &str,
    hash: &str,
    selector: PartitionSelector,
) -> Result<Vec<Uuid>, DbError> {
    let other_spelling = match objects::sha256_hex(hash) {
        Some(hex) if hash.starts_with("sha256:") => hex.to_owned(),
        Some(hex) => format!("sha256:{hex}"),
        None => hash.to_owned(),
    };
    Ok(sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT r.id
         FROM template_releases r
         WHERE r.template_name = $1
           AND r.hash IN ($2, $3)
           AND (r.execution_metadata->>'environment' = $4
                OR ($5 AND r.execution_metadata->>'environment' IS NULL))
         ORDER BY r.created_at DESC, r.id DESC"
    ))
    .bind(template_name)
    .bind(hash)
    .bind(&other_spelling)
    .bind(selector.environment.to_string())
    .bind(selector.includes_unbound)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// The storage connection strings of `release_id`, oldest first, encrypted
/// or not: the application pool can't see the encryption sidecar, so check
/// [`has_encrypted_storage_locations`] on the credentials pool before
/// treating them as plaintext. Takes no lock.
pub async fn storage_locations(
    executor: impl Executor<'_>,
    release_id: Uuid,
) -> Result<Vec<String>, DbError> {
    Ok(sqlx::query_scalar::<_, String>(sql!(
        "SELECT storage_connection_string
         FROM template_release_storage_locations
         WHERE template_release_id = $1
         ORDER BY created_at, id"
    ))
    .bind(release_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Whether any storage location of `release_id` carries an owner-scoped
/// encryption sidecar (`template_release_storage_location_encrypted_fields`).
///
/// The sidecar is credential-fenced: run this on the credentials pool, since
/// the application pool has no grant on it.
pub async fn has_encrypted_storage_locations(
    credentials_executor: impl Executor<'_>,
    release_id: Uuid,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
             SELECT 1
             FROM template_release_storage_location_encrypted_fields e
             JOIN template_release_storage_locations l
               ON l.id = e.template_release_storage_location_id
             WHERE l.template_release_id = $1)"
    ))
    .bind(release_id)
    .fetch_one(credentials_executor.into_sqlx())
    .await?)
}

/// Whether a storage location is registered for any release of
/// `template_name` at `hash`, under either spelling of the hash: the
/// canonical `sha256:<hex>`, or the bare hex a release registered before the
/// prefix was required is stored under. A published release is immutable.
/// Takes no lock.
pub async fn release_published(
    executor: impl Executor<'_>,
    template_name: &str,
    hash: &ContentHash,
) -> Result<bool, DbError> {
    let canonical = hash.to_string();
    let bare = canonical.trim_prefix("sha256:").to_string();
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
             FROM template_release_storage_locations location
             JOIN template_releases release
               ON release.id = location.template_release_id
             WHERE release.template_name = $1
               AND release.hash IN ($2, $3))"
    ))
    .bind(template_name)
    .bind(canonical)
    .bind(bare)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether `template_name` carries an owner-scoped encryption sidecar: the
/// per-template DEK (`template_encrypted_fields`) or a storage-location DEK of
/// one of its releases
/// (`template_release_storage_location_encrypted_fields`).
///
/// Both sidecars are credential-fenced: run this on the credentials pool,
/// since the application pool has no grant on them. Takes no lock.
pub async fn template_has_owner_encryption(
    credentials_executor: impl Executor<'_>,
    template_name: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
                 SELECT 1 FROM template_encrypted_fields WHERE template_name = $1
             )
             OR EXISTS (
                 SELECT 1
                   FROM template_release_storage_location_encrypted_fields e
                   JOIN template_release_storage_locations l
                     ON l.id = e.template_release_storage_location_id
                   JOIN template_releases r
                     ON r.id = l.template_release_id
                  WHERE r.template_name = $1
             )"
    ))
    .bind(template_name)
    .fetch_one(credentials_executor.into_sqlx())
    .await?)
}

/// End a verb's transaction or savepoint: commit (release) it when `result`
/// is `Ok`, roll it back otherwise.
///
/// When the rollback itself fails, that error is returned instead of
/// `result`'s, so a caller never reads a failed cleanup as a confirmed one.
/// The connection is then suspect, and sqlx queues another rollback for it
/// when the transaction drops. Nothing the verb wrote commits.
pub(crate) async fn end_transaction<T, E: From<DbError>>(
    tx: Tx<'_>,
    result: Result<T, E>,
) -> Result<T, E> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}
