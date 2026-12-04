//! Reading the adopted default, the base an operator reviews a candidate
//! against, and any stored revision. It takes no lock, so the default may be
//! stale at once: a start compares its precondition under the control lock.

use jiff::Timestamp;
use pplx_space_firewall_rules_model::FirewallRuleRevision;
use pplx_space_firewall_rules_protocol::{DecodeError, decode_revision};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::RevisionId;
use crate::fetch::timestamp;

#[cfg(test)]
mod tests;

/// Stored state that can't be read.
#[derive(Debug, thiserror::Error)]
pub enum StoredStateError {
    #[error("stored firewall revision {id} doesn't decode: {source}")]
    StoredRevision { id: RevisionId, source: DecodeError },
    #[error("the firewall_rules_control row is missing")]
    MissingControlRow,
    #[error(transparent)]
    Database(#[from] DbError),
}

/// The adopted default and its document; `None` when no revision is adopted.
/// An unfinished rollout's candidate is never returned. Two statements, which
/// agree because revisions are immutable. It takes the pool, `&Db` (or the
/// driver's pool during the transition), which runs each statement on
/// whichever connection it hands out.
pub async fn read_adopted(
    pool: impl Executor<'_> + Copy,
) -> Result<Option<(RevisionId, FirewallRuleRevision)>, StoredStateError> {
    let id = sqlx::query_scalar::<_, Option<RevisionId>>(sql!(
        "SELECT enrollment_default_revision_id FROM firewall_rules_control WHERE singleton"
    ))
    .fetch_optional(pool.into_sqlx())
    .await
    .map_err(DbError::from)?
    .ok_or(StoredStateError::MissingControlRow)?;
    let Some(id) = id else {
        return Ok(None);
    };
    Ok(Some((id, read_revision(pool.into_sqlx(), id).await?)))
}

/// Read revision `id` back through the protocol's strict decoder. It reads
/// no `created_at`, so instruction fetches and rollout starts don't depend on
/// metadata only the admin view shows.
pub(crate) async fn read_revision(
    executor: impl sqlx::PgExecutor<'_>,
    id: RevisionId,
) -> Result<FirewallRuleRevision, StoredStateError> {
    let document = sqlx::query_scalar::<_, String>(sql!(
        "SELECT jsonb_build_object(
                    'schema_version', ruleset_format_version, 'rules', ruleset)::text
         FROM firewall_rules_revisions
         WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(executor)
    .await
    .map_err(DbError::from)?;
    decode_revision(&document).map_err(|source| StoredStateError::StoredRevision { id, source })
}

/// Revision `id`, decoded strictly, and when it was stored; `None` when
/// there's no such revision. Revisions are immutable, so it takes no lock.
pub async fn read_revision_by_id(
    executor: impl Executor<'_>,
    id: RevisionId,
) -> Result<Option<(FirewallRuleRevision, Timestamp)>, StoredStateError> {
    let Some((document, created_at)) = sqlx::query_as::<_, (String, OffsetDateTime)>(sql!(
        "SELECT jsonb_build_object(
                    'schema_version', ruleset_format_version, 'rules', ruleset)::text,
                created_at
         FROM firewall_rules_revisions
         WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?
    else {
        return Ok(None);
    };
    let revision = decode_revision(&document)
        .map_err(|source| StoredStateError::StoredRevision { id, source })?;
    let created_at = timestamp(created_at).map_err(DbError::from)?;
    Ok(Some((revision, created_at)))
}
