//! Reads for other crates' tests of what no production read returns: a
//! session's actor (`actor_user_id`), and every session whatever its org,
//! sandbox or expiry. Compiled for this crate's tests and behind the
//! `test-support` feature; enable it only from `[dev-dependencies]`.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use time::OffsetDateTime;

/// A stored session's attribution and attach token, from
/// `data_plane_sessions`. [`crate::insert_session`] writes `actor_user_id`
/// and no production query reads it.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct StoredSession {
    pub session_id: String,
    pub org_id: OrgId,
    pub actor_user_id: Option<UserId>,
    pub kind: String,
    pub token_hash: Option<String>,
    pub token_expires_at: Option<OffsetDateTime>,
}

/// Every stored session, whatever its org, sandbox or expiry, by session id.
pub async fn stored_sessions(executor: impl Executor<'_>) -> Result<Vec<StoredSession>, DbError> {
    Ok(sqlx::query_as::<_, StoredSession>(sql!(
        "SELECT session_id,
                org_id,
                actor_user_id,
                kind,
                token_hash,
                token_expires_at
         FROM data_plane_sessions
         ORDER BY session_id"
    ))
    .fetch_all(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
