//! Seeding campaigns and reading their items for tests, here and in the
//! crates that drive them.
//! Compiled for this crate's tests and behind the `test-support` feature;
//! enable it only from `[dev-dependencies]`.

use pplx_space_content_digest::Digest;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::{CampaignId, CampaignKind, CampaignPhase};

/// A campaign row as an operator would create it. Counts are signed so a
/// test can seed values the schema refuses.
#[derive(Clone, Debug)]
pub struct CampaignSeed {
    pub from: EnvironmentReference,
    pub to: EnvironmentReference,
    pub kind: CampaignKind,
    pub phase: CampaignPhase,
    pub per_node: i64,
    pub per_cluster: i64,
    pub failure_budget: i64,
    pub include_running: bool,
}

impl Default for CampaignSeed {
    /// A rolling sandbox campaign from `sha256:00…` to `sha256:01…`.
    fn default() -> Self {
        Self {
            from: EnvironmentReference::new(Digest::sha256([0; 32])),
            to: EnvironmentReference::new(Digest::sha256([1; 32])),
            kind: CampaignKind::Sandboxes,
            phase: CampaignPhase::Rolling,
            per_node: 1,
            per_cluster: 10,
            failure_budget: 3,
            include_running: false,
        }
    }
}

/// Insert `seed`, with `finished_at` set exactly when its phase is terminal,
/// as the schema requires.
pub async fn insert_campaign(
    executor: impl Executor<'_>,
    seed: CampaignSeed,
) -> Result<CampaignId, DbError> {
    let kind = seed.kind.as_str();
    insert_campaign_with_kind(executor, seed, kind).await
}

/// Insert `seed` with `kind` stored verbatim, so a test can seed a kind from a
/// newer build that [`CampaignKind`] doesn't name.
pub async fn insert_campaign_with_kind(
    executor: impl Executor<'_>,
    seed: CampaignSeed,
    kind: &str,
) -> Result<CampaignId, DbError> {
    let id = sqlx::query_scalar::<_, uuid::Uuid>(sql!(
        "INSERT INTO runtime_upgrade_campaigns (
             from_environment_ref, to_environment_ref, kind, phase,
             max_in_flight_per_node, max_in_flight_per_cluster, failure_budget,
             include_running, reason, finished_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'test campaign',
                 CASE WHEN $4 IN ($9, $10) THEN now() END)
         RETURNING id"
    ))
    .bind(seed.from.to_string())
    .bind(seed.to.to_string())
    .bind(kind)
    .bind(seed.phase.as_str())
    .bind(seed.per_node)
    .bind(seed.per_cluster)
    .bind(seed.failure_budget)
    .bind(seed.include_running)
    .bind(CampaignPhase::Completed.as_str())
    .bind(CampaignPhase::Aborted.as_str())
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(CampaignId(id))
}

/// One `runtime_upgrade_items` row as stored (all but `updated_at`), for
/// tests that check how an item ended. No verb returns an item as it
/// stands later: [`lease_items`](crate::lease_items) returns the token and
/// attempt count of each lease it grants, and the store's other verbs
/// report items only as counts. Text columns stay as stored, so a test
/// sees a value outside [`ItemPhase`](crate::ItemPhase) too.
#[derive(Clone, Debug, Eq, PartialEq, sqlx::FromRow)]
pub struct StoredItem {
    pub campaign_id: CampaignId,
    pub subject_kind: String,
    pub subject_id: uuid::Uuid,
    pub phase: String,
    pub attempts: i64,
    pub last_error: Option<String>,
    pub lease_token: Option<uuid::Uuid>,
    pub lease_expires_at: Option<OffsetDateTime>,
}

/// The item of `campaign_id` that names `subject_id`, if there is one. A
/// campaign's items name the one subject kind its kind moves
/// ([`insert_pending`](crate::insert_pending) writes no other), so the
/// subject id is enough.
pub async fn item(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
    subject_id: uuid::Uuid,
) -> Result<Option<StoredItem>, DbError> {
    Ok(sqlx::query_as::<_, StoredItem>(sql!(
        "SELECT campaign_id, subject_kind, subject_id, phase, attempts, last_error,
                lease_token, lease_expires_at
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND subject_id = $2"
    ))
    .bind(campaign_id)
    .bind(subject_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// `campaign_id`'s items, in subject order.
pub async fn items(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
) -> Result<Vec<StoredItem>, DbError> {
    Ok(sqlx::query_as::<_, StoredItem>(sql!(
        "SELECT campaign_id, subject_kind, subject_id, phase, attempts, last_error,
                lease_token, lease_expires_at
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
         ORDER BY subject_kind, subject_id"
    ))
    .bind(campaign_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Every campaign's items that name `subject_id`, of any subject kind, in
/// campaign order.
pub async fn items_of_subject(
    executor: impl Executor<'_>,
    subject_id: uuid::Uuid,
) -> Result<Vec<StoredItem>, DbError> {
    Ok(sqlx::query_as::<_, StoredItem>(sql!(
        "SELECT campaign_id, subject_kind, subject_id, phase, attempts, last_error,
                lease_token, lease_expires_at
         FROM runtime_upgrade_items
         WHERE subject_id = $1
         ORDER BY campaign_id, subject_kind"
    ))
    .bind(subject_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}
