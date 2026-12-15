//! Reading a campaign's header.

use pplx_space_postgres_pool::{Db, DbError, Executor};
use pplx_space_sql_locator::sql;

use crate::kinds::Parameters;
use crate::{CampaignId, CampaignKind, CampaignPhase, UnknownValue, count};

/// A campaign's header, as stored.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Campaign {
    pub id: CampaignId,
    pub kind: CampaignKind,
    pub phase: CampaignPhase,
    pub from_ref: String,
    pub to_ref: String,
    pub parameters: Parameters,
    pub max_in_flight_per_node: u64,
    pub max_in_flight_per_cluster: u64,
    pub failure_budget: u64,
    pub reason: String,
    pub generation: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ReadCampaignError {
    #[error(transparent)]
    UnknownValue(#[from] UnknownValue),
    #[error("campaign {id} has parameters no kind takes")]
    Parameters {
        id: CampaignId,
        #[source]
        source: serde_json::Error,
    },
    #[error(transparent)]
    Database(#[from] DbError),
}

type Row = (
    String,
    String,
    String,
    String,
    serde_json::Value,
    i64,
    i64,
    i64,
    String,
    i64,
);

/// `id`'s header, or `None` when there's no such campaign. A stored kind or
/// phase outside the vocabulary, or parameters with a key no kind takes, is
/// an error rather than a guess.
pub async fn read_campaign(db: &Db, id: CampaignId) -> Result<Option<Campaign>, ReadCampaignError> {
    let row = sqlx::query_as::<_, Row>(sql!(
        "SELECT kind, phase, from_ref, to_ref, parameters, max_in_flight_per_node,
                max_in_flight_per_cluster, failure_budget, reason, generation
         FROM rollout_campaigns
         WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(db.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some((
        kind,
        phase,
        from_ref,
        to_ref,
        parameters,
        per_node,
        per_cluster,
        budget,
        reason,
        generation,
    )) = row
    else {
        return Ok(None);
    };
    Ok(Some(Campaign {
        id,
        kind: kind.parse()?,
        phase: phase.parse()?,
        from_ref,
        to_ref,
        parameters: serde_json::from_value(parameters)
            .map_err(|source| ReadCampaignError::Parameters { id, source })?,
        max_in_flight_per_node: count(per_node),
        max_in_flight_per_cluster: count(per_cluster),
        failure_budget: count(budget),
        reason,
        generation: count(generation),
    }))
}
