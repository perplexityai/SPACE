//! Starting a campaign. A new campaign is at generation 0.
//!
//! A kind's [`Exclusivity`] bounds its unfinished campaigns: one per source,
//! or one of the kind. [`create_campaign`] enforces it without a constraint:
//! creators that could conflict serialize on a transaction-scoped advisory
//! lock, and each looks for an unfinished campaign after taking it, so the
//! second sees the first's committed row. A finished campaign holds nothing:
//! one aborted with an item still in flight keeps that item's lease until it
//! lapses, and [`crate::lease_items`] gives the subject to no other campaign
//! while it lives. A campaign created by a direct `INSERT` bypasses the check.

use pplx_space_accounts::UserId;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_sql_locator::sql;

use crate::kinds::{Exclusivity, Parameters};
use crate::{CampaignId, CampaignKind, CampaignPhase, end_transaction, stored};

/// A campaign to start.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewCampaign {
    pub kind: CampaignKind,
    /// The version subjects move off, in the kind's form
    /// ([`CampaignKind::check_ref`]).
    pub from_ref: String,
    /// The version subjects move to, in the same form.
    pub to_ref: String,
    pub parameters: Parameters,
    /// Start as a canary, moving one subject and then waiting for an
    /// operator's resume; otherwise start rolling.
    pub canary: bool,
    pub max_in_flight_per_node: u64,
    pub max_in_flight_per_cluster: u64,
    pub failure_budget: u64,
    /// Why the campaign runs: 1 to 1024 characters, no NUL.
    pub reason: String,
    pub created_by: Option<UserId>,
}

#[derive(Debug, thiserror::Error)]
pub enum CreateCampaignError {
    #[error("campaign {0} is unfinished and holds this kind or source; finish or abort it first")]
    AlreadyUnfinished(CampaignId),
    #[error("invalid campaign: {0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Why `reason` can't be recorded: it must be 1 to 1024 characters with no
/// NUL, matching the schema's `CHECK`.
pub fn check_reason(reason: &str) -> Result<(), &'static str> {
    let chars = reason.chars().count();
    if chars == 0 || chars > 1024 || reason.contains('\0') {
        Err("the reason must be 1 to 1024 characters with no NUL")
    } else {
        Ok(())
    }
}

/// Why `campaign` can't be started whatever else the database holds.
pub fn validate(campaign: &NewCampaign) -> Result<(), &'static str> {
    let kind = campaign.kind;
    kind.check_ref(&campaign.from_ref)?;
    kind.check_ref(&campaign.to_ref)?;
    kind.check_parameters(&campaign.parameters)?;
    if campaign.from_ref == campaign.to_ref {
        Err("the source and target must differ")
    } else if campaign.max_in_flight_per_cluster == 0 {
        Err("max_in_flight_per_cluster must be at least 1")
    } else if campaign.max_in_flight_per_node == 0
        || campaign.max_in_flight_per_node > campaign.max_in_flight_per_cluster
    {
        Err("max_in_flight_per_node must be at least 1 and at most max_in_flight_per_cluster")
    } else if campaign.failure_budget == 0 {
        Err("failure_budget must be at least 1")
    } else {
        check_reason(&campaign.reason)
    }
}

/// Start `campaign`, refusing while an unfinished campaign holds its kind or
/// source ([`CampaignKind::exclusivity`]). Opens a transaction on `db`. The
/// look for an unfinished campaign runs after the lock, so it's race free
/// only at `READ COMMITTED`.
pub async fn create_campaign(
    db: &Db,
    campaign: &NewCampaign,
) -> Result<CampaignId, CreateCampaignError> {
    validate(campaign).map_err(CreateCampaignError::Invalid)?;
    let mut tx = db.begin().await?;
    let created = create_in(&mut tx, campaign).await;
    end_transaction(tx, created).await
}

async fn create_in(
    tx: &mut Tx<'_>,
    campaign: &NewCampaign,
) -> Result<CampaignId, CreateCampaignError> {
    // `None` matches any source.
    let source = match campaign.kind.exclusivity() {
        Exclusivity::PerSource => Some(campaign.from_ref.as_str()),
        Exclusivity::PerKind => None,
    };
    let key = format!(
        "rollout_campaigns/create/{}/{}",
        campaign.kind,
        source.unwrap_or("")
    );
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
    ))
    .bind(key)
    .execute((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    let unfinished = sqlx::query_scalar::<_, CampaignId>(sql!(
        "SELECT id
         FROM rollout_campaigns
         WHERE kind = $1
           AND ($2::text IS NULL OR from_ref = $2)
           AND finished_at IS NULL
         ORDER BY id
         LIMIT 1"
    ))
    .bind(campaign.kind.as_str())
    .bind(source)
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    if let Some(unfinished) = unfinished {
        return Err(CreateCampaignError::AlreadyUnfinished(unfinished));
    }
    let phase = if campaign.canary {
        CampaignPhase::Canary
    } else {
        CampaignPhase::Rolling
    };
    // Parameters is a struct of plain fields, which always serializes.
    let parameters = serde_json::to_value(&campaign.parameters)
        .map_err(|_| CreateCampaignError::Invalid("the parameters don't serialize"))?;
    Ok(sqlx::query_scalar::<_, CampaignId>(sql!(
        "INSERT INTO rollout_campaigns (
             kind, phase, from_ref, to_ref, parameters,
             max_in_flight_per_node, max_in_flight_per_cluster, failure_budget,
             reason, created_by_user_id, updated_by_user_id
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10)
         RETURNING id"
    ))
    .bind(campaign.kind.as_str())
    .bind(phase.as_str())
    .bind(&campaign.from_ref)
    .bind(&campaign.to_ref)
    .bind(parameters)
    .bind(stored(campaign.max_in_flight_per_node))
    .bind(stored(campaign.max_in_flight_per_cluster))
    .bind(stored(campaign.failure_budget))
    .bind(&campaign.reason)
    .bind(campaign.created_by)
    .fetch_one(tx.into_sqlx())
    .await
    .map_err(DbError::from)?)
}
