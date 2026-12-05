//! Nodeless candidate selection queries for [`super::lease_items`],
//! [`super::lease_items_after`], and [`super::lease_selected_items`].

use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use super::LeaseHeader;
use super::candidates::NodeCandidates;
use super::receipts::{STARTED_HOLD_PREFIX, UNSTARTED_PREFIX};
use crate::{CampaignId, ItemPhase};

pub(crate) const NODELESS_ROLLING_FIRST: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4)
     SELECT (SELECT total FROM in_flight), ARRAY(
         SELECT i.subject_id FROM runtime_upgrade_items i
         WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.phase = $2 ORDER BY i.subject_id LIMIT $3)"
);

pub(crate) const NODELESS_ROLLING_AFTER: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4)
     SELECT (SELECT total FROM in_flight), ARRAY(SELECT w.subject_id FROM (
         (SELECT 0 AS r, i.subject_id FROM runtime_upgrade_items i WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.phase = $2 AND i.subject_id > $6 ORDER BY i.subject_id LIMIT $3)
         UNION ALL
         (SELECT 1 AS r, i.subject_id FROM runtime_upgrade_items i WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.phase = $2 AND i.subject_id <= $6 ORDER BY i.subject_id LIMIT $3)
     ) w ORDER BY w.r, w.subject_id LIMIT $3)"
);

const NODELESS_SELECTED: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4)
     SELECT (SELECT total FROM in_flight), ARRAY(SELECT i.subject_id FROM runtime_upgrade_items i
         WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.subject_kind = $6 AND i.phase = $2 AND i.subject_id = ANY($7)
           AND (NOT $8 OR (i.last_error IS NOT NULL AND NOT starts_with(i.last_error, $9) AND (i.attempts > 0 OR starts_with(i.last_error, $10)))
                OR NOT EXISTS (SELECT 1 FROM runtime_upgrade_items s WHERE s.campaign_id = $1 AND s.phase = 'pending' AND s.phase = $2 AND s.last_error IS NOT NULL
                                 AND NOT starts_with(s.last_error, $9) AND (s.attempts > 0 OR starts_with(s.last_error, $10))))
         ORDER BY array_position($7, i.subject_id), i.subject_id LIMIT $3)"
);

pub(crate) const NODELESS_CANARY_FIRST: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4),
     started_pending AS MATERIALIZED (
         SELECT i.subject_id FROM runtime_upgrade_items i WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.phase = 'pending' AND i.phase = $2
           AND i.last_error IS NOT NULL AND NOT starts_with(i.last_error, $6) AND (i.attempts > 0 OR starts_with(i.last_error, $7)) ORDER BY i.subject_id LIMIT $3),
     untouched_pending AS (
         SELECT i.subject_id FROM runtime_upgrade_items i WHERE NOT EXISTS (SELECT 1 FROM started_pending) AND (SELECT total FROM in_flight) < $5
           AND i.campaign_id = $1 AND i.phase = $2 ORDER BY i.subject_id LIMIT $3)
     SELECT (SELECT total FROM in_flight), ARRAY(
         SELECT c.subject_id FROM (SELECT 0 AS p, sp.subject_id FROM started_pending sp UNION ALL SELECT 1 AS p, up.subject_id FROM untouched_pending up) c ORDER BY c.p, c.subject_id LIMIT $3)"
);

pub(crate) const NODELESS_CANARY_AFTER: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4),
     started_forward AS MATERIALIZED (
         SELECT i.subject_id FROM runtime_upgrade_items i WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.phase = 'pending' AND i.phase = $2 AND i.subject_id > $7
           AND i.last_error IS NOT NULL AND NOT starts_with(i.last_error, $6) AND (i.attempts > 0 OR starts_with(i.last_error, $8)) ORDER BY i.subject_id LIMIT $3),
     started_forward_stats AS MATERIALIZED (SELECT count(*)::bigint AS scanned FROM started_forward),
     started_wrap AS MATERIALIZED (
         SELECT i.subject_id FROM runtime_upgrade_items i WHERE (SELECT total FROM in_flight) < $5 AND (SELECT scanned FROM started_forward_stats) < $3
           AND i.campaign_id = $1 AND i.phase = 'pending' AND i.phase = $2 AND i.subject_id <= $7
           AND i.last_error IS NOT NULL AND NOT starts_with(i.last_error, $6) AND (i.attempts > 0 OR starts_with(i.last_error, $8))
         ORDER BY i.subject_id LIMIT GREATEST($3 - (SELECT scanned FROM started_forward_stats), 0)),
     has_started AS MATERIALIZED (SELECT ((SELECT scanned FROM started_forward_stats) > 0 OR EXISTS (SELECT 1 FROM started_wrap)) AS yes),
     untouched_forward AS MATERIALIZED (
         SELECT i.subject_id FROM runtime_upgrade_items i WHERE NOT (SELECT yes FROM has_started) AND (SELECT total FROM in_flight) < $5
           AND i.campaign_id = $1 AND i.phase = $2 AND i.subject_id > $7 ORDER BY i.subject_id LIMIT $3),
     untouched_forward_stats AS MATERIALIZED (SELECT count(*)::bigint AS scanned FROM untouched_forward),
     untouched_wrap AS MATERIALIZED (
         SELECT i.subject_id FROM runtime_upgrade_items i WHERE NOT (SELECT yes FROM has_started) AND (SELECT total FROM in_flight) < $5
           AND (SELECT scanned FROM untouched_forward_stats) < $3 AND i.campaign_id = $1 AND i.phase = $2 AND i.subject_id <= $7
         ORDER BY i.subject_id LIMIT GREATEST($3 - (SELECT scanned FROM untouched_forward_stats), 0))
     SELECT (SELECT total FROM in_flight), ARRAY(
         SELECT c.subject_id FROM (
             SELECT 0 AS p, 0 AS w, sf.subject_id FROM started_forward sf UNION ALL SELECT 0 AS p, 1 AS w, sw.subject_id FROM started_wrap sw
             UNION ALL SELECT 1 AS p, 0 AS w, uf.subject_id FROM untouched_forward uf UNION ALL SELECT 1 AS p, 1 AS w, uw.subject_id FROM untouched_wrap uw
         ) c ORDER BY c.p, c.w, c.subject_id LIMIT $3)"
);

fn pack(inf: i64, p: Vec<Uuid>, lim: u32) -> NodeCandidates {
    let full = lim > 0 && p.len() >= lim as usize;
    let last = p.last().copied();
    let v = p.into_iter().map(|id| (id, None)).collect();
    (vec![(None, inf)], v, last, full)
}

pub(super) async fn nodeless_candidates(
    tx: &mut Tx<'_>,
    id: CampaignId,
    h: &LeaseHeader,
    sel: Option<&[Uuid]>,
    after: Option<Uuid>,
    lim: u32,
) -> Result<NodeCandidates, DbError> {
    let head = |q: &'static str| {
        sqlx::query_as::<_, (i64, Vec<Uuid>)>(q)
            .bind(id)
            .bind(ItemPhase::Pending.as_str())
            .bind(i64::from(lim))
            .bind(ItemPhase::InFlight.as_str())
            .bind(h.effective_per_cluster)
    };
    let q = if let Some(s) = sel {
        head(NODELESS_SELECTED)
            .bind(h.subject_kind.as_str())
            .bind(s)
            .bind(h.canary)
            .bind(UNSTARTED_PREFIX)
            .bind(STARTED_HOLD_PREFIX)
    } else if h.canary {
        match after {
            Some(cur) => head(NODELESS_CANARY_AFTER).bind(UNSTARTED_PREFIX).bind(cur),
            None => head(NODELESS_CANARY_FIRST).bind(UNSTARTED_PREFIX),
        }
        .bind(STARTED_HOLD_PREFIX)
    } else {
        match after {
            Some(cur) => head(NODELESS_ROLLING_AFTER).bind(cur),
            None => head(NODELESS_ROLLING_FIRST),
        }
    };
    let (inf, p) = q.fetch_one((&mut *tx).into_sqlx()).await?;
    Ok(pack(inf, p, lim))
}
