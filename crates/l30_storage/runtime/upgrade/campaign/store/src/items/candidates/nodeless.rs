//! Nodeless candidate selection queries (`template_releases`, etc.) for
//! [`crate::items::lease_items`], [`crate::items::lease_items_after`], and
//! [`crate::items::lease_selected_items`].

use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use super::NodeCandidates;
use crate::items::{LeaseHeader, STARTED_HOLD_PREFIX, UNSTARTED_PREFIX};
use crate::{CampaignId, CampaignKind, ItemPhase};

pub(crate) const NODELESS_ROLLING_FIRST: &str = sql!(
    "WITH in_flight AS (
         SELECT count(*) AS total
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND phase = $4
     )
     SELECT
         (SELECT total FROM in_flight),
         ARRAY(
             SELECT i.subject_id
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight) < $5
               AND i.campaign_id = $1
               AND i.phase = $2
             ORDER BY i.subject_id
             LIMIT $3
         )"
);

pub(crate) const NODELESS_ROLLING_AFTER: &str = sql!(
    "WITH in_flight AS (
         SELECT count(*) AS total
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND phase = $4
     )
     SELECT
         (SELECT total FROM in_flight),
         ARRAY(
             SELECT wrapped.subject_id
             FROM (
                 (
                     SELECT 0 AS wrap_rank, i.subject_id
                     FROM runtime_upgrade_items i
                     WHERE (SELECT total FROM in_flight) < $5
                       AND i.campaign_id = $1
                       AND i.phase = $2
                       AND i.subject_id > $6
                     ORDER BY i.subject_id
                     LIMIT $3
                 )
                 UNION ALL
                 (
                     SELECT 1 AS wrap_rank, i.subject_id
                     FROM runtime_upgrade_items i
                     WHERE (SELECT total FROM in_flight) < $5
                       AND i.campaign_id = $1
                       AND i.phase = $2
                       AND i.subject_id <= $6
                     ORDER BY i.subject_id
                     LIMIT $3
                 )
             ) wrapped
             ORDER BY wrapped.wrap_rank, wrapped.subject_id
             LIMIT $3
         )"
);

const NODELESS_SELECTED: &str = sql!(
    "WITH in_flight AS (
         SELECT count(*) AS total
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND phase = $4
     )
     SELECT
         (SELECT total FROM in_flight),
         ARRAY(
             SELECT i.subject_id
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight) < $5
               AND i.campaign_id = $1
               AND i.subject_kind = $6
               AND i.phase = $2
               AND i.subject_id = ANY($7)
               AND (
                   NOT $8
                   OR (
                       i.last_error IS NOT NULL
                       AND (
                           CASE
                               WHEN $9
                               THEN NOT starts_with(i.last_error, $10)
                               ELSE NOT starts_with(i.last_error, $10)
                                    AND (i.attempts > 0 OR starts_with(i.last_error, $11))
                           END
                       )
                   )
                   OR NOT EXISTS (
                       SELECT 1
                       FROM runtime_upgrade_items started
                       WHERE started.campaign_id = $1
                         AND started.phase = $2
                         AND started.last_error IS NOT NULL
                         AND (
                             CASE
                                 WHEN $9
                                 THEN NOT starts_with(started.last_error, $10)
                                 ELSE NOT starts_with(started.last_error, $10)
                                      AND (started.attempts > 0 OR starts_with(started.last_error, $11))
                             END
                         )
                   )
               )
             ORDER BY array_position($7, i.subject_id), i.subject_id
             LIMIT $3
         )"
);

pub(crate) const NODELESS_CANARY_FIRST: &str = sql!(
    "WITH in_flight AS (
         SELECT count(*) AS total
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND phase = $4
     ),
     started_pending AS MATERIALIZED (
         SELECT i.subject_id
         FROM runtime_upgrade_items i
         WHERE (SELECT total FROM in_flight) < $5
           AND i.campaign_id = $1
           AND i.phase = $2
           AND i.last_error IS NOT NULL
           AND (
               CASE
                   WHEN $6
                   THEN NOT starts_with(i.last_error, $7)
                   ELSE NOT starts_with(i.last_error, $7)
                        AND (i.attempts > 0 OR starts_with(i.last_error, $8))
               END
           )
         ORDER BY i.subject_id
         LIMIT $3
     ),
     untouched_pending AS (
         SELECT i.subject_id
         FROM runtime_upgrade_items i
         WHERE NOT EXISTS (SELECT 1 FROM started_pending)
           AND (SELECT total FROM in_flight) < $5
           AND i.campaign_id = $1
           AND i.phase = $2
         ORDER BY i.subject_id
         LIMIT $3
     )
     SELECT
         (SELECT total FROM in_flight),
         ARRAY(
             SELECT candidate.subject_id
             FROM (
                 SELECT 0 AS priority, sp.subject_id FROM started_pending sp
                 UNION ALL
                 SELECT 1 AS priority, up.subject_id FROM untouched_pending up
             ) candidate
             ORDER BY candidate.priority, candidate.subject_id
             LIMIT $3
         )"
);

pub(crate) const NODELESS_CANARY_AFTER: &str = sql!(
    "WITH in_flight AS (
         SELECT count(*) AS total
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND phase = $4
     ),
     started_forward AS MATERIALIZED (
         SELECT i.subject_id
         FROM runtime_upgrade_items i
         WHERE (SELECT total FROM in_flight) < $5
           AND i.campaign_id = $1
           AND i.phase = $2
           AND i.subject_id > $8
           AND i.last_error IS NOT NULL
           AND (
               CASE
                   WHEN $6
                   THEN NOT starts_with(i.last_error, $7)
                   ELSE NOT starts_with(i.last_error, $7)
                        AND (i.attempts > 0 OR starts_with(i.last_error, $9))
               END
           )
         ORDER BY i.subject_id
         LIMIT $3
     ),
     started_forward_stats AS MATERIALIZED (
         SELECT count(*)::bigint AS scanned
         FROM started_forward
     ),
     started_wrap AS MATERIALIZED (
         SELECT i.subject_id
         FROM runtime_upgrade_items i
         WHERE (SELECT total FROM in_flight) < $5
           AND (SELECT scanned FROM started_forward_stats) < $3
           AND i.campaign_id = $1
           AND i.phase = $2
           AND i.subject_id <= $8
           AND i.last_error IS NOT NULL
           AND (
               CASE
                   WHEN $6
                   THEN NOT starts_with(i.last_error, $7)
                   ELSE NOT starts_with(i.last_error, $7)
                        AND (i.attempts > 0 OR starts_with(i.last_error, $9))
               END
           )
         ORDER BY i.subject_id
         LIMIT GREATEST($3 - (SELECT scanned FROM started_forward_stats), 0)
     ),
     has_started AS MATERIALIZED (
         SELECT (
             (SELECT scanned FROM started_forward_stats) > 0
             OR EXISTS (SELECT 1 FROM started_wrap)
         ) AS yes
     ),
     untouched_forward AS MATERIALIZED (
         SELECT i.subject_id
         FROM runtime_upgrade_items i
         WHERE NOT (SELECT yes FROM has_started)
           AND (SELECT total FROM in_flight) < $5
           AND i.campaign_id = $1
           AND i.phase = $2
           AND i.subject_id > $8
         ORDER BY i.subject_id
         LIMIT $3
     ),
     untouched_forward_stats AS MATERIALIZED (
         SELECT count(*)::bigint AS scanned
         FROM untouched_forward
     ),
     untouched_wrap AS MATERIALIZED (
         SELECT i.subject_id
         FROM runtime_upgrade_items i
         WHERE NOT (SELECT yes FROM has_started)
           AND (SELECT total FROM in_flight) < $5
           AND (SELECT scanned FROM untouched_forward_stats) < $3
           AND i.campaign_id = $1
           AND i.phase = $2
           AND i.subject_id <= $8
         ORDER BY i.subject_id
         LIMIT GREATEST($3 - (SELECT scanned FROM untouched_forward_stats), 0)
     )
     SELECT
         (SELECT total FROM in_flight),
         ARRAY(
             SELECT candidate.subject_id
             FROM (
                 SELECT 0 AS priority, 0 AS wrap_rank, sf.subject_id FROM started_forward sf
                 UNION ALL
                 SELECT 0 AS priority, 1 AS wrap_rank, sw.subject_id FROM started_wrap sw
                 UNION ALL
                 SELECT 1 AS priority, 0 AS wrap_rank, uf.subject_id FROM untouched_forward uf
                 UNION ALL
                 SELECT 1 AS priority, 1 AS wrap_rank, uw.subject_id FROM untouched_wrap uw
             ) candidate
             ORDER BY candidate.priority, candidate.wrap_rank, candidate.subject_id
             LIMIT $3
         )"
);

/// For items with no node: the in-flight count and the first pending items.
pub(in crate::items) async fn nodeless_candidates(
    tx: &mut Tx<'_>,
    campaign_id: CampaignId,
    header: &LeaseHeader,
    only_subjects: Option<&[Uuid]>,
    after: Option<Uuid>,
    scan_limit: u32,
) -> Result<NodeCandidates, DbError> {
    if let Some(selected) = only_subjects {
        let (in_flight, pending) = sqlx::query_as::<_, (i64, Vec<Uuid>)>(NODELESS_SELECTED)
            .bind(campaign_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(i64::from(scan_limit))
            .bind(ItemPhase::InFlight.as_str())
            .bind(header.effective_per_cluster)
            .bind(header.subject_kind.as_str())
            .bind(selected)
            .bind(header.canary)
            .bind(header.kind == CampaignKind::SandboxForceRestarts)
            .bind(UNSTARTED_PREFIX)
            .bind(STARTED_HOLD_PREFIX)
            .fetch_one((&mut *tx).into_sqlx())
            .await?;
        let last_scanned = pending.last().copied();
        return Ok((
            vec![(None, in_flight)],
            pending.into_iter().map(|id| (id, None)).collect(),
            last_scanned,
        ));
    }

    if header.canary {
        let is_force_restarts = header.kind == CampaignKind::SandboxForceRestarts;
        let (in_flight, mut pending) = if let Some(cursor) = after {
            let (in_flight, mut pending) =
                sqlx::query_as::<_, (i64, Vec<Uuid>)>(NODELESS_CANARY_AFTER)
                    .bind(campaign_id)
                    .bind(ItemPhase::Pending.as_str())
                    .bind(i64::from(scan_limit))
                    .bind(ItemPhase::InFlight.as_str())
                    .bind(header.effective_per_cluster)
                    .bind(is_force_restarts)
                    .bind(UNSTARTED_PREFIX)
                    .bind(cursor)
                    .bind(STARTED_HOLD_PREFIX)
                    .fetch_one((&mut *tx).into_sqlx())
                    .await?;
            pending.sort_unstable_by_key(|id| (*id <= cursor, *id));
            (in_flight, pending)
        } else {
            let (in_flight, mut pending) =
                sqlx::query_as::<_, (i64, Vec<Uuid>)>(NODELESS_CANARY_FIRST)
                    .bind(campaign_id)
                    .bind(ItemPhase::Pending.as_str())
                    .bind(i64::from(scan_limit))
                    .bind(ItemPhase::InFlight.as_str())
                    .bind(header.effective_per_cluster)
                    .bind(is_force_restarts)
                    .bind(UNSTARTED_PREFIX)
                    .bind(STARTED_HOLD_PREFIX)
                    .fetch_one((&mut *tx).into_sqlx())
                    .await?;
            pending.sort_unstable();
            (in_flight, pending)
        };
        pending.truncate(scan_limit as usize);
        let last_scanned = pending.last().copied();
        return Ok((
            vec![(None, in_flight)],
            pending.into_iter().map(|id| (id, None)).collect(),
            last_scanned,
        ));
    }

    let (in_flight, pending) = if let Some(cursor) = after {
        sqlx::query_as::<_, (i64, Vec<Uuid>)>(NODELESS_ROLLING_AFTER)
            .bind(campaign_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(i64::from(scan_limit))
            .bind(ItemPhase::InFlight.as_str())
            .bind(header.effective_per_cluster)
            .bind(cursor)
            .fetch_one((&mut *tx).into_sqlx())
            .await?
    } else {
        sqlx::query_as::<_, (i64, Vec<Uuid>)>(NODELESS_ROLLING_FIRST)
            .bind(campaign_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(i64::from(scan_limit))
            .bind(ItemPhase::InFlight.as_str())
            .bind(header.effective_per_cluster)
            .fetch_one((&mut *tx).into_sqlx())
            .await?
    };
    let last_scanned = pending.last().copied();
    Ok((
        vec![(None, in_flight)],
        pending.into_iter().map(|id| (id, None)).collect(),
        last_scanned,
    ))
}
