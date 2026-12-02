//! Nodeless candidate selection queries for [`super::lease_items`],
//! [`super::lease_items_after`], and [`super::lease_selected_items`].

use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use super::LeaseHeader;
use super::candidates::NodeCandidates;
use super::receipts::{STARTED_HOLD_PREFIX, UNSTARTED_PREFIX};
use crate::{CampaignId, CampaignKind, ItemPhase, SubjectKind};

/// Marks pending `template_release` items of a rolling `templates` campaign
/// directly `done` when their release is already in the target partition or
/// already has a usable twin (matching `release_of_hash_in_partition`) in the
/// target partition and its template is still `present`.
pub(crate) const FAST_COMPLETE_TWINNED_TEMPLATES: &str = sql!(
    "UPDATE runtime_upgrade_items i
     SET phase = $2,
         last_error = NULL
     FROM template_releases r
     JOIN templates t ON t.name = r.template_name
     WHERE i.campaign_id = $1
       AND i.subject_kind = $3
       AND i.phase = $4
       AND r.id = i.subject_id
       AND t.desired_state = 'present'
       AND (
           r.execution_metadata->>'environment' = $5
           OR ($6 AND r.execution_metadata->>'environment' IS NULL)
           OR EXISTS (
               SELECT 1
               FROM template_releases tw
               WHERE tw.template_name = r.template_name
                 AND tw.hash IN (
                     r.hash,
                     CASE WHEN r.hash ~ '^sha256:[0-9a-f]{64}$' THEN substr(r.hash, 8) ELSE r.hash END,
                     CASE WHEN r.hash ~ '^[0-9a-f]{64}$' THEN 'sha256:' || r.hash ELSE r.hash END)
                 AND (tw.execution_metadata->>'environment' = $5
                      OR ($6 AND tw.execution_metadata->>'environment' IS NULL))
                 AND (EXISTS (
                          SELECT 1
                          FROM template_release_storage_locations l
                          WHERE l.template_release_id = tw.id)
                      OR NOT EXISTS (
                          SELECT 1
                          FROM template_releases any_r
                          JOIN template_release_storage_locations al
                            ON al.template_release_id = any_r.id
                          WHERE any_r.template_name = tw.template_name
                            AND any_r.hash IN (
                                r.hash,
                                CASE WHEN r.hash ~ '^sha256:[0-9a-f]{64}$' THEN substr(r.hash, 8) ELSE r.hash END,
                                CASE WHEN r.hash ~ '^[0-9a-f]{64}$' THEN 'sha256:' || r.hash ELSE r.hash END)))))"
);

pub(crate) const TEMPLATES_ROLLING_FIRST: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4)
     SELECT (SELECT total FROM in_flight), ARRAY(
         SELECT c.subject_id FROM (
             SELECT i.subject_id,
                    COALESCE(
                        (SELECT MIN(o.created_at) FROM template_releases o
                         WHERE o.template_name = r.template_name
                           AND o.hash IN (replace(r.hash, 'sha256:', ''),
                                          'sha256:' || replace(r.hash, 'sha256:', ''))),
                        '-infinity'::timestamptz
                    ) AS vca,
                    COALESCE(r.created_at, '-infinity'::timestamptz) AS ca
             FROM runtime_upgrade_items i
             LEFT JOIN template_releases r ON r.id = i.subject_id
             WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.phase = $2
         ) c
         ORDER BY c.vca DESC, c.ca DESC, c.subject_id DESC
         LIMIT $3)"
);

pub(crate) const TEMPLATES_ROLLING_AFTER: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4),
     cursor_key AS MATERIALIZED (
         SELECT COALESCE(
                    (SELECT MIN(o.created_at) FROM template_releases o
                     WHERE o.template_name = r.template_name
                       AND o.hash IN (replace(r.hash, 'sha256:', ''),
                                      'sha256:' || replace(r.hash, 'sha256:', ''))),
                    '-infinity'::timestamptz
                ) AS vca,
                COALESCE(r.created_at, '-infinity'::timestamptz) AS ca
         FROM template_releases r
         WHERE r.id = $6
     ),
     ranked AS (
         SELECT i.subject_id,
                COALESCE(
                    (SELECT MIN(o.created_at) FROM template_releases o
                     WHERE o.template_name = r.template_name
                       AND o.hash IN (replace(r.hash, 'sha256:', ''),
                                      'sha256:' || replace(r.hash, 'sha256:', ''))),
                    '-infinity'::timestamptz
                ) AS vca,
                COALESCE(r.created_at, '-infinity'::timestamptz) AS ca
         FROM runtime_upgrade_items i
         LEFT JOIN template_releases r ON r.id = i.subject_id
         WHERE (SELECT total FROM in_flight) < $5 AND i.campaign_id = $1 AND i.phase = $2
     )
     SELECT (SELECT total FROM in_flight), ARRAY(
         SELECT r.subject_id
         FROM ranked r
         ORDER BY ((r.vca, r.ca, r.subject_id) >= (
                      COALESCE((SELECT vca FROM cursor_key), '-infinity'::timestamptz),
                      COALESCE((SELECT ca FROM cursor_key), '-infinity'::timestamptz),
                      $6)) ASC,
                  r.vca DESC,
                  r.ca DESC,
                  r.subject_id DESC
         LIMIT $3)"
);

pub(crate) const TEMPLATES_CANARY_FIRST: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4),
     has_started AS MATERIALIZED (
         SELECT EXISTS (
             SELECT 1
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight) < $5
               AND i.campaign_id = $1
               AND i.phase = $2
               AND i.last_error IS NOT NULL
               AND NOT starts_with(i.last_error, $6)
               AND (i.attempts > 0 OR starts_with(i.last_error, $7))
         ) AS yes
     )
     SELECT (SELECT total FROM in_flight), ARRAY(
         SELECT c.subject_id FROM (
             SELECT i.subject_id,
                    COALESCE(
                        (SELECT MIN(o.created_at) FROM template_releases o
                         WHERE o.template_name = r.template_name
                           AND o.hash IN (replace(r.hash, 'sha256:', ''),
                                          'sha256:' || replace(r.hash, 'sha256:', ''))),
                        '-infinity'::timestamptz
                    ) AS vca,
                    COALESCE(r.created_at, '-infinity'::timestamptz) AS ca
             FROM runtime_upgrade_items i
             LEFT JOIN template_releases r ON r.id = i.subject_id
             WHERE (SELECT total FROM in_flight) < $5
               AND i.campaign_id = $1
               AND i.phase = $2
               AND (NOT (SELECT yes FROM has_started)
                    OR (i.last_error IS NOT NULL
                        AND NOT starts_with(i.last_error, $6)
                        AND (i.attempts > 0 OR starts_with(i.last_error, $7))))
         ) c
         ORDER BY c.vca DESC, c.ca DESC, c.subject_id DESC
         LIMIT $3)"
);

pub(crate) const TEMPLATES_CANARY_AFTER: &str = sql!(
    "WITH in_flight AS (SELECT count(*) AS total FROM runtime_upgrade_items WHERE campaign_id = $1 AND phase = $4),
     has_started AS MATERIALIZED (
         SELECT EXISTS (
             SELECT 1
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight) < $5
               AND i.campaign_id = $1
               AND i.phase = $2
               AND i.last_error IS NOT NULL
               AND NOT starts_with(i.last_error, $6)
               AND (i.attempts > 0 OR starts_with(i.last_error, $8))
         ) AS yes
     ),
     cursor_key AS MATERIALIZED (
         SELECT COALESCE(
                    (SELECT MIN(o.created_at) FROM template_releases o
                     WHERE o.template_name = r.template_name
                       AND o.hash IN (replace(r.hash, 'sha256:', ''),
                                      'sha256:' || replace(r.hash, 'sha256:', ''))),
                    '-infinity'::timestamptz
                ) AS vca,
                COALESCE(r.created_at, '-infinity'::timestamptz) AS ca
         FROM template_releases r
         WHERE r.id = $7
     )
     SELECT (SELECT total FROM in_flight), ARRAY(
         SELECT c.subject_id FROM (
             SELECT i.subject_id,
                    COALESCE(
                        (SELECT MIN(o.created_at) FROM template_releases o
                         WHERE o.template_name = r.template_name
                           AND o.hash IN (replace(r.hash, 'sha256:', ''),
                                          'sha256:' || replace(r.hash, 'sha256:', ''))),
                        '-infinity'::timestamptz
                    ) AS vca,
                    COALESCE(r.created_at, '-infinity'::timestamptz) AS ca
             FROM runtime_upgrade_items i
             LEFT JOIN template_releases r ON r.id = i.subject_id
             WHERE (SELECT total FROM in_flight) < $5
               AND i.campaign_id = $1
               AND i.phase = $2
               AND (NOT (SELECT yes FROM has_started)
                    OR (i.last_error IS NOT NULL
                        AND NOT starts_with(i.last_error, $6)
                        AND (i.attempts > 0 OR starts_with(i.last_error, $8))))
         ) c
         ORDER BY ((c.vca, c.ca, c.subject_id) >= (
                      COALESCE((SELECT vca FROM cursor_key), '-infinity'::timestamptz),
                      COALESCE((SELECT ca FROM cursor_key), '-infinity'::timestamptz),
                      $7)) ASC,
                  c.vca DESC,
                  c.ca DESC,
                  c.subject_id DESC
         LIMIT $3)"
);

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

pub(super) async fn fast_complete_twinned_in_tx(
    tx: &mut Tx<'_>,
    id: CampaignId,
    to_environment_ref: &str,
    to_includes_unbound: bool,
) -> Result<u64, DbError> {
    Ok(sqlx::query(FAST_COMPLETE_TWINNED_TEMPLATES)
        .bind(id)
        .bind(ItemPhase::Done.as_str())
        .bind(SubjectKind::TemplateRelease.as_str())
        .bind(ItemPhase::Pending.as_str())
        .bind(to_environment_ref)
        .bind(to_includes_unbound)
        .execute(tx.into_sqlx())
        .await?
        .rows_affected())
}

pub(super) async fn nodeless_candidates(
    tx: &mut Tx<'_>,
    id: CampaignId,
    h: &LeaseHeader,
    sel: Option<&[Uuid]>,
    after: Option<Uuid>,
    lim: u32,
) -> Result<NodeCandidates, DbError> {
    let is_templates = h.kind == CampaignKind::Templates;
    if is_templates && !h.canary && sel.is_none() && h.effective_per_cluster > 0 {
        let (in_flight, failed) = sqlx::query_as::<_, (i64, i64)>(sql!(
            "SELECT count(*) FILTER (WHERE phase = $2),
                    count(*) FILTER (WHERE phase = $3)
             FROM runtime_upgrade_items
             WHERE campaign_id = $1
               AND phase = ANY(ARRAY[$2, $3])"
        ))
        .bind(id)
        .bind(ItemPhase::InFlight.as_str())
        .bind(ItemPhase::Failed.as_str())
        .fetch_one((&mut *tx).into_sqlx())
        .await?;
        if in_flight < h.effective_per_cluster
            && u64::try_from(failed).unwrap_or(0) < h.failure_budget
        {
            let _ = fast_complete_twinned_in_tx(tx, id, &h.to_environment_ref, false).await?;
        }
    }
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
        match (is_templates, after) {
            (true, Some(cur)) => head(TEMPLATES_CANARY_AFTER)
                .bind(UNSTARTED_PREFIX)
                .bind(cur),
            (true, None) => head(TEMPLATES_CANARY_FIRST).bind(UNSTARTED_PREFIX),
            (false, Some(cur)) => head(NODELESS_CANARY_AFTER).bind(UNSTARTED_PREFIX).bind(cur),
            (false, None) => head(NODELESS_CANARY_FIRST).bind(UNSTARTED_PREFIX),
        }
        .bind(STARTED_HOLD_PREFIX)
    } else {
        match (is_templates, after) {
            (true, Some(cur)) => head(TEMPLATES_ROLLING_AFTER).bind(cur),
            (true, None) => head(TEMPLATES_ROLLING_FIRST),
            (false, Some(cur)) => head(NODELESS_ROLLING_AFTER).bind(cur),
            (false, None) => head(NODELESS_ROLLING_FIRST),
        }
    };
    let (inf, p) = q.fetch_one((&mut *tx).into_sqlx()).await?;
    Ok(pack(inf, p, lim))
}
