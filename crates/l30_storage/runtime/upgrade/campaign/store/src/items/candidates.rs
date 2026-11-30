//! Candidate selection queries for [`super::lease_items`],
//! [`super::lease_items_after`], and [`super::lease_selected_items`].
//!
//! [`super::lease_items_after`] always supplies `Some(cursor)` (initializing
//! `None` to `Uuid::nil()`), so ring-cursor callers always run the bounded
//! `*_AFTER` queries, which examine at most `scan_limit` subjects per call and
//! advance `after` even when zero items qualify. The `*_FIRST` queries serve
//! cursorless [`super::lease_items`], whose contract counts `scan_limit` over
//! leasable items because callers carry no cursor to advance past gated rows.
//!
//! Kept in dedicated submodules so rolling-phase hot-path statements remain
//! syntactically whole and directly inspectable by `crate::plan_tests`.

mod nodeless;

use std::collections::HashMap;
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_teardown::observed_states::publish_carries_execution;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

pub(super) use self::nodeless::nodeless_candidates;
#[cfg(test)]
pub(crate) use self::nodeless::{
    NODELESS_CANARY_AFTER, NODELESS_CANARY_FIRST, NODELESS_ROLLING_AFTER, NODELESS_ROLLING_FIRST,
};
use super::{
    LeaseHeader, STARTED_HOLD_PREFIX, TARGET_START_FAILED_CLEANUP_PREFIX,
    TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX, TARGET_START_SETTLED, TARGET_START_SETTLED_PREFIX,
    TARGET_STARTING, TARGET_STARTING_PREFIX, UNSTARTED_PREFIX,
};
use crate::{CampaignId, CampaignKind, ItemPhase, SubjectKind};

/// In-flight counts by node, the pending items to consider with their nodes,
/// and the last pending `subject_id` scanned in ring order (if any).
pub(super) type NodeCandidates = (
    Vec<(Option<NodeId>, i64)>,
    Vec<(Uuid, Option<NodeId>)>,
    Option<Uuid>,
);

pub(crate) static NODE_BOUND_ROLLING_FIRST: LazyLock<String> = LazyLock::new(|| {
    let evidence = pplx_space_node_status_store::environment_evidence("nss");
    let published_row = publish_carries_execution("o_row");
    let published = publish_carries_execution("o");
    sql!(format!(
        "WITH RECURSIVE in_flight AS (
             SELECT o.node_id, count(*) AS items
             FROM runtime_upgrade_items i
             LEFT JOIN LATERAL (
                 SELECT o_row.node_id
                 FROM sandbox_observed_states o_row
                 WHERE NOT (
                     $6 AND (
                         COALESCE(
                             i.last_error = $7
                             OR starts_with(i.last_error, $8)
                             OR starts_with(i.last_error, $13)
                             OR starts_with(i.last_error, $14),
                             FALSE
                         )
                         OR CASE
                             WHEN COALESCE(i.last_error = $9 OR starts_with(i.last_error, $10), FALSE)
                             THEN EXISTS (
                                 SELECT 1
                                 FROM sandboxes s_ro
                                 WHERE s_ro.id = i.subject_id
                                   AND (
                                       s_ro.lifecycle = ANY($15)
                                       OR (
                                           s_ro.lifecycle = ANY($12)
                                           AND {published_row}
                                           AND o_row.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $11
                                       )
                                   )
                             )
                             ELSE FALSE
                         END
                     )
                 )
                   AND o_row.sandbox_id = i.subject_id
                 LIMIT 1
             ) o ON TRUE
             WHERE i.campaign_id = $1
               AND i.phase = $4
             GROUP BY o.node_id
         ),
         in_flight_cluster AS (
             SELECT COALESCE(sum(items), 0)::bigint AS total
             FROM in_flight
         ),
         pages AS (
             SELECT
                 1 AS page_no,
                 step.ready_ids,
                 step.ready_nodes,
                 cardinality(step.ready_ids)::bigint AS total_ready,
                 step.scanned,
                 step.max_id
             FROM LATERAL (
                 SELECT
                     COALESCE(
                         array_agg(w.subject_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_ids,
                     COALESCE(
                         array_agg(obs.node_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_nodes,
                     count(*)::bigint AS scanned,
                     (array_agg(w.subject_id ORDER BY w.subject_id DESC))[1] AS max_id
                 FROM (
                     SELECT i.subject_id, i.last_error
                     FROM runtime_upgrade_items i
                     WHERE (SELECT total FROM in_flight_cluster) < $5
                       AND i.campaign_id = $1
                       AND i.phase = $2
                     ORDER BY i.subject_id
                     LIMIT $3
                     OFFSET 0
                 ) w
                 LEFT JOIN LATERAL (
                     SELECT
                         o.node_id,
                         (nss.reachable IS TRUE AND {evidence}) AS node_ready
                     FROM sandbox_observed_states o
                     LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                     WHERE NOT (
                         $6 AND (
                             COALESCE(
                                 w.last_error = $7
                                 OR starts_with(w.last_error, $8)
                                 OR starts_with(w.last_error, $13)
                                 OR starts_with(w.last_error, $14),
                                 FALSE
                             )
                             OR CASE
                                 WHEN COALESCE(w.last_error = $9 OR starts_with(w.last_error, $10), FALSE)
                                 THEN EXISTS (
                                     SELECT 1
                                     FROM sandboxes s_ro
                                     WHERE s_ro.id = w.subject_id
                                       AND (
                                           s_ro.lifecycle = ANY($15)
                                           OR (
                                               s_ro.lifecycle = ANY($12)
                                               AND {published}
                                               AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $11
                                           )
                                       )
                                 )
                                 ELSE FALSE
                             END
                         )
                     )
                       AND o.sandbox_id = w.subject_id
                     LIMIT 1
                 ) obs ON TRUE
             ) step
             UNION ALL
             SELECT
                 prev.page_no + 1,
                 step.ready_ids,
                 step.ready_nodes,
                 prev.total_ready + cardinality(step.ready_ids)::bigint,
                 step.scanned,
                 step.max_id
             FROM pages prev
             CROSS JOIN LATERAL (
                 SELECT
                     COALESCE(
                         array_agg(w.subject_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_ids,
                     COALESCE(
                         array_agg(obs.node_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_nodes,
                     count(*)::bigint AS scanned,
                     (array_agg(w.subject_id ORDER BY w.subject_id DESC))[1] AS max_id
                 FROM (
                     SELECT i.subject_id, i.last_error
                     FROM runtime_upgrade_items i
                     WHERE i.campaign_id = $1
                       AND i.phase = $2
                       AND i.subject_id > prev.max_id
                     ORDER BY i.subject_id
                     LIMIT $3
                     OFFSET 0
                 ) w
                 LEFT JOIN LATERAL (
                     SELECT
                         o.node_id,
                         (nss.reachable IS TRUE AND {evidence}) AS node_ready
                     FROM sandbox_observed_states o
                     LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                     WHERE NOT (
                         $6 AND (
                             COALESCE(
                                 w.last_error = $7
                                 OR starts_with(w.last_error, $8)
                                 OR starts_with(w.last_error, $13)
                                 OR starts_with(w.last_error, $14),
                                 FALSE
                             )
                             OR CASE
                                 WHEN COALESCE(w.last_error = $9 OR starts_with(w.last_error, $10), FALSE)
                                 THEN EXISTS (
                                     SELECT 1
                                     FROM sandboxes s_ro
                                     WHERE s_ro.id = w.subject_id
                                       AND (
                                           s_ro.lifecycle = ANY($15)
                                           OR (
                                               s_ro.lifecycle = ANY($12)
                                               AND {published}
                                               AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $11
                                           )
                                       )
                                 )
                                 ELSE FALSE
                             END
                         )
                     )
                       AND o.sandbox_id = w.subject_id
                     LIMIT 1
                 ) obs ON TRUE
             ) step
             WHERE prev.total_ready < $3
               AND prev.scanned = $3
               AND prev.max_id IS NOT NULL
         ),
         pending AS (
             SELECT u.subject_id, u.node_id
             FROM pages p
             CROSS JOIN LATERAL unnest(p.ready_ids, p.ready_nodes) WITH ORDINALITY AS u(subject_id, node_id, ord)
             LIMIT $3
         )
         SELECT node_id, items, NULL::uuid AS subject_id FROM in_flight
         UNION ALL
         SELECT node_id, NULL::bigint, subject_id FROM pending",
    ))
});

pub(crate) static NODE_BOUND_ROLLING_AFTER: LazyLock<String> = LazyLock::new(|| {
    let evidence = pplx_space_node_status_store::environment_evidence("nss");
    let published_row = publish_carries_execution("o_row");
    let published = publish_carries_execution("o");
    sql!(format!(
        "WITH in_flight AS (
             SELECT o.node_id, count(*) AS items
             FROM runtime_upgrade_items i
             LEFT JOIN LATERAL (
                 SELECT o_row.node_id
                 FROM sandbox_observed_states o_row
                 WHERE NOT (
                     $7 AND (
                         COALESCE(
                             i.last_error = $8
                             OR starts_with(i.last_error, $9)
                             OR starts_with(i.last_error, $14)
                             OR starts_with(i.last_error, $15),
                             FALSE
                         )
                         OR CASE
                             WHEN COALESCE(i.last_error = $10 OR starts_with(i.last_error, $11), FALSE)
                             THEN EXISTS (
                                 SELECT 1
                                 FROM sandboxes s_ro
                                 WHERE s_ro.id = i.subject_id
                                   AND (
                                       s_ro.lifecycle = ANY($16)
                                       OR (
                                           s_ro.lifecycle = ANY($13)
                                           AND {published_row}
                                           AND o_row.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $12
                                       )
                                   )
                             )
                             ELSE FALSE
                         END
                     )
                 )
                   AND o_row.sandbox_id = i.subject_id
                 LIMIT 1
             ) o ON TRUE
             WHERE i.campaign_id = $1
               AND i.phase = $4
             GROUP BY o.node_id
         ),
         in_flight_cluster AS (
             SELECT COALESCE(sum(items), 0)::bigint AS total
             FROM in_flight
         ),
         forward_window AS MATERIALIZED (
             SELECT i.subject_id, i.last_error
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight_cluster) < $5
               AND i.campaign_id = $1
               AND i.phase = $2
               AND i.subject_id > $6
             ORDER BY i.subject_id
             LIMIT $3
         ),
         forward_stats AS MATERIALIZED (
             SELECT count(*)::bigint AS scanned
             FROM forward_window
         ),
         wrap_window AS MATERIALIZED (
             SELECT i.subject_id, i.last_error
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight_cluster) < $5
               AND (SELECT scanned FROM forward_stats) < $3
               AND i.campaign_id = $1
               AND i.phase = $2
               AND i.subject_id <= $6
             ORDER BY i.subject_id
             LIMIT GREATEST($3 - (SELECT scanned FROM forward_stats), 0)
         ),
         examined_window AS MATERIALIZED (
             SELECT 0 AS wrap_rank, fw.subject_id, fw.last_error FROM forward_window fw
             UNION ALL
             SELECT 1 AS wrap_rank, ww.subject_id, ww.last_error FROM wrap_window ww
         ),
         pending AS (
             SELECT w.subject_id, obs.node_id
             FROM examined_window w
             LEFT JOIN LATERAL (
                 SELECT
                     o.node_id,
                     (nss.reachable IS TRUE AND {evidence}) AS node_ready
                 FROM sandbox_observed_states o
                 LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                 WHERE NOT (
                     $7 AND (
                         COALESCE(
                             w.last_error = $8
                             OR starts_with(w.last_error, $9)
                             OR starts_with(w.last_error, $14)
                             OR starts_with(w.last_error, $15),
                             FALSE
                         )
                         OR CASE
                             WHEN COALESCE(w.last_error = $10 OR starts_with(w.last_error, $11), FALSE)
                             THEN EXISTS (
                                 SELECT 1
                                 FROM sandboxes s_ro
                                 WHERE s_ro.id = w.subject_id
                                   AND (
                                       s_ro.lifecycle = ANY($16)
                                       OR (
                                           s_ro.lifecycle = ANY($13)
                                           AND {published}
                                           AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $12
                                       )
                                   )
                             )
                             ELSE FALSE
                         END
                     )
                 )
                   AND o.sandbox_id = w.subject_id
                 LIMIT 1
             ) obs ON TRUE
             WHERE obs.node_id IS NULL OR obs.node_ready
             ORDER BY w.wrap_rank, w.subject_id
             LIMIT $3
         ),
         cursor_advance AS (
             SELECT CASE
                 WHEN ew.wrap_rank = 1 THEN ew.subject_id
                 WHEN (SELECT scanned FROM forward_stats) < $3
                 THEN '00000000-0000-0000-0000-000000000000'::uuid
                 ELSE ew.subject_id
             END AS next_cursor
             FROM examined_window ew
             ORDER BY ew.wrap_rank DESC, ew.subject_id DESC
             LIMIT 1
         )
         SELECT 0::int2 AS row_kind, node_id, items, NULL::uuid AS subject_id FROM in_flight
         UNION ALL
         SELECT 1::int2 AS row_kind, node_id, NULL::bigint, subject_id FROM pending
         UNION ALL
         SELECT 2::int2 AS row_kind, NULL::uuid, NULL::bigint, next_cursor FROM cursor_advance",
    ))
});

static NODE_BOUND_SELECTED: LazyLock<String> = LazyLock::new(|| {
    let evidence = pplx_space_node_status_store::environment_evidence("nss");
    let published = publish_carries_execution("o");
    sql!(format!(
        "WITH in_flight AS (
             SELECT CASE
                        WHEN $9 AND (
                            COALESCE(
                                i.last_error = $12
                                OR starts_with(i.last_error, $13)
                                OR starts_with(i.last_error, $18)
                                OR starts_with(i.last_error, $19),
                                FALSE
                            )
                            OR CASE
                                WHEN COALESCE(i.last_error = $14 OR starts_with(i.last_error, $15), FALSE)
                                THEN EXISTS (
                                    SELECT 1
                                    FROM sandboxes s_ro
                                    WHERE s_ro.id = i.subject_id
                                      AND (
                                          s_ro.lifecycle = ANY($20)
                                          OR (
                                              s_ro.lifecycle = ANY($17)
                                              AND o.sandbox_id IS NOT NULL
                                              AND {published}
                                              AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $16
                                          )
                                      )
                                )
                                ELSE FALSE
                            END
                        )
                        THEN NULL::uuid
                        ELSE o.node_id
                    END AS node_id,
                    count(*) AS items
             FROM runtime_upgrade_items i
             LEFT JOIN sandbox_observed_states o ON o.sandbox_id = i.subject_id
             WHERE i.campaign_id = $1
               AND i.phase = $4
             GROUP BY 1
         ),
         in_flight_cluster AS (
             SELECT COALESCE(sum(items), 0)::bigint AS total
             FROM in_flight
         ),
         pending AS (
             SELECT i.subject_id,
                    CASE
                        WHEN $9 AND (
                            COALESCE(
                                i.last_error = $12
                                OR starts_with(i.last_error, $13)
                                OR starts_with(i.last_error, $18)
                                OR starts_with(i.last_error, $19),
                                FALSE
                            )
                            OR CASE
                                WHEN COALESCE(i.last_error = $14 OR starts_with(i.last_error, $15), FALSE)
                                THEN EXISTS (
                                    SELECT 1
                                    FROM sandboxes s_ro
                                    WHERE s_ro.id = i.subject_id
                                      AND (
                                          s_ro.lifecycle = ANY($20)
                                          OR (
                                              s_ro.lifecycle = ANY($17)
                                              AND o.sandbox_id IS NOT NULL
                                              AND {published}
                                              AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $16
                                          )
                                      )
                                )
                                ELSE FALSE
                            END
                        )
                        THEN NULL::uuid
                        ELSE o.node_id
                    END AS node_id,
                    CASE
                        WHEN $8
                         AND i.last_error IS NOT NULL
                         AND (
                             CASE
                                 WHEN $9
                                 THEN NOT starts_with(i.last_error, $10)
                                 ELSE NOT starts_with(i.last_error, $10)
                                      AND (i.attempts > 0 OR starts_with(i.last_error, $11))
                             END
                         )
                        THEN 0
                        ELSE 1
                    END AS priority
             FROM runtime_upgrade_items i
             LEFT JOIN sandbox_observed_states o ON o.sandbox_id = i.subject_id
             LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
             WHERE (SELECT total FROM in_flight_cluster) < $5
               AND i.campaign_id = $1
               AND i.subject_kind = $6
               AND i.phase = $2
               AND i.subject_id = ANY($7)
               AND (
                   (
                       $9 AND (
                           COALESCE(
                               i.last_error = $12
                               OR starts_with(i.last_error, $13)
                               OR starts_with(i.last_error, $18)
                               OR starts_with(i.last_error, $19),
                               FALSE
                           )
                           OR CASE
                               WHEN COALESCE(i.last_error = $14 OR starts_with(i.last_error, $15), FALSE)
                               THEN EXISTS (
                                   SELECT 1
                                   FROM sandboxes s_ro
                                   WHERE s_ro.id = i.subject_id
                                     AND (
                                         s_ro.lifecycle = ANY($20)
                                         OR (
                                             s_ro.lifecycle = ANY($17)
                                             AND o.sandbox_id IS NOT NULL
                                             AND {published}
                                             AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $16
                                         )
                                     )
                               )
                               ELSE FALSE
                           END
                       )
                   )
                   OR o.node_id IS NULL
                   OR (nss.reachable IS TRUE AND {evidence})
               )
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
             ORDER BY priority, array_position($7, i.subject_id), i.subject_id
             LIMIT $3
         )
         SELECT node_id, items, NULL::uuid AS subject_id, NULL::int4 AS priority FROM in_flight
         UNION ALL
         SELECT node_id, NULL::bigint, subject_id, priority FROM pending",
    ))
});

pub(crate) static NODE_BOUND_CANARY_FIRST: LazyLock<String> = LazyLock::new(|| {
    let evidence = pplx_space_node_status_store::environment_evidence("nss");
    let published_row = publish_carries_execution("o_row");
    let published = publish_carries_execution("o");
    sql!(format!(
        "WITH RECURSIVE in_flight AS (
             SELECT o.node_id, count(*) AS items
             FROM runtime_upgrade_items i
             LEFT JOIN LATERAL (
                 SELECT o_row.node_id
                 FROM sandbox_observed_states o_row
                 WHERE NOT (
                     $6 AND (
                         COALESCE(
                             i.last_error = $9
                             OR starts_with(i.last_error, $10)
                             OR starts_with(i.last_error, $15)
                             OR starts_with(i.last_error, $16),
                             FALSE
                         )
                         OR CASE
                             WHEN COALESCE(i.last_error = $11 OR starts_with(i.last_error, $12), FALSE)
                             THEN EXISTS (
                                 SELECT 1
                                 FROM sandboxes s_ro
                                 WHERE s_ro.id = i.subject_id
                                   AND (
                                       s_ro.lifecycle = ANY($17)
                                       OR (
                                           s_ro.lifecycle = ANY($14)
                                           AND {published_row}
                                           AND o_row.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $13
                                       )
                                   )
                             )
                             ELSE FALSE
                         END
                     )
                 )
                   AND o_row.sandbox_id = i.subject_id
                 LIMIT 1
             ) o ON TRUE
             WHERE i.campaign_id = $1
               AND i.phase = $4
             GROUP BY o.node_id
         ),
         in_flight_cluster AS (
             SELECT COALESCE(sum(items), 0)::bigint AS total
             FROM in_flight
         ),
         started_pending AS MATERIALIZED (
             SELECT i.subject_id, i.last_error
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight_cluster) < $5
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
         ),
         has_started AS MATERIALIZED (
             SELECT EXISTS (SELECT 1 FROM started_pending) AS yes
         ),
         ready_started AS (
             SELECT sp.subject_id, obs.node_id, 0::int4 AS priority
             FROM started_pending sp
             LEFT JOIN LATERAL (
                 SELECT
                     o.node_id,
                     (nss.reachable IS TRUE AND {evidence}) AS node_ready
                 FROM sandbox_observed_states o
                 LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                 WHERE NOT (
                     $6 AND (
                         COALESCE(
                             sp.last_error = $9
                             OR starts_with(sp.last_error, $10)
                             OR starts_with(sp.last_error, $15)
                             OR starts_with(sp.last_error, $16),
                             FALSE
                         )
                         OR CASE
                             WHEN COALESCE(sp.last_error = $11 OR starts_with(sp.last_error, $12), FALSE)
                             THEN EXISTS (
                                 SELECT 1
                                 FROM sandboxes s_ro
                                 WHERE s_ro.id = sp.subject_id
                                   AND (
                                       s_ro.lifecycle = ANY($17)
                                       OR (
                                           s_ro.lifecycle = ANY($14)
                                           AND {published}
                                           AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $13
                                       )
                                   )
                             )
                             ELSE FALSE
                         END
                     )
                 )
                   AND o.sandbox_id = sp.subject_id
                 LIMIT 1
             ) obs ON TRUE
             WHERE obs.node_id IS NULL OR obs.node_ready
             ORDER BY sp.subject_id
             LIMIT $3
         ),
         untouched_pages AS (
             SELECT
                 1 AS page_no,
                 step.ready_ids,
                 step.ready_nodes,
                 cardinality(step.ready_ids)::bigint AS total_ready,
                 step.scanned,
                 step.max_id
             FROM LATERAL (
                 SELECT
                     COALESCE(
                         array_agg(w.subject_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_ids,
                     COALESCE(
                         array_agg(obs.node_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_nodes,
                     count(*)::bigint AS scanned,
                     (array_agg(w.subject_id ORDER BY w.subject_id DESC))[1] AS max_id
                 FROM (
                     SELECT i.subject_id, i.last_error
                     FROM runtime_upgrade_items i
                     WHERE NOT (SELECT yes FROM has_started)
                       AND (SELECT total FROM in_flight_cluster) < $5
                       AND i.campaign_id = $1
                       AND i.phase = $2
                     ORDER BY i.subject_id
                     LIMIT $3
                     OFFSET 0
                 ) w
                 LEFT JOIN LATERAL (
                     SELECT
                         o.node_id,
                         (nss.reachable IS TRUE AND {evidence}) AS node_ready
                     FROM sandbox_observed_states o
                     LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                     WHERE NOT (
                         $6 AND COALESCE(
                             w.last_error = $9
                             OR starts_with(w.last_error, $10)
                             OR starts_with(w.last_error, $15)
                             OR starts_with(w.last_error, $16),
                             FALSE
                         )
                     )
                       AND o.sandbox_id = w.subject_id
                     LIMIT 1
                 ) obs ON TRUE
             ) step
             UNION ALL
             SELECT
                 prev.page_no + 1,
                 step.ready_ids,
                 step.ready_nodes,
                 prev.total_ready + cardinality(step.ready_ids)::bigint,
                 step.scanned,
                 step.max_id
             FROM untouched_pages prev
             CROSS JOIN LATERAL (
                 SELECT
                     COALESCE(
                         array_agg(w.subject_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_ids,
                     COALESCE(
                         array_agg(obs.node_id ORDER BY w.subject_id)
                             FILTER (WHERE obs.node_id IS NULL OR obs.node_ready),
                         ARRAY[]::uuid[]
                     ) AS ready_nodes,
                     count(*)::bigint AS scanned,
                     (array_agg(w.subject_id ORDER BY w.subject_id DESC))[1] AS max_id
                 FROM (
                     SELECT i.subject_id, i.last_error
                     FROM runtime_upgrade_items i
                     WHERE i.campaign_id = $1
                       AND i.phase = $2
                       AND i.subject_id > prev.max_id
                     ORDER BY i.subject_id
                     LIMIT $3
                     OFFSET 0
                 ) w
                 LEFT JOIN LATERAL (
                     SELECT
                         o.node_id,
                         (nss.reachable IS TRUE AND {evidence}) AS node_ready
                     FROM sandbox_observed_states o
                     LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                     WHERE NOT (
                         $6 AND COALESCE(
                             w.last_error = $9
                             OR starts_with(w.last_error, $10)
                             OR starts_with(w.last_error, $15)
                             OR starts_with(w.last_error, $16),
                             FALSE
                         )
                     )
                       AND o.sandbox_id = w.subject_id
                     LIMIT 1
                 ) obs ON TRUE
             ) step
             WHERE prev.total_ready < $3
               AND prev.scanned = $3
               AND prev.max_id IS NOT NULL
         ),
         ready_untouched AS (
             SELECT u.subject_id, u.node_id, 1::int4 AS priority
             FROM untouched_pages p
             CROSS JOIN LATERAL unnest(p.ready_ids, p.ready_nodes) WITH ORDINALITY AS u(subject_id, node_id, ord)
             LIMIT $3
         )
         SELECT 0::int2 AS row_kind, node_id, items, NULL::uuid AS subject_id, NULL::int4 AS priority FROM in_flight
         UNION ALL
         SELECT 1::int2 AS row_kind, node_id, NULL::bigint, subject_id, priority FROM ready_started
         UNION ALL
         SELECT 1::int2 AS row_kind, node_id, NULL::bigint, subject_id, priority FROM ready_untouched",
    ))
});

pub(crate) static NODE_BOUND_CANARY_AFTER: LazyLock<String> = LazyLock::new(|| {
    let evidence = pplx_space_node_status_store::environment_evidence("nss");
    let published_row = publish_carries_execution("o_row");
    let published = publish_carries_execution("o");
    sql!(format!(
        "WITH in_flight AS (
             SELECT o.node_id, count(*) AS items
             FROM runtime_upgrade_items i
             LEFT JOIN LATERAL (
                 SELECT o_row.node_id
                 FROM sandbox_observed_states o_row
                 WHERE NOT (
                     $6 AND (
                         COALESCE(
                             i.last_error = $10
                             OR starts_with(i.last_error, $11)
                             OR starts_with(i.last_error, $16)
                             OR starts_with(i.last_error, $17),
                             FALSE
                         )
                         OR CASE
                             WHEN COALESCE(i.last_error = $12 OR starts_with(i.last_error, $13), FALSE)
                             THEN EXISTS (
                                 SELECT 1
                                 FROM sandboxes s_ro
                                 WHERE s_ro.id = i.subject_id
                                   AND (
                                       s_ro.lifecycle = ANY($18)
                                       OR (
                                           s_ro.lifecycle = ANY($15)
                                           AND {published_row}
                                           AND o_row.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $14
                                       )
                                   )
                             )
                             ELSE FALSE
                         END
                     )
                 )
                   AND o_row.sandbox_id = i.subject_id
                 LIMIT 1
             ) o ON TRUE
             WHERE i.campaign_id = $1
               AND i.phase = $4
             GROUP BY o.node_id
         ),
         in_flight_cluster AS (
             SELECT COALESCE(sum(items), 0)::bigint AS total
             FROM in_flight
         ),
         started_forward AS MATERIALIZED (
             SELECT i.subject_id, i.last_error
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight_cluster) < $5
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
         ),
         started_wrap AS MATERIALIZED (
             SELECT i.subject_id, i.last_error
             FROM runtime_upgrade_items i
             WHERE (SELECT total FROM in_flight_cluster) < $5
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
         ),
         started_window AS MATERIALIZED (
             SELECT 0::int4 AS wrap_rank, sf.subject_id, sf.last_error FROM started_forward sf
             UNION ALL
             SELECT 1::int4 AS wrap_rank, sw.subject_id, sw.last_error FROM started_wrap sw
         ),
         has_started AS MATERIALIZED (
             SELECT EXISTS (SELECT 1 FROM started_window) AS yes
         ),
         ready_started AS (
             SELECT sw.subject_id, obs.node_id, 0::int4 AS priority
             FROM started_window sw
             LEFT JOIN LATERAL (
                 SELECT
                     o.node_id,
                     (nss.reachable IS TRUE AND {evidence}) AS node_ready
                 FROM sandbox_observed_states o
                 LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                 WHERE NOT (
                     $6 AND (
                         COALESCE(
                             sw.last_error = $10
                             OR starts_with(sw.last_error, $11)
                             OR starts_with(sw.last_error, $16)
                             OR starts_with(sw.last_error, $17),
                             FALSE
                         )
                         OR CASE
                             WHEN COALESCE(sw.last_error = $12 OR starts_with(sw.last_error, $13), FALSE)
                             THEN EXISTS (
                                 SELECT 1
                                 FROM sandboxes s_ro
                                 WHERE s_ro.id = sw.subject_id
                                   AND (
                                       s_ro.lifecycle = ANY($18)
                                       OR (
                                           s_ro.lifecycle = ANY($15)
                                           AND {published}
                                           AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $14
                                       )
                                   )
                             )
                             ELSE FALSE
                         END
                     )
                 )
                   AND o.sandbox_id = sw.subject_id
                 LIMIT 1
             ) obs ON TRUE
             WHERE obs.node_id IS NULL OR obs.node_ready
             ORDER BY sw.wrap_rank, sw.subject_id
             LIMIT $3
         ),
         untouched_forward AS MATERIALIZED (
             SELECT i.subject_id, i.last_error
             FROM runtime_upgrade_items i
             WHERE NOT (SELECT yes FROM has_started)
               AND (SELECT total FROM in_flight_cluster) < $5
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
             SELECT i.subject_id, i.last_error
             FROM runtime_upgrade_items i
             WHERE NOT (SELECT yes FROM has_started)
               AND (SELECT total FROM in_flight_cluster) < $5
               AND (SELECT scanned FROM untouched_forward_stats) < $3
               AND i.campaign_id = $1
               AND i.phase = $2
               AND i.subject_id <= $8
             ORDER BY i.subject_id
             LIMIT GREATEST($3 - (SELECT scanned FROM untouched_forward_stats), 0)
         ),
         untouched_window AS MATERIALIZED (
             SELECT 0::int4 AS wrap_rank, uf.subject_id, uf.last_error FROM untouched_forward uf
             UNION ALL
             SELECT 1::int4 AS wrap_rank, uw.subject_id, uw.last_error FROM untouched_wrap uw
         ),
         ready_untouched AS (
             SELECT uw.subject_id, obs.node_id, 1::int4 AS priority
             FROM untouched_window uw
             LEFT JOIN LATERAL (
                 SELECT
                     o.node_id,
                     (nss.reachable IS TRUE AND {evidence}) AS node_ready
                 FROM sandbox_observed_states o
                 LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
                 WHERE NOT (
                     $6 AND COALESCE(
                         uw.last_error = $10
                         OR starts_with(uw.last_error, $11)
                         OR starts_with(uw.last_error, $16)
                         OR starts_with(uw.last_error, $17),
                         FALSE
                     )
                 )
                   AND o.sandbox_id = uw.subject_id
                 LIMIT 1
             ) obs ON TRUE
             WHERE obs.node_id IS NULL OR obs.node_ready
             LIMIT $3
         )
         SELECT 0::int2 AS row_kind, node_id, items, NULL::uuid AS subject_id, NULL::int4 AS aux FROM in_flight
         UNION ALL
         SELECT 1::int2 AS row_kind, node_id, NULL::bigint, subject_id, priority FROM ready_started
         UNION ALL
         SELECT 1::int2 AS row_kind, node_id, NULL::bigint, subject_id, priority FROM ready_untouched
         UNION ALL
         SELECT 2::int2 AS row_kind, NULL::uuid, (SELECT scanned FROM untouched_forward_stats), uw.subject_id, uw.wrap_rank FROM untouched_window uw",
    ))
});

/// For sandbox items: in flight by the node that last published each sandbox,
/// and pending items whose node qualifies or that have none.
pub(super) async fn node_bound_candidates(
    tx: &mut Tx<'_>,
    campaign_id: CampaignId,
    header: &LeaseHeader,
    only_subjects: Option<&[Uuid]>,
    after: Option<Uuid>,
    scan_limit: u32,
) -> Result<NodeCandidates, DbError> {
    debug_assert_eq!(header.subject_kind, SubjectKind::Sandbox);
    let is_force_restarts = header.kind == CampaignKind::SandboxForceRestarts;
    let running_lifecycles = [
        SandboxLifecycle::Started.as_str(),
        SandboxLifecycle::Paused.as_str(),
    ];
    let terminal_lifecycles = [
        SandboxLifecycle::Failed.as_str(),
        SandboxLifecycle::Quarantined.as_str(),
    ];
    if let Some(selected) = only_subjects {
        type SelectedTuple = (Option<NodeId>, Option<i64>, Option<Uuid>, Option<i32>);
        let mut positions = HashMap::with_capacity(selected.len());
        for (idx, &id) in selected.iter().enumerate() {
            positions.entry(id).or_insert(idx);
        }
        let rows =
            sqlx::query_as::<_, SelectedTuple>(sqlx::AssertSqlSafe(NODE_BOUND_SELECTED.as_str()))
                .bind(campaign_id)
                .bind(ItemPhase::Pending.as_str())
                .bind(i64::from(scan_limit))
                .bind(ItemPhase::InFlight.as_str())
                .bind(header.effective_per_cluster)
                .bind(header.subject_kind.as_str())
                .bind(selected)
                .bind(header.canary)
                .bind(is_force_restarts)
                .bind(UNSTARTED_PREFIX)
                .bind(STARTED_HOLD_PREFIX)
                .bind(TARGET_START_SETTLED)
                .bind(TARGET_START_SETTLED_PREFIX)
                .bind(TARGET_STARTING)
                .bind(TARGET_STARTING_PREFIX)
                .bind(header.to_environment_ref.as_str())
                .bind(&running_lifecycles[..])
                .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
                .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
                .bind(&terminal_lifecycles[..])
                .fetch_all((&mut *tx).into_sqlx())
                .await?;
        let mut in_flight = Vec::new();
        let mut pending = Vec::new();
        for (node_id, items, subject_id, priority) in rows {
            match (items, subject_id, priority) {
                (Some(items), _, _) => in_flight.push((node_id, items)),
                (None, Some(subject_id), Some(priority)) => {
                    pending.push((priority, subject_id, node_id));
                }
                _ => {}
            }
        }
        pending.sort_unstable_by_key(|(priority, subject_id, _)| {
            (
                *priority,
                positions.get(subject_id).copied().unwrap_or(usize::MAX),
                *subject_id,
            )
        });
        let last_scanned = pending.last().map(|(_, id, _)| *id);
        let pending = pending
            .into_iter()
            .map(|(_, subject_id, node_id)| (subject_id, node_id))
            .collect();
        return Ok((in_flight, pending, last_scanned));
    }

    if header.canary {
        if let Some(cursor) = after {
            type CanaryAfterTuple = (i16, Option<NodeId>, Option<i64>, Option<Uuid>, Option<i32>);
            let rows = sqlx::query_as::<_, CanaryAfterTuple>(sqlx::AssertSqlSafe(
                NODE_BOUND_CANARY_AFTER.as_str(),
            ))
            .bind(campaign_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(i64::from(scan_limit))
            .bind(ItemPhase::InFlight.as_str())
            .bind(header.effective_per_cluster)
            .bind(is_force_restarts)
            .bind(UNSTARTED_PREFIX)
            .bind(cursor)
            .bind(STARTED_HOLD_PREFIX)
            .bind(TARGET_START_SETTLED)
            .bind(TARGET_START_SETTLED_PREFIX)
            .bind(TARGET_STARTING)
            .bind(TARGET_STARTING_PREFIX)
            .bind(header.to_environment_ref.as_str())
            .bind(&running_lifecycles[..])
            .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
            .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
            .bind(&terminal_lifecycles[..])
            .fetch_all((&mut *tx).into_sqlx())
            .await?;
            let mut in_flight = Vec::new();
            let mut pending = Vec::new();
            let mut forward_scanned = None;
            let mut max_forward: Option<Uuid> = None;
            let mut max_wrap: Option<Uuid> = None;
            for (row_kind, node_id, items, subject_id, aux) in rows {
                match (row_kind, items, subject_id, aux) {
                    (0, Some(items), _, _) => in_flight.push((node_id, items)),
                    (1, None, Some(subject_id), Some(priority)) => {
                        pending.push((priority, subject_id, node_id));
                    }
                    (2, scanned, Some(subject_id), Some(wrap_rank)) => {
                        forward_scanned = scanned;
                        if wrap_rank == 1 {
                            max_wrap =
                                Some(max_wrap.map_or(subject_id, |prev| prev.max(subject_id)));
                        } else {
                            max_forward =
                                Some(max_forward.map_or(subject_id, |prev| prev.max(subject_id)));
                        }
                    }
                    _ => {}
                }
            }
            let cursor_advance = if let Some(last_wrap) = max_wrap {
                Some(last_wrap)
            } else if let Some(last_forward) = max_forward {
                if forward_scanned.unwrap_or(0) < i64::from(scan_limit) {
                    Some(Uuid::nil())
                } else {
                    Some(last_forward)
                }
            } else {
                None
            };
            pending.sort_unstable_by_key(|(priority, subject_id, _)| {
                (*priority, *subject_id <= cursor, *subject_id)
            });
            pending.truncate(scan_limit as usize);
            let last_scanned = cursor_advance.or_else(|| pending.last().map(|(_, id, _)| *id));
            let pending = pending
                .into_iter()
                .map(|(_, subject_id, node_id)| (subject_id, node_id))
                .collect();
            return Ok((in_flight, pending, last_scanned));
        }

        type CanaryFirstTuple = (i16, Option<NodeId>, Option<i64>, Option<Uuid>, Option<i32>);
        let rows = sqlx::query_as::<_, CanaryFirstTuple>(sqlx::AssertSqlSafe(
            NODE_BOUND_CANARY_FIRST.as_str(),
        ))
        .bind(campaign_id)
        .bind(ItemPhase::Pending.as_str())
        .bind(i64::from(scan_limit))
        .bind(ItemPhase::InFlight.as_str())
        .bind(header.effective_per_cluster)
        .bind(is_force_restarts)
        .bind(UNSTARTED_PREFIX)
        .bind(STARTED_HOLD_PREFIX)
        .bind(TARGET_START_SETTLED)
        .bind(TARGET_START_SETTLED_PREFIX)
        .bind(TARGET_STARTING)
        .bind(TARGET_STARTING_PREFIX)
        .bind(header.to_environment_ref.as_str())
        .bind(&running_lifecycles[..])
        .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
        .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
        .bind(&terminal_lifecycles[..])
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
        let mut in_flight = Vec::new();
        let mut pending = Vec::new();
        for (row_kind, node_id, items, subject_id, priority) in rows {
            match (row_kind, items, subject_id, priority) {
                (0, Some(items), _, _) => in_flight.push((node_id, items)),
                (1, None, Some(subject_id), Some(priority)) => {
                    pending.push((priority, subject_id, node_id));
                }
                _ => {}
            }
        }
        // UNION ALL doesn't promise the branch's order; preserve started-first
        // priority and ascending subject order.
        pending.sort_unstable_by_key(|(priority, subject_id, _)| (*priority, *subject_id));
        pending.truncate(scan_limit as usize);
        let last_scanned = pending.last().map(|(_, id, _)| *id);
        let pending = pending
            .into_iter()
            .map(|(_, subject_id, node_id)| (subject_id, node_id))
            .collect();
        return Ok((in_flight, pending, last_scanned));
    }

    if let Some(cursor) = after {
        type RollingAfterTuple = (i16, Option<NodeId>, Option<i64>, Option<Uuid>);
        let rows = sqlx::query_as::<_, RollingAfterTuple>(sqlx::AssertSqlSafe(
            NODE_BOUND_ROLLING_AFTER.as_str(),
        ))
        .bind(campaign_id)
        .bind(ItemPhase::Pending.as_str())
        .bind(i64::from(scan_limit))
        .bind(ItemPhase::InFlight.as_str())
        .bind(header.effective_per_cluster)
        .bind(cursor)
        .bind(is_force_restarts)
        .bind(TARGET_START_SETTLED)
        .bind(TARGET_START_SETTLED_PREFIX)
        .bind(TARGET_STARTING)
        .bind(TARGET_STARTING_PREFIX)
        .bind(header.to_environment_ref.as_str())
        .bind(&running_lifecycles[..])
        .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
        .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
        .bind(&terminal_lifecycles[..])
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
        let mut in_flight = Vec::new();
        let mut pending = Vec::new();
        let mut cursor_advance = None;
        for (row_kind, node_id, items, subject_id) in rows {
            match (row_kind, items, subject_id) {
                (0, Some(items), _) => in_flight.push((node_id, items)),
                (1, None, Some(subject_id)) => pending.push((subject_id, node_id)),
                (2, None, Some(next_cursor)) => cursor_advance = Some(next_cursor),
                _ => {}
            }
        }
        // UNION ALL doesn't promise the branch's order; preserve wrap-around ring
        // order across `> cursor` and `<= cursor`.
        pending.sort_unstable_by_key(|(subject_id, _)| (*subject_id <= cursor, *subject_id));
        let last_scanned = cursor_advance.or_else(|| pending.last().map(|(id, _)| *id));
        return Ok((in_flight, pending, last_scanned));
    }

    let rows = sqlx::query_as::<_, (Option<NodeId>, Option<i64>, Option<Uuid>)>(
        sqlx::AssertSqlSafe(NODE_BOUND_ROLLING_FIRST.as_str()),
    )
    .bind(campaign_id)
    .bind(ItemPhase::Pending.as_str())
    .bind(i64::from(scan_limit))
    .bind(ItemPhase::InFlight.as_str())
    .bind(header.effective_per_cluster)
    .bind(is_force_restarts)
    .bind(TARGET_START_SETTLED)
    .bind(TARGET_START_SETTLED_PREFIX)
    .bind(TARGET_STARTING)
    .bind(TARGET_STARTING_PREFIX)
    .bind(header.to_environment_ref.as_str())
    .bind(&running_lifecycles[..])
    .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
    .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
    .bind(&terminal_lifecycles[..])
    .fetch_all((&mut *tx).into_sqlx())
    .await?;
    let mut in_flight = Vec::new();
    let mut pending = Vec::new();
    for (node_id, items, subject_id) in rows {
        match (items, subject_id) {
            (Some(items), None) => in_flight.push((node_id, items)),
            (None, Some(subject_id)) => pending.push((subject_id, node_id)),
            _ => {}
        }
    }
    pending.sort_unstable_by_key(|(subject_id, _)| *subject_id);
    pending.truncate(scan_limit as usize);
    let last_scanned = pending.last().map(|(id, _)| *id);
    Ok((in_flight, pending, last_scanned))
}
