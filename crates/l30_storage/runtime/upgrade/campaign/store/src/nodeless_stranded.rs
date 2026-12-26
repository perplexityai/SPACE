//! Bounded keyset probe of pending items for nodeless campaigns.

use std::collections::BTreeSet;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::items::receipts::STARTED_HOLD_PREFIX;
use crate::{CampaignId, CampaignPhase, ItemPhase, SubjectKind};

/// One bounded probe window returned by [`pending_nodeless_subjects`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PendingNodelessPage {
    pub gate_open: bool,
    pub remaining_cluster_slots: u64,
    pub probed: usize,
    pub last_probed: Option<Uuid>,
    pub subject_ids: Vec<Uuid>,
    pub partial_move_subject_ids: BTreeSet<Uuid>,
}

#[derive(sqlx::FromRow)]
struct PendingNodelessRow {
    gate_open: bool,
    remaining_cluster_slots: i64,
    probed_count: i64,
    last_probed: Option<Uuid>,
    subject_id: Option<Uuid>,
    has_partial_move: bool,
}

pub(crate) const PENDING_NODELESS_FIRST: &str = sql!(
    "WITH in_flight_cluster AS MATERIALIZED (SELECT count(*)::bigint AS total FROM runtime_upgrade_items i_if WHERE i_if.campaign_id = $1 AND i_if.phase = $4),
     campaign_gate AS MATERIALIZED (
         SELECT c.id, c.phase, GREATEST((CASE WHEN c.phase = $7 THEN 1 ELSE c.max_in_flight_per_cluster END) - ifc.total, 0) AS remaining_cluster_slots
         FROM runtime_upgrade_campaigns c CROSS JOIN in_flight_cluster ifc
         WHERE c.id = $1 AND c.kind = ANY($12) AND c.phase = ANY($6) AND ifc.total < (CASE WHEN c.phase = $7 THEN 1 ELSE c.max_in_flight_per_cluster END)
           AND (c.phase <> $7 OR (SELECT count(*) FROM (SELECT done_i.subject_id FROM runtime_upgrade_items done_i WHERE done_i.campaign_id = $1 AND done_i.phase = $8 ORDER BY done_i.subject_id LIMIT 1) d) = 0)
           AND (SELECT count(*) FROM (SELECT failed_i.subject_id FROM runtime_upgrade_items failed_i WHERE failed_i.campaign_id = $1 AND failed_i.phase = $9 ORDER BY failed_i.subject_id LIMIT GREATEST(c.failure_budget, 0)) f) < c.failure_budget),
     started_canary AS MATERIALIZED (
         SELECT i.subject_id, COALESCE(starts_with(i.last_error, $10), false) AS has_partial_move FROM runtime_upgrade_items i
         WHERE EXISTS (SELECT 1 FROM campaign_gate cg WHERE cg.phase = $7) AND i.campaign_id = $1 AND i.phase = $3 AND i.started = TRUE AND CASE WHEN i.last_error IS NULL OR starts_with(i.last_error, 'before fresh run started: ') THEN FALSE WHEN i.attempts > 0 OR i.last_error = 'run started' OR starts_with(i.last_error, 'after partial move: ') THEN TRUE ELSE FALSE END ORDER BY i.subject_id LIMIT $11),
     untouched_window AS MATERIALIZED (
         SELECT i.subject_id, COALESCE(starts_with(i.last_error, $10), false) AS has_partial_move FROM runtime_upgrade_items i
         WHERE EXISTS (SELECT 1 FROM campaign_gate) AND NOT EXISTS (SELECT 1 FROM started_canary) AND i.campaign_id = $1 AND i.phase = $3 ORDER BY i.subject_id LIMIT $11),
     pending_window AS MATERIALIZED (SELECT sc.subject_id, sc.has_partial_move FROM started_canary sc UNION ALL SELECT uw.subject_id, uw.has_partial_move FROM untouched_window uw),
     other_active_campaigns AS MATERIALIZED (
         SELECT oc.id FROM runtime_upgrade_campaigns oc WHERE EXISTS (SELECT 1 FROM campaign_gate) AND oc.id <> $1 AND oc.phase <> $5 AND oc.kind = ANY($13)
           AND EXISTS (SELECT 1 FROM runtime_upgrade_items hi WHERE hi.campaign_id = oc.id AND hi.phase = $4 AND hi.lease_expires_at > clock_timestamp())),
     held_subjects AS MATERIALIZED (
         SELECT DISTINCT pw.subject_id FROM other_active_campaigns oac CROSS JOIN pending_window pw
         JOIN LATERAL (SELECT 1 FROM runtime_upgrade_items i WHERE i.campaign_id = oac.id AND i.phase = $4 AND i.subject_id = pw.subject_id AND i.subject_kind = $2 AND i.lease_expires_at > clock_timestamp() LIMIT 1) held ON TRUE),
     window_summary AS (
         SELECT EXISTS (SELECT 1 FROM campaign_gate) AS gate_open, COALESCE((SELECT cg.remaining_cluster_slots FROM campaign_gate cg), 0)::bigint AS remaining_cluster_slots,
                count(*)::bigint AS probed_count, (array_agg(pw.subject_id ORDER BY pw.subject_id DESC))[1] AS last_probed FROM pending_window pw),
     available_subjects AS (SELECT pw.subject_id, pw.has_partial_move FROM pending_window pw WHERE NOT EXISTS (SELECT 1 FROM held_subjects hs WHERE hs.subject_id = pw.subject_id))
     SELECT ws.gate_open, ws.remaining_cluster_slots, ws.probed_count, ws.last_probed, av.subject_id, COALESCE(av.has_partial_move, false) AS has_partial_move
     FROM window_summary ws LEFT JOIN available_subjects av ON TRUE"
);

pub(crate) const PENDING_NODELESS_AFTER: &str = sql!(
    "WITH in_flight_cluster AS MATERIALIZED (SELECT count(*)::bigint AS total FROM runtime_upgrade_items i_if WHERE i_if.campaign_id = $1 AND i_if.phase = $4),
     campaign_gate AS MATERIALIZED (
         SELECT c.id, c.phase, GREATEST((CASE WHEN c.phase = $7 THEN 1 ELSE c.max_in_flight_per_cluster END) - ifc.total, 0) AS remaining_cluster_slots
         FROM runtime_upgrade_campaigns c CROSS JOIN in_flight_cluster ifc
         WHERE c.id = $1 AND c.kind = ANY($13) AND c.phase = ANY($6) AND ifc.total < (CASE WHEN c.phase = $7 THEN 1 ELSE c.max_in_flight_per_cluster END)
           AND (c.phase <> $7 OR (SELECT count(*) FROM (SELECT done_i.subject_id FROM runtime_upgrade_items done_i WHERE done_i.campaign_id = $1 AND done_i.phase = $8 ORDER BY done_i.subject_id LIMIT 1) d) = 0)
           AND (SELECT count(*) FROM (SELECT failed_i.subject_id FROM runtime_upgrade_items failed_i WHERE failed_i.campaign_id = $1 AND failed_i.phase = $9 ORDER BY failed_i.subject_id LIMIT GREATEST(c.failure_budget, 0)) f) < c.failure_budget),
     started_canary AS MATERIALIZED (
         SELECT i.subject_id FROM runtime_upgrade_items i WHERE EXISTS (SELECT 1 FROM campaign_gate cg WHERE cg.phase = $7) AND i.campaign_id = $1 AND i.phase = $3 AND i.started = TRUE AND CASE WHEN i.last_error IS NULL OR starts_with(i.last_error, 'before fresh run started: ') THEN FALSE WHEN i.attempts > 0 OR i.last_error = 'run started' OR starts_with(i.last_error, 'after partial move: ') THEN TRUE ELSE FALSE END ORDER BY i.subject_id LIMIT 1),
     started_window AS MATERIALIZED (
         SELECT i.subject_id, COALESCE(starts_with(i.last_error, $10), false) AS has_partial_move FROM runtime_upgrade_items i
         WHERE EXISTS (SELECT 1 FROM started_canary) AND i.campaign_id = $1 AND i.phase = $3 AND i.started = TRUE AND CASE WHEN i.last_error IS NULL OR starts_with(i.last_error, 'before fresh run started: ') THEN FALSE WHEN i.attempts > 0 OR i.last_error = 'run started' OR starts_with(i.last_error, 'after partial move: ') THEN TRUE ELSE FALSE END AND i.subject_id > $12 ORDER BY i.subject_id LIMIT $11),
     untouched_window AS MATERIALIZED (
         SELECT i.subject_id, COALESCE(starts_with(i.last_error, $10), false) AS has_partial_move FROM runtime_upgrade_items i
         WHERE EXISTS (SELECT 1 FROM campaign_gate) AND NOT EXISTS (SELECT 1 FROM started_canary) AND i.campaign_id = $1 AND i.phase = $3 AND i.subject_id > $12 ORDER BY i.subject_id LIMIT $11),
     pending_window AS MATERIALIZED (SELECT sw.subject_id, sw.has_partial_move FROM started_window sw UNION ALL SELECT uw.subject_id, uw.has_partial_move FROM untouched_window uw),
     other_active_campaigns AS MATERIALIZED (
         SELECT oc.id FROM runtime_upgrade_campaigns oc WHERE EXISTS (SELECT 1 FROM campaign_gate) AND oc.id <> $1 AND oc.phase <> $5 AND oc.kind = ANY($14)
           AND EXISTS (SELECT 1 FROM runtime_upgrade_items hi WHERE hi.campaign_id = oc.id AND hi.phase = $4 AND hi.lease_expires_at > clock_timestamp())),
     held_subjects AS MATERIALIZED (
         SELECT DISTINCT pw.subject_id FROM other_active_campaigns oac CROSS JOIN pending_window pw
         JOIN LATERAL (SELECT 1 FROM runtime_upgrade_items i WHERE i.campaign_id = oac.id AND i.phase = $4 AND i.subject_id = pw.subject_id AND i.subject_kind = $2 AND i.lease_expires_at > clock_timestamp() LIMIT 1) held ON TRUE),
     window_summary AS (
         SELECT EXISTS (SELECT 1 FROM campaign_gate) AS gate_open, COALESCE((SELECT cg.remaining_cluster_slots FROM campaign_gate cg), 0)::bigint AS remaining_cluster_slots,
                count(*)::bigint AS probed_count, (array_agg(pw.subject_id ORDER BY pw.subject_id DESC))[1] AS last_probed FROM pending_window pw),
     available_subjects AS (SELECT pw.subject_id, pw.has_partial_move FROM pending_window pw WHERE NOT EXISTS (SELECT 1 FROM held_subjects hs WHERE hs.subject_id = pw.subject_id))
     SELECT ws.gate_open, ws.remaining_cluster_slots, ws.probed_count, ws.last_probed, av.subject_id, COALESCE(av.has_partial_move, false) AS has_partial_move
     FROM window_summary ws LEFT JOIN available_subjects av ON TRUE"
);

/// Probe up to `limit` pending `subject_kind` items of nodeless `campaign_id`
/// after `after` (in `subject_id` keyset order). Takes no lock.
pub async fn pending_nodeless_subjects(
    executor: impl Executor<'_>,
    id: CampaignId,
    sk: SubjectKind,
    after: Option<Uuid>,
    limit: u32,
) -> Result<PendingNodelessPage, DbError> {
    let mut kinds = Vec::new();
    let mut sks = Vec::new();
    for k in crate::CampaignKind::ALL {
        if k.subject_kind() == sk {
            sks.push(k.as_str());
            if !k.paces_per_node() {
                kinds.push(k.as_str());
            }
        }
    }
    if limit == 0 || kinds.is_empty() {
        return Ok(PendingNodelessPage::default());
    }
    let mut ls = Vec::new();
    for p in CampaignPhase::ALL {
        if p.leases() {
            ls.push(p.as_str());
        }
    }
    let head = |q: &'static str| {
        sqlx::query_as::<_, PendingNodelessRow>(q)
            .bind(id)
            .bind(sk.as_str())
            .bind(ItemPhase::Pending.as_str())
            .bind(ItemPhase::InFlight.as_str())
            .bind(CampaignPhase::Completed.as_str())
            .bind(&ls[..])
            .bind(CampaignPhase::Canary.as_str())
            .bind(ItemPhase::Done.as_str())
            .bind(ItemPhase::Failed.as_str())
            .bind(STARTED_HOLD_PREFIX)
            .bind(i64::from(limit))
    };
    let q = match after {
        Some(cur) => head(PENDING_NODELESS_AFTER).bind(cur),
        None => head(PENDING_NODELESS_FIRST),
    }
    .bind(&kinds[..])
    .bind(&sks[..]);
    let rows = q.fetch_all(executor.into_sqlx()).await?;
    let Some(f) = rows.first() else {
        return Ok(PendingNodelessPage::default());
    };
    let rem = u64::try_from(f.remaining_cluster_slots).unwrap_or(0);
    let mut page = PendingNodelessPage {
        gate_open: f.gate_open,
        remaining_cluster_slots: rem,
        probed: usize::try_from(f.probed_count).unwrap_or(0),
        last_probed: f.last_probed,
        ..PendingNodelessPage::default()
    };
    for r in rows {
        if let Some(id) = r.subject_id {
            page.subject_ids.push(id);
            let _ = r.has_partial_move && page.partial_move_subject_ids.insert(id);
        }
    }
    page.subject_ids.sort_unstable();
    Ok(page)
}
