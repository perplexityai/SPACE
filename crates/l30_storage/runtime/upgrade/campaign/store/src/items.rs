//! Item verbs: recording a driver's subjects, leasing them under a
//! campaign's pacing, and recording outcomes under the lease. Every verb
//! takes or reads the subject kind, so one set of verbs serves every
//! campaign kind; only the lease's node pacing differs by kind
//! ([`CampaignKind::paces_per_node`]). Leasing and renewal run the steps of
//! [`pplx_space_rollout_queue::claim`] and [`pplx_space_rollout_queue::renew`]
//! on these tables.

pub(crate) mod candidates;
pub(crate) mod nodeless;
pub(crate) mod receipts;

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
pub(crate) use pplx_space_rollout_queue::LEASE_EXPIRED;
use pplx_space_rollout_queue::{Candidates, ClaimStore, FailedItems, Pacing, RenewStore};
use pplx_space_sql_locator::sql;

use receipts::{
    NODELESS_RECEIPT_EXACT, NODELESS_RECEIPT_PREFIXES, STARTING_RECEIPT_EXACT,
    STARTING_RECEIPT_PREFIXES, TARGET_START_FAILED_PREFIX, TARGET_START_FAILED_RECOVERY_PREFIX,
    force_restart_errors, partial_move_error, sanitized_outcome_str, unstarted_release_error,
};
pub(crate) use receipts::{
    RUN_STARTED, STARTED_HOLD_PREFIX, TARGET_RECEIPT_EXACT, TARGET_RECEIPT_PREFIXES,
    TARGET_START_FAILED_CLEANUP_PREFIX, TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX,
    TARGET_START_SETTLED, TARGET_START_SETTLED_PREFIX, TARGET_STARTING, TARGET_STARTING_PREFIX,
    UNSTARTED_PREFIX,
};
pub use receipts::{
    clear_leased_starting_on_target, clear_starting_on_target, continuing_run,
    leased_partial_move_recorded, lock_leasing_campaign, mark_leased_partial_move,
    mark_leased_started_on_target, mark_leased_starting_on_target, mark_leased_target_start_failed,
    mark_leased_target_start_failed_cleanup_pending, mark_run_started, mark_started_on_target,
    mark_starting_on_target, pending_target_start_failure, share_lock_leasing_force_restarts,
    started_on_target, starting_on_target,
};

/// What re-driving lapsed leases did.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RedriveReport {
    /// Items returned to `pending` for another lease.
    pub requeued: u64,
    /// Items that had used up their attempts, now `failed`.
    pub failed: u64,
    /// Items settled to `done` from a committed receipt (`sandbox_memory_drops`
    /// final-attempt drop receipt or `sandbox_force_restarts` settled target
    /// start receipt).
    pub done: u64,
}

use crate::{
    CampaignId, CampaignKind, CampaignPhase, ItemError, ItemPhase, SubjectKind, end_transaction,
};

/// `attempts` of a retired item: above any `max_attempts` a caller passes,
/// so no limit, even one a later release raises, makes it pending again.
pub const RETIRED_ATTEMPTS: u64 = i64::MAX as u64;

/// Use up the leases of `campaign_id`'s skipped `subject_kind` items for
/// `subject_ids`, which the caller's driver found off the campaign's source,
/// so a driver that excludes items out of attempts doesn't find them again.
/// `attempts` becomes [`RETIRED_ATTEMPTS`]. Items in other phases are left
/// alone. Returns how many were retired. Retirement is permanent:
/// [`insert_pending`] never makes a retired item pending again, whatever
/// `max_attempts` it's given.
pub async fn retire_skipped(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
    subject_kind: SubjectKind,
    subject_ids: &[uuid::Uuid],
) -> Result<u64, DbError> {
    if subject_ids.is_empty() {
        return Ok(0);
    }
    Ok(sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET attempts = $4
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = ANY($3)
           AND phase = $5
           AND attempts < $4"
    ))
    .bind(campaign_id)
    .bind(subject_kind.as_str())
    .bind(subject_ids)
    .bind(RETIRED_ATTEMPTS as i64)
    .bind(ItemPhase::Skipped.as_str())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Record `subject_ids` as pending `subject_kind` items of `campaign_id`. An
/// item that was skipped (its sandbox had started when it was leased, say) is
/// pending again while it has leases left of `max_attempts`, keeping its
/// count, so a subject the node keeps declining is dispatched a bounded
/// number of times. Items in any other phase are left alone. Inserts nothing
/// unless the campaign is unfinished and of the kind whose subjects these
/// are, which it locks for the insert so a concurrent completion can't finish
/// it under new items. Returns how many items were added or made pending
/// again. Opens a transaction on `db`.
pub async fn insert_pending(
    db: &Db,
    campaign_id: CampaignId,
    subject_kind: SubjectKind,
    subject_ids: &[uuid::Uuid],
    max_attempts: u64,
) -> Result<u64, DbError> {
    if subject_ids.is_empty() {
        return Ok(0);
    }
    let mut tx = db.begin().await?;
    let inserted = insert_pending_in(
        &mut tx,
        campaign_id,
        subject_kind,
        subject_ids,
        max_attempts,
    )
    .await;
    end_transaction(tx, inserted).await
}

async fn insert_pending_in(
    tx: &mut Tx<'_>,
    campaign_id: CampaignId,
    subject_kind: SubjectKind,
    subject_ids: &[uuid::Uuid],
    max_attempts: u64,
) -> Result<u64, DbError> {
    let kinds: Vec<&str> = CampaignKind::ALL
        .iter()
        .filter(|kind| kind.subject_kind() == subject_kind)
        .map(|kind| kind.as_str())
        .collect();
    let open = sqlx::query_scalar::<_, i32>(sql!(
        "SELECT 1
         FROM runtime_upgrade_campaigns
         WHERE id = $1
           AND kind = ANY($2)
           AND finished_at IS NULL
         FOR SHARE"
    ))
    .bind(campaign_id)
    .bind(&kinds)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?
    .is_some();
    if !open {
        return Ok(0);
    }
    Ok(sqlx::query(sql!(
        "INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase)
         SELECT DISTINCT $1, $2, subject_id, $4
         FROM unnest($3::uuid[]) AS subject_id
         ON CONFLICT (campaign_id, subject_kind, subject_id) DO UPDATE
         SET phase = EXCLUDED.phase,
             last_error = NULL,
             started = FALSE
         WHERE runtime_upgrade_items.phase = $5
           AND runtime_upgrade_items.attempts < $6"
    ))
    .bind(campaign_id)
    .bind(subject_kind.as_str())
    .bind(subject_ids)
    .bind(ItemPhase::Pending.as_str())
    .bind(ItemPhase::Skipped.as_str())
    .bind(i64::try_from(max_attempts).unwrap_or(i64::MAX))
    .execute(tx.into_sqlx())
    .await?
    .rows_affected())
}

/// One item leased to the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeasedItem {
    pub campaign_id: CampaignId,
    pub subject_kind: SubjectKind,
    /// The sandbox or template release id, as `subject_kind` says.
    pub subject_id: uuid::Uuid,
    /// The token the outcome must be recorded under.
    pub lease_token: uuid::Uuid,
    /// Leases taken on this item so far, this one included.
    pub attempts: u64,
    /// For a kind where [`CampaignKind::paces_per_node`] holds, the node that
    /// last published the subject when it still has a published state and
    /// isn't bypassing its source node after a `sandbox_force_restarts`
    /// target-side marker. Always `None` for other kinds.
    pub node_id: Option<NodeId>,
}

/// Lease pending items of `campaign_id` for `lease` (clamped to 1 second
/// through [`MAX_LEASE`](crate::MAX_LEASE)), up to the campaign's pacing:
///
/// * nothing unless the campaign is in `canary` or `rolling` and its failed
///   items haven't reached its failure budget;
/// * in `canary`, one item at a time, and nothing once one is done: the
///   canary then waits for an operator to resume the campaign;
/// * at most `max_in_flight_per_cluster` items in flight in all, counting
///   those already leased;
/// * for a kind where [`CampaignKind::paces_per_node`] holds, at most
///   `max_in_flight_per_node` in flight on any node, by the node that last
///   published each sandbox, and only on a node that's reachable and whose
///   status is evidence of its environments
///   ([`pplx_space_node_status_store::environment_evidence`]). An item on
///   any other node stays pending, holding the campaign open, until its node
///   qualifies again. An item with no published node counts toward the
///   cluster cap only and is leased: the driver finds it on neither end of
///   the campaign and skips it, where pending it would hold the campaign open
///   for good. Items of other kinds are paced by the cluster cap only.
///
/// * never a subject another campaign holds in flight under a live lease
///   (an aborted campaign's, while its worker may still be on it); the item
///   stays pending until that lease lapses.
///
/// Only the first `scan_limit` leasable pending items in subject order are
/// considered (in `canary`, any already-started pending item is pinned ahead
/// of untouched items so canary finishes or fails the started subject before
/// touching a second one; in `sandbox_force_restarts`, settled or terminal
/// target-side completions bypass source-node readiness and per-node slots).
/// Callers with an in-memory cursor should prefer [`lease_items_after`], which
/// advances around the subject ring instead of re-reading from the front.
///
/// Each lease runs from the moment it's written (`clock_timestamp()`), not
/// from the transaction's start, so time spent waiting for the locks below
/// doesn't use it up.
///
/// Locks the campaign row for the whole lease, so concurrent leasers are
/// serialized and a pause committed first is seen, and then the lease
/// handoff lock of the campaign's subject kind, which renewals of that kind
/// wait on. Opens a transaction on `db`. It must run at `READ COMMITTED`,
/// Postgres's default; `db.begin()` sets no isolation level of its own. A
/// `REPEATABLE READ` snapshot would predate the handoff lock, so a renewal
/// committed while this lease waited for it would go unseen.
pub async fn lease_items(
    db: &Db,
    campaign_id: CampaignId,
    lease: Duration,
    scan_limit: u32,
) -> Result<Vec<LeasedItem>, LeaseError> {
    let (leased, _) = lease_in(db, campaign_id, None, None, false, lease, scan_limit).await?;
    Ok(leased)
}

/// Like [`lease_items`], but scans from `after` around the pending ring
/// (wrapping back to the start when fewer than `scan_limit` pending items
/// follow `after`) and advances `after` across the scanned window so items
/// released back to `pending` or parked on an unreachable or saturated node
/// don't starve eligible items behind `scan_limit`. When a candidate is skipped
/// on a saturated node, `after` stops at the last item claimed before that skip,
/// else at the last item claimed after it, else past a full `scan_limit` page
/// when cluster capacity remained open (staying unchanged on a partial skipped
/// page or when the cluster cap or failure budget refused leasing).
///
/// For [`CampaignKind::Templates`], the ring is newest-first by each release's
/// `version_created_at` (matching `template_release_store::catalog::list_latest`
/// with `created_at DESC, subject_id DESC` tie-breakers, and missing releases
/// last), and rolling leases fast-complete already-twinned pending items before
/// selecting candidates. Other kinds rotate by ascending `subject_id`.
pub async fn lease_items_after(
    db: &Db,
    campaign_id: CampaignId,
    after: &mut Option<uuid::Uuid>,
    lease: Duration,
    scan_limit: u32,
) -> Result<Vec<LeasedItem>, LeaseError> {
    let (leased, next_cursor) =
        lease_in(db, campaign_id, None, *after, true, lease, scan_limit).await?;
    if next_cursor.is_some() {
        *after = next_cursor;
    }
    Ok(leased)
}

/// Fast-complete pending `template_release` items of a rolling `templates`
/// campaign whose release is already in `to_environment_ref`'s partition
/// (including unbound originals when `to_includes_unbound` is true) or already
/// has a usable twin there.
///
/// Takes the campaign row lock (`FOR UPDATE`) and the `TemplateRelease` lease
/// handoff lock in the canonical lock order, and does nothing unless the
/// campaign is a rolling `templates` campaign targeting `to_environment_ref`.
/// Returns how many items moved from `pending` to `done`.
pub async fn fast_complete_twinned_template_items(
    db: &Db,
    campaign_id: CampaignId,
    to_environment_ref: EnvironmentReference,
    to_includes_unbound: bool,
) -> Result<u64, DbError> {
    let mut tx = db.begin().await?;
    let to_env = to_environment_ref.to_string();
    let res = async {
        let Some(failure_budget) = sqlx::query_scalar::<_, i64>(sql!(
            "SELECT failure_budget
             FROM runtime_upgrade_campaigns
             WHERE id = $1
               AND kind = $2
               AND phase = $3
               AND to_environment_ref = $4
             FOR UPDATE"
        ))
        .bind(campaign_id)
        .bind(CampaignKind::Templates.as_str())
        .bind(CampaignPhase::Rolling.as_str())
        .bind(&to_env)
        .fetch_optional((&mut tx).into_sqlx())
        .await?
        else {
            return Ok(0);
        };
        let failure_budget = u64::try_from(failure_budget).unwrap_or(0);
        if crate::phase::count_failed(&mut tx, campaign_id).await? >= failure_budget {
            return Ok(0);
        }
        lock_lease_handoff(&mut tx, SubjectKind::TemplateRelease, Handoff::Lease).await?;
        nodeless::fast_complete_twinned_in_tx(&mut tx, campaign_id, &to_env, to_includes_unbound)
            .await
    }
    .await;
    end_transaction(tx, res).await
}

/// Lease only `subject_ids` (in slice order) from `campaign_id`'s `pending` items.
pub async fn lease_selected_items(
    db: &Db,
    id: CampaignId,
    subject_ids: &[uuid::Uuid],
    lease: Duration,
    lim: u32,
) -> Result<Vec<LeasedItem>, LeaseError> {
    if subject_ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(lease_in(db, id, Some(subject_ids), None, false, lease, lim)
        .await?
        .0)
}

async fn lease_in(
    db: &Db,
    campaign_id: CampaignId,
    only_subjects: Option<&[uuid::Uuid]>,
    after: Option<uuid::Uuid>,
    ring_cursor: bool,
    lease: Duration,
    scan_limit: u32,
) -> Result<(Vec<LeasedItem>, Option<uuid::Uuid>), LeaseError> {
    let mut tx = db.begin().await?;
    let mut claiming = Claiming {
        tx: &mut tx,
        campaign_id,
        on_node: HashMap::new(),
        only_subjects,
        after,
        ring_cursor,
        per_cluster: 0,
        failure_budget: 0,
        in_cluster: 0,
        can_advance_cursor: false,
        examined_full_page: false,
        last_scanned: None,
        skipped_on_saturated_node: false,
        cursor_before_saturated_skip: None,
    };
    let leased = pplx_space_rollout_queue::claim(&mut claiming, lease, scan_limit).await;
    let next_cursor = match &leased {
        Ok(items) if claiming.skipped_on_saturated_node => claiming
            .cursor_before_saturated_skip
            .or_else(|| items.last().map(|item| item.subject_id))
            .or_else(|| {
                (claiming.can_advance_cursor && claiming.examined_full_page)
                    .then_some(claiming.last_scanned)
                    .flatten()
            }),
        Ok(items) => items.last().map(|item| item.subject_id).or(claiming
            .can_advance_cursor
            .then_some(claiming.last_scanned)
            .flatten()),
        Err(_) => None,
    };
    let leased = end_transaction(tx, leased).await?;
    Ok((leased, next_cursor))
}

#[derive(Debug, thiserror::Error)]
pub enum LeaseError {
    #[error(transparent)]
    UnknownValue(#[from] crate::UnknownValue),
    #[error(transparent)]
    Database(#[from] DbError),
}

/// [`lease_items`]'s steps. The shared claim paces by the cluster cap; the
/// per-node cap is this store's, applied in [`ClaimStore::claim`].
struct Claiming<'c, 't, 's> {
    tx: &'c mut Tx<'t>,
    campaign_id: CampaignId,
    /// Items in flight by the node that last published each sandbox,
    /// counting those this lease takes.
    on_node: HashMap<NodeId, u64>,
    only_subjects: Option<&'s [uuid::Uuid]>,
    after: Option<uuid::Uuid>,
    ring_cursor: bool,
    per_cluster: u64,
    failure_budget: u64,
    in_cluster: u64,
    can_advance_cursor: bool,
    examined_full_page: bool,
    last_scanned: Option<uuid::Uuid>,
    skipped_on_saturated_node: bool,
    cursor_before_saturated_skip: Option<uuid::Uuid>,
}

/// What [`lease_items`] read of the campaign under its lock that it needs
/// after.
pub(crate) struct LeaseHeader {
    pub(crate) kind: CampaignKind,
    pub(crate) subject_kind: SubjectKind,
    pub(crate) to_environment_ref: String,
    pub(crate) canary: bool,
    pub(crate) per_node: u64,
    pub(crate) effective_per_cluster: i64,
    pub(crate) failure_budget: u64,
}

impl FailedItems for Claiming<'_, '_, '_> {
    type Error = LeaseError;

    async fn failed(&mut self) -> Result<u64, LeaseError> {
        let failed = crate::phase::count_failed(self.tx, self.campaign_id).await?;
        self.can_advance_cursor =
            failed < self.failure_budget && self.in_cluster < self.per_cluster;
        Ok(failed)
    }
}

impl ClaimStore for Claiming<'_, '_, '_> {
    type Header = LeaseHeader;
    type Subject = uuid::Uuid;
    /// The node that last published the subject, if it has one.
    type Placement = Option<NodeId>;
    type Claimed = LeasedItem;

    async fn lock_leasable(&mut self) -> Result<Option<(LeaseHeader, Pacing)>, LeaseError> {
        let leasing: Vec<&str> = CampaignPhase::ALL
            .iter()
            .filter(|phase| phase.leases())
            .map(|phase| phase.as_str())
            .collect();
        let Some((kind, to_environment_ref, canary, per_node, per_cluster, failure_budget)) =
            sqlx::query_as::<_, (String, String, bool, i64, i64, i64)>(sql!(
                "SELECT kind, to_environment_ref, phase = $2, max_in_flight_per_node,
                        max_in_flight_per_cluster, failure_budget
                 FROM runtime_upgrade_campaigns
                 WHERE id = $1
                   AND phase = ANY($3)
                 FOR UPDATE"
            ))
            .bind(self.campaign_id)
            .bind(CampaignPhase::Canary.as_str())
            .bind(&leasing)
            .fetch_optional((&mut *self.tx).into_sqlx())
            .await
            .map_err(DbError::from)?
        else {
            return Ok(None);
        };
        let kind = kind.parse::<CampaignKind>()?;
        let subject_kind = kind.subject_kind();
        let per_cluster_u64 = u64::try_from(per_cluster).unwrap_or(0);
        let effective_u64 = if canary {
            per_cluster_u64.min(1)
        } else {
            per_cluster_u64
        };
        let effective_per_cluster = i64::try_from(effective_u64).unwrap_or(i64::MAX);
        let failure_budget = u64::try_from(failure_budget).unwrap_or(0);
        self.per_cluster = effective_u64;
        self.failure_budget = failure_budget;
        Ok(Some((
            LeaseHeader {
                kind,
                subject_kind,
                to_environment_ref,
                canary,
                per_node: u64::try_from(per_node).unwrap_or(0),
                effective_per_cluster,
                failure_budget,
            },
            Pacing {
                canary,
                per_header: per_cluster_u64,
                failure_budget,
            },
        )))
    }

    async fn canary_progress(&mut self) -> Result<(bool, u64), LeaseError> {
        let (canary_done, canary_in_flight) = sqlx::query_as::<_, (bool, i64)>(sql!(
            "SELECT coalesce(bool_or(phase = $2), false), count(*) FILTER (WHERE phase = $3)
             FROM runtime_upgrade_items
             WHERE campaign_id = $1
               AND phase = ANY(ARRAY[$2, $3])"
        ))
        .bind(self.campaign_id)
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::InFlight.as_str())
        .fetch_one((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        Ok((canary_done, u64::try_from(canary_in_flight).unwrap_or(0)))
    }

    async fn lock_handoff(&mut self, header: &LeaseHeader) -> Result<(), LeaseError> {
        Ok(lock_lease_handoff(self.tx, header.subject_kind, Handoff::Lease).await?)
    }

    async fn held_elsewhere(
        &mut self,
        header: &LeaseHeader,
    ) -> Result<HashSet<uuid::Uuid>, LeaseError> {
        Ok(held_by_other_campaigns(self.tx, self.campaign_id, header.subject_kind).await?)
    }

    async fn candidates(
        &mut self,
        header: &LeaseHeader,
        scan_limit: u32,
    ) -> Result<Candidates<uuid::Uuid, Option<NodeId>>, LeaseError> {
        let (in_flight, pending, last_scanned, examined_full_page) = if header.kind.paces_per_node()
        {
            let node_after = self
                .ring_cursor
                .then(|| self.after.unwrap_or_else(uuid::Uuid::nil));
            candidates::node_bound_candidates(
                self.tx,
                self.campaign_id,
                header,
                self.only_subjects,
                node_after,
                scan_limit,
            )
            .await?
        } else {
            nodeless::nodeless_candidates(
                self.tx,
                self.campaign_id,
                header,
                self.only_subjects,
                self.after,
                scan_limit,
            )
            .await?
        };
        let mut in_cluster = 0_u64;
        for (node_id, count) in in_flight {
            // count(*) is never negative.
            let count = u64::try_from(count).unwrap_or(0);
            in_cluster += count;
            if let Some(node_id) = node_id {
                *self.on_node.entry(node_id).or_default() += count;
            }
        }
        self.in_cluster = in_cluster;
        self.examined_full_page = examined_full_page;
        if in_cluster < self.per_cluster {
            self.last_scanned = last_scanned;
        }
        Ok(Candidates {
            in_flight: in_cluster,
            pending,
        })
    }

    async fn claim(
        &mut self,
        header: &LeaseHeader,
        subject_id: uuid::Uuid,
        node_id: &Option<NodeId>,
        lease_token: uuid::Uuid,
        lease: Duration,
    ) -> Result<Option<LeasedItem>, LeaseError> {
        let node_id = *node_id;
        // Only a sandbox published on a node in a node-paced campaign has one;
        // it counts against the cluster cap alone otherwise.
        if let Some(node_id) = node_id
            && self.on_node.get(&node_id).copied().unwrap_or(0) >= header.per_node
        {
            self.skipped_on_saturated_node = true;
            return Ok(None);
        }
        let attempts = sqlx::query_scalar::<_, i64>(sql!(
            "UPDATE runtime_upgrade_items
             SET phase = $4,
                 lease_token = $5,
                 lease_expires_at = clock_timestamp() + make_interval(secs => $6),
                 attempts = attempts + 1
             WHERE campaign_id = $1
               AND subject_kind = $2
               AND subject_id = $3
               AND phase = $7
             RETURNING attempts"
        ))
        .bind(self.campaign_id)
        .bind(header.subject_kind.as_str())
        .bind(subject_id)
        .bind(ItemPhase::InFlight.as_str())
        .bind(lease_token)
        .bind(lease.as_secs_f64())
        .bind(ItemPhase::Pending.as_str())
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        let Some(attempts) = attempts else {
            return Ok(None);
        };
        if let Some(node_id) = node_id {
            *self.on_node.entry(node_id).or_default() += 1;
        }
        if !self.skipped_on_saturated_node {
            self.cursor_before_saturated_skip = Some(subject_id);
        }
        Ok(Some(LeasedItem {
            campaign_id: self.campaign_id,
            subject_kind: header.subject_kind,
            subject_id,
            lease_token,
            attempts: u64::try_from(attempts).unwrap_or(0),
            node_id,
        }))
    }
}

/// The `subject_kind` subjects another campaign holds in flight under a live
/// lease, which this lease must skip: one subject is upgraded by one worker
/// at a time, whichever campaigns name it. The case that needs it is an
/// aborted campaign, whose worker may still be mid-upgrade until its next
/// renewal fails ([`renew_lease`]), while a new campaign for the same source
/// leases the same subjects.
///
/// Read after [`lock_lease_handoff`], which serializes it per subject kind
/// and is taken after the campaign row lock like every leaser takes it, so
/// two campaigns' leases can't both read a subject as free and both take it.
async fn held_by_other_campaigns(
    tx: &mut Tx<'_>,
    campaign_id: CampaignId,
    subject_kind: SubjectKind,
) -> Result<HashSet<uuid::Uuid>, DbError> {
    // Campaigns first, so each one's in-flight items come from the
    // (campaign_id, phase, subject_id) index. A completed campaign has none:
    // completion needs no item in flight, under the lock leasers take.
    let held = sqlx::query_scalar::<_, uuid::Uuid>(sql!(
        "SELECT i.subject_id
         FROM runtime_upgrade_campaigns c
         JOIN runtime_upgrade_items i ON i.campaign_id = c.id AND i.phase = $3
         WHERE c.id <> $1
           AND c.phase <> $4
           AND i.subject_kind = $2
           AND i.lease_expires_at > clock_timestamp()"
    ))
    .bind(campaign_id)
    .bind(subject_kind.as_str())
    .bind(ItemPhase::InFlight.as_str())
    .bind(CampaignPhase::Completed.as_str())
    .fetch_all(tx.into_sqlx())
    .await?;
    Ok(held.into_iter().collect())
}

/// Who takes the lease handoff lock, which decides its mode.
#[derive(Clone, Copy)]
pub(super) enum Handoff {
    /// A lease: exclusive, so leases of one kind serialize with each other
    /// and with renewals.
    Lease,
    /// A renewal: shared, so renewals don't block each other. A renewal
    /// that arrives while a lease waits for the lock queues behind that
    /// lease, though, as Postgres queues a shared request behind a waiting
    /// exclusive one.
    Renewal,
}

/// Take the transaction-scoped advisory lock that hands `subject_kind`'s
/// subjects between campaigns. Leases take it exclusively and renewals
/// shared, so a lease reads another campaign's lease either before a
/// renewal or after the renewal commits, never a renewal that's written but
/// not yet committed.
pub(super) async fn lock_lease_handoff<C>(
    tx: &mut C,
    subject_kind: SubjectKind,
    handoff: Handoff,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let statement = match handoff {
        Handoff::Lease => sql!("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"),
        Handoff::Renewal => {
            sql!("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))")
        }
    };
    sqlx::query(statement)
        .bind(format!("runtime_upgrade_items/lease/{subject_kind}"))
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}

/// Extend `item`'s lease to `lease` from now (clamped as for
/// [`lease_items`]). `false` when the lease is no longer the caller's: it
/// expired on the database clock, it was re-driven, another outcome was
/// recorded, or its campaign finished (an operator aborted it). The caller
/// then stops working on the item.
///
/// A worker renews at a third of its lease, so after an abort it stops
/// at its next renewal attempt, a third of a lease after its last renewal.
/// If that renewal can't reach the database it stops at its own deadline
/// instead, which is never later than the database's lease. Either way it
/// stops before the lease lapses, and until it lapses [`lease_items`] gives
/// the subject to no other campaign.
///
/// Takes the lease handoff lock [`lease_items`] takes, shared, so a lease of
/// the same subject for another campaign waits for the renewal to commit,
/// and then sees the renewed lease. Without it, a renewal whose transaction
/// is still open past the old expiry would be invisible to that lease, and
/// both campaigns would hold the subject once it committed. It takes a share
/// lock on the campaign row first, in the lock order every leaser follows,
/// so it waits out a lease or a phase change of the same campaign and reads
/// whether the campaign has finished exactly. Opens a transaction on `db`.
pub async fn renew_lease(db: &Db, item: &LeasedItem, lease: Duration) -> Result<bool, DbError> {
    let mut tx = db.begin().await?;
    let mut renewing = Renewing { tx: &mut tx, item };
    let renewed = pplx_space_rollout_queue::renew(&mut renewing, lease).await;
    end_transaction(tx, renewed).await
}

/// [`renew_lease`]'s steps.
struct Renewing<'c, 't, 'i> {
    tx: &'c mut Tx<'t>,
    item: &'i LeasedItem,
}

impl RenewStore for Renewing<'_, '_, '_> {
    type Error = DbError;

    async fn lock_unfinished(&mut self) -> Result<bool, DbError> {
        // Shared, so renewals of one campaign don't wait on each other here.
        let unfinished = sqlx::query_scalar::<_, i32>(sql!(
            "SELECT 1
             FROM runtime_upgrade_campaigns
             WHERE id = $1
               AND finished_at IS NULL
             FOR SHARE"
        ))
        .bind(self.item.campaign_id)
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await?;
        Ok(unfinished.is_some())
    }

    async fn lock_handoff(&mut self) -> Result<(), DbError> {
        lock_lease_handoff(self.tx, self.item.subject_kind, Handoff::Renewal).await
    }

    async fn lock_item(&mut self) -> Result<(), DbError> {
        // insert_pending's conflict check, say, locks a row without
        // updating it.
        sqlx::query(sql!(
            "SELECT 1
             FROM runtime_upgrade_items
             WHERE campaign_id = $1
               AND subject_kind = $2
               AND subject_id = $3
             FOR UPDATE"
        ))
        .bind(self.item.campaign_id)
        .bind(self.item.subject_kind.as_str())
        .bind(self.item.subject_id)
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await?;
        Ok(())
    }

    async fn extend(&mut self, lease: Duration) -> Result<bool, DbError> {
        let renewed = sqlx::query(sql!(
            "UPDATE runtime_upgrade_items
             SET lease_expires_at = clock_timestamp() + make_interval(secs => $5)
             WHERE campaign_id = $1
               AND subject_kind = $2
               AND subject_id = $3
               AND phase = $6
               AND lease_token = $4
               AND lease_expires_at > clock_timestamp()"
        ))
        .bind(self.item.campaign_id)
        .bind(self.item.subject_kind.as_str())
        .bind(self.item.subject_id)
        .bind(self.item.lease_token)
        .bind(lease.as_secs_f64())
        .bind(ItemPhase::InFlight.as_str())
        .execute((&mut *self.tx).into_sqlx())
        .await?
        .rows_affected();
        Ok(renewed == 1)
    }
}

/// How a leased item ended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ItemOutcome {
    /// Upgraded, or already on the target.
    Done,
    /// Not upgraded, and not a failure: the subject is gone or no longer
    /// one this campaign moves.
    Skipped(ItemError),
    /// Failed; counts against the failure budget.
    Failed(ItemError),
    /// Not upgraded this time; back to pending for a later lease. The lease
    /// counts as an attempt. The store doesn't cap retries: a caller records
    /// a retry on the item's last attempt ([`LeasedItem::attempts`]) as
    /// [`Self::Failed`] instead.
    Retry(ItemError),
    /// Not attempted: the subject wasn't ready (a sandbox mid-transition,
    /// say). Back to pending, and the lease doesn't count as an attempt.
    Release(ItemError),
}

impl ItemOutcome {
    fn phase(&self) -> ItemPhase {
        match self {
            Self::Done => ItemPhase::Done,
            Self::Skipped(_) => ItemPhase::Skipped,
            Self::Failed(_) => ItemPhase::Failed,
            Self::Retry(_) | Self::Release(_) => ItemPhase::Pending,
        }
    }

    /// Attempts to give back: a release undoes its lease's.
    const fn refunded_attempts(&self) -> i64 {
        match self {
            Self::Release(_) => 1,
            Self::Done | Self::Skipped(_) | Self::Failed(_) | Self::Retry(_) => 0,
        }
    }

    const fn fallback_error(&self) -> Option<&'static str> {
        match self {
            Self::Done => None,
            Self::Skipped(_) => Some("skipped"),
            Self::Failed(_) => Some("failed"),
            Self::Retry(_) => Some("retry"),
            Self::Release(_) => Some("released"),
        }
    }

    /// The error text to store, if any, stripped of internal receipt markers.
    fn error(&self) -> Option<&str> {
        let fb = self.fallback_error()?;
        match self {
            Self::Done => None,
            Self::Skipped(e) | Self::Failed(e) | Self::Retry(e) | Self::Release(e) => {
                e.as_deref().map(|raw| sanitized_outcome_str(raw, fb))
            }
        }
    }
}

/// Record `outcome` for `item` and release its lease, returning the stored
/// [`ItemPhase`] (`Some(ItemPhase::Done)` when a committed
/// `sandbox_memory_drops` or `sandbox_force_restarts` receipt promotes the
/// outcome, or `Some(ItemPhase::Pending)` when an unresolved
/// `sandbox_force_restarts` starting/cleanup claim holds a `Failed` outcome),
/// or `None` when the lease is no longer the caller's.
pub async fn finish_item_phase(
    executor: impl Executor<'_>,
    item: &LeasedItem,
    outcome: &ItemOutcome,
) -> Result<Option<ItemPhase>, DbError> {
    let fr = force_restart_errors(outcome);
    let pm = partial_move_error(outcome);
    let ur = unstarted_release_error(outcome);
    let sf = matches!(outcome, ItemOutcome::Skipped(_) | ItemOutcome::Failed(_));
    let sets_started = matches!(outcome, ItemOutcome::Done);
    let is_failed = matches!(outcome, ItemOutcome::Failed(_));
    let is_skipped = matches!(outcome, ItemOutcome::Skipped(_));
    let is_retry_or_failed = matches!(outcome, ItemOutcome::Retry(_) | ItemOutcome::Failed(_));
    let preserve_target_receipt = pm.as_ref().and_then(ItemError::as_deref).is_some_and(|s| {
        !(TARGET_RECEIPT_EXACT.contains(&s)
            || TARGET_RECEIPT_PREFIXES.iter().any(|p| s.starts_with(p)))
    });
    let downgrade_settled_receipt = pm.as_ref().and_then(ItemError::as_deref).is_some_and(|s| {
        STARTING_RECEIPT_EXACT.contains(&s)
            || STARTING_RECEIPT_PREFIXES.iter().any(|p| s.starts_with(p))
    });
    static FINISH_ITEM_SQL: LazyLock<String> = LazyLock::new(|| {
        let eb = "(CASE WHEN starts_with(last_error, $10) THEN substr(last_error, char_length($10) + 1) ELSE last_error END)";
        sql!(format!(
            "UPDATE runtime_upgrade_items
             SET phase = CASE
                     WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $30) THEN CASE
                         WHEN {eb} = $34 OR starts_with({eb}, $35) THEN $15
                         WHEN $28 AND ({eb} = $36 OR starts_with({eb}, $37)
                                       OR starts_with({eb}, $40) OR starts_with({eb}, $41)) THEN $42
                         ELSE $5
                     END
                     WHEN $16 AND (last_error = $9 OR starts_with(last_error, $10))
                      AND EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14)
                     THEN $15 ELSE $5 END,
                 started = CASE
                     WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $30) THEN CASE
                         WHEN {eb} = $34 OR starts_with({eb}, $35) THEN TRUE
                         WHEN last_error IS NULL OR starts_with(last_error, $12) THEN $27
                         WHEN $29 THEN FALSE
                         WHEN $28 THEN (last_error = $9 OR starts_with(last_error, $10)
                                        OR {eb} = $36 OR starts_with({eb}, $37)
                                        OR starts_with({eb}, $40) OR starts_with({eb}, $41))
                         ELSE TRUE
                     END
                     WHEN $28 THEN COALESCE(
                         (last_error IS NOT NULL AND (
                             last_error = $9
                             OR starts_with(last_error, $10)
                             OR last_error = ANY($21)
                             OR EXISTS (SELECT 1 FROM unnest($22::text[]) p WHERE starts_with(last_error, p))
                         ))
                         OR ($6 IS NOT NULL AND (
                             $6 = ANY($21)
                             OR EXISTS (SELECT 1 FROM unnest($22::text[]) p WHERE starts_with($6, p))
                         )),
                         FALSE
                     )
                     WHEN $29 THEN COALESCE(
                         $16 AND last_error IS NOT NULL AND (last_error = $9 OR starts_with(last_error, $10))
                             AND EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14),
                         FALSE
                     )
                     WHEN $8 > 0 AND attempts > $8 AND (last_error IS NULL OR starts_with(last_error, $12)) THEN FALSE
                     WHEN $18 THEN COALESCE(
                         $6 IS NOT NULL
                         OR (last_error IS NOT NULL AND (
                             last_error = $9
                             OR starts_with(last_error, $10)
                             OR starts_with(last_error, $12)
                             OR last_error = ANY($21)
                             OR EXISTS (SELECT 1 FROM unnest($22::text[]) p WHERE starts_with(last_error, p))
                         ))
                         OR EXISTS (
                             SELECT 1 FROM runtime_upgrade_campaigns c
                             WHERE c.id = $1 AND (c.phase = $19 OR (c.phase = $20 AND NOT EXISTS (
                                 SELECT 1 FROM runtime_upgrade_items d WHERE d.campaign_id = $1 AND d.phase = $15)))),
                         FALSE
                     )
                     ELSE COALESCE(
                         started
                         OR $27
                         OR ($8 > 0 AND attempts > $8 AND last_error IS NOT NULL AND NOT starts_with(last_error, $12))
                         OR ($16 AND last_error IS NOT NULL AND (last_error = $9 OR starts_with(last_error, $10))
                             AND EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14))
                         OR ($11 IS NOT NULL AND last_error IS NOT NULL
                             AND (last_error = $9
                                  OR starts_with(last_error, $10)
                                  OR last_error = ANY($21)
                                  OR EXISTS (SELECT 1 FROM unnest($22::text[]) p WHERE starts_with(last_error, p)))),
                         FALSE
                     )
                 END,
                 last_error = CASE
                     WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $30) THEN CASE
                         WHEN last_error IS NULL OR starts_with(last_error, $12) THEN $31
                         WHEN {eb} = $34 OR starts_with({eb}, $35) THEN NULL
                         WHEN starts_with({eb}, $40)
                         THEN left($41 || COALESCE(NULLIF(substr({eb}, char_length($40) + 1), ''), $45), $44)
                         WHEN starts_with({eb}, $41) THEN {eb}
                         WHEN $28 AND starts_with({eb}, $38)
                         THEN COALESCE(NULLIF(substr({eb}, char_length($38) + 1), ''), $32)
                         WHEN $28 AND starts_with({eb}, $39)
                         THEN COALESCE(NULLIF(substr({eb}, char_length($39) + 1), ''), $32)
                         WHEN NOT $28 AND starts_with({eb}, $38)
                         THEN left($41 || COALESCE(NULLIF(substr({eb}, char_length($38) + 1), ''), $45), $44)
                         WHEN NOT $28 AND starts_with({eb}, $39)
                         THEN left($41 || COALESCE(NULLIF(substr({eb}, char_length($39) + 1), ''), $45), $44)
                         WHEN $33 IS NOT NULL AND ({eb} = $36 OR starts_with({eb}, $37)) THEN $33
                         WHEN ($28 OR $8 > 0) AND $11 IS NOT NULL AND (last_error = $9 OR starts_with(last_error, $10)) THEN $11
                         ELSE $32
                     END
                     WHEN $16 AND (last_error = $9 OR starts_with(last_error, $10))
                      AND EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14) THEN NULL
                     WHEN ($23 AND (last_error = ANY($21) OR EXISTS (SELECT 1 FROM unnest($22::text[]) p WHERE starts_with(last_error, p))))
                       OR ($24 AND (last_error = ANY($25) OR EXISTS (SELECT 1 FROM unnest($26::text[]) p WHERE starts_with(last_error, p)))) THEN last_error
                     WHEN $11 IS NOT NULL AND (last_error = $9 OR starts_with(last_error, $10)) THEN $11
                     WHEN $8 > 0 AND attempts > $8 AND (last_error IS NULL OR starts_with(last_error, $12)) THEN $13
                     WHEN $8 > 0 AND $6 IS NULL AND attempts > $8 AND last_error IS NOT NULL AND NOT starts_with(last_error, $12) THEN last_error
                     WHEN last_error IS NOT NULL AND starts_with(last_error, $12) THEN COALESCE($6, $17)
                     WHEN $18 AND $6 IS NULL AND EXISTS (
                         SELECT 1 FROM runtime_upgrade_campaigns c
                         WHERE c.id = $1 AND (c.phase = $19 OR (c.phase = $20 AND NOT EXISTS (
                             SELECT 1 FROM runtime_upgrade_items d WHERE d.campaign_id = $1 AND d.phase = $15)))) THEN $17
                     ELSE $6 END,
                 attempts = GREATEST(
                     attempts - CASE
                         WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $30) THEN CASE
                             WHEN {eb} = $34 THEN 0
                             WHEN starts_with({eb}, $35) THEN 1
                             WHEN starts_with({eb}, $40) OR starts_with({eb}, $38) THEN 0
                             WHEN $8 > 0 THEN $8
                             WHEN $43 AND (starts_with({eb}, $37) OR starts_with({eb}, $39) OR starts_with({eb}, $41)) THEN 1
                             ELSE 0
                         END
                         ELSE $8
                     END,
                     0
                 ),
                 lease_token = NULL, lease_expires_at = NULL
             WHERE campaign_id = $1 AND subject_kind = $2 AND subject_id = $3 AND phase = $7 AND lease_token = $4
             RETURNING phase"
        ))
    });
    let stored = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(FINISH_ITEM_SQL.as_str()))
        .bind(item.campaign_id)
        .bind(item.subject_kind.as_str())
        .bind(item.subject_id)
        .bind(item.lease_token)
        .bind(outcome.phase().as_str())
        .bind(outcome.error())
        .bind(ItemPhase::InFlight.as_str())
        .bind(outcome.refunded_attempts())
        .bind(RUN_STARTED)
        .bind(STARTED_HOLD_PREFIX)
        .bind(pm.as_ref().and_then(ItemError::as_deref))
        .bind(UNSTARTED_PREFIX)
        .bind(ur.as_ref().and_then(ItemError::as_deref))
        .bind(CampaignKind::SandboxMemoryDrops.as_str())
        .bind(ItemPhase::Done.as_str())
        .bind(sf)
        .bind(outcome.fallback_error())
        .bind(matches!(outcome, ItemOutcome::Retry(_)))
        .bind(CampaignPhase::Canary.as_str())
        .bind(CampaignPhase::Paused.as_str())
        .bind(TARGET_RECEIPT_EXACT)
        .bind(TARGET_RECEIPT_PREFIXES)
        .bind(preserve_target_receipt)
        .bind(downgrade_settled_receipt)
        .bind(NODELESS_RECEIPT_EXACT)
        .bind(NODELESS_RECEIPT_PREFIXES)
        .bind(sets_started)
        .bind(is_failed)
        .bind(is_skipped)
        .bind(CampaignKind::SandboxForceRestarts.as_str())
        .bind(fr.unstarted.as_ref().and_then(ItemError::as_deref))
        .bind(fr.started.as_ref().and_then(ItemError::as_deref))
        .bind(fr.target_starting.as_ref().and_then(ItemError::as_deref))
        .bind(TARGET_START_SETTLED)
        .bind(TARGET_START_SETTLED_PREFIX)
        .bind(TARGET_STARTING)
        .bind(TARGET_STARTING_PREFIX)
        .bind(TARGET_START_FAILED_PREFIX)
        .bind(TARGET_START_FAILED_RECOVERY_PREFIX)
        .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
        .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
        .bind(ItemPhase::Pending.as_str())
        .bind(is_retry_or_failed)
        .bind(ItemError::MAX_CHARS as i32)
        .bind("failed")
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(stored.map(|p| p.parse::<ItemPhase>().unwrap_or_else(|_| outcome.phase())))
}

/// Record `outcome` for `item` and release its lease (`false` if lost); see [`finish_item_phase`].
pub async fn finish_item(
    executor: impl Executor<'_>,
    item: &LeasedItem,
    outcome: &ItemOutcome,
) -> Result<bool, DbError> {
    Ok(finish_item_phase(executor, item, outcome).await?.is_some())
}

/// Re-drive `campaign_id`'s items stuck `in_flight` past their lease: back to
/// pending, to `done` when a final-attempt `sandbox_memory_drops` item already
/// committed its drop receipt or a `sandbox_force_restarts` item already
/// settled its target start receipt, or to failed after `max_attempts` leases
/// (unless a `sandbox_force_restarts` item still holds an unresolved starting
/// or post-failure cleanup claim).
pub async fn redrive_expired(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
    max_attempts: u64,
) -> Result<RedriveReport, DbError> {
    let pme = ItemError::new(format!("{STARTED_HOLD_PREFIX}{LEASE_EXPIRED}"));
    let unstarted_expired = ItemError::new(format!("{UNSTARTED_PREFIX}{LEASE_EXPIRED}"));
    let target_starting_expired =
        ItemError::new(format!("{TARGET_STARTING_PREFIX}{LEASE_EXPIRED}"));
    static REDRIVE_EXPIRED_SQL: LazyLock<String> = LazyLock::new(|| {
        let eb = "(CASE WHEN starts_with(last_error, $8) THEN substr(last_error, char_length($8) + 1) ELSE last_error END)";
        sql!(format!(
            "UPDATE runtime_upgrade_items
             SET phase = CASE
                     WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14) THEN CASE
                         WHEN {eb} = $17 OR starts_with({eb}, $18) THEN $11
                         WHEN {eb} = $19 OR starts_with({eb}, $20)
                           OR starts_with({eb}, $24) OR starts_with({eb}, $25) THEN $4
                         WHEN starts_with({eb}, $22) OR starts_with({eb}, $23) THEN $3
                         WHEN attempts >= $2 THEN $3
                         ELSE $4
                     END
                     WHEN attempts >= $2 AND (last_error = $7 OR starts_with(last_error, $8))
                      AND EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $10) THEN $11
                     WHEN attempts >= $2 THEN $3 ELSE $4 END,
                 last_error = CASE
                     WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14) THEN CASE
                         WHEN last_error IS NULL OR starts_with(last_error, $15) THEN $16
                         WHEN {eb} = $17 OR starts_with({eb}, $18) THEN NULL
                         WHEN {eb} = $19 OR starts_with({eb}, $20) THEN $21
                         WHEN starts_with({eb}, $24)
                         THEN left($25 || COALESCE(NULLIF(substr({eb}, char_length($24) + 1), ''), $5), $26)
                         WHEN starts_with({eb}, $25) THEN {eb}
                         WHEN starts_with({eb}, $22)
                         THEN COALESCE(NULLIF(substr({eb}, char_length($22) + 1), ''), $5)
                         WHEN starts_with({eb}, $23)
                         THEN COALESCE(NULLIF(substr({eb}, char_length($23) + 1), ''), $5)
                         ELSE $5
                     END
                     WHEN attempts >= $2 AND (last_error = $7 OR starts_with(last_error, $8))
                      AND EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $10) THEN NULL
                     WHEN last_error = ANY($12)
                       OR EXISTS (SELECT 1 FROM unnest($13::text[]) p WHERE starts_with(last_error, p)) THEN last_error
                     WHEN last_error = $7 OR starts_with(last_error, $8) THEN $9 ELSE $5 END,
                 started = CASE
                     WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14) THEN CASE
                         WHEN last_error IS NULL OR starts_with(last_error, $15) THEN FALSE
                         WHEN {eb} = $17 OR starts_with({eb}, $18)
                           OR {eb} = $19 OR starts_with({eb}, $20)
                           OR starts_with({eb}, $24) OR starts_with({eb}, $25) THEN TRUE
                         WHEN starts_with({eb}, $22) OR starts_with({eb}, $23) OR attempts >= $2 THEN FALSE
                         ELSE TRUE
                     END
                     WHEN attempts >= $2
                      AND NOT (last_error IS NOT NULL AND (
                          last_error = $7
                          OR starts_with(last_error, $8)
                          OR last_error = ANY($12)
                          OR EXISTS (SELECT 1 FROM unnest($13::text[]) p WHERE starts_with(last_error, p))
                      )) THEN FALSE
                     ELSE TRUE END,
                 attempts = CASE
                     WHEN EXISTS (SELECT 1 FROM runtime_upgrade_campaigns WHERE id = $1 AND kind = $14)
                      AND (starts_with({eb}, $18) OR starts_with({eb}, $20)
                           OR starts_with({eb}, $23) OR starts_with({eb}, $25))
                     THEN GREATEST(attempts - 1, 0)
                     ELSE attempts
                 END,
                 lease_token = NULL, lease_expires_at = NULL
             WHERE campaign_id = $1 AND phase = $6 AND lease_expires_at <= clock_timestamp()
             RETURNING phase"
        ))
    });
    let phases = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(REDRIVE_EXPIRED_SQL.as_str()))
        .bind(campaign_id)
        .bind(i64::try_from(max_attempts).unwrap_or(i64::MAX))
        .bind(ItemPhase::Failed.as_str())
        .bind(ItemPhase::Pending.as_str())
        .bind(LEASE_EXPIRED)
        .bind(ItemPhase::InFlight.as_str())
        .bind(RUN_STARTED)
        .bind(STARTED_HOLD_PREFIX)
        .bind(pme.as_deref())
        .bind(CampaignKind::SandboxMemoryDrops.as_str())
        .bind(ItemPhase::Done.as_str())
        .bind(TARGET_RECEIPT_EXACT)
        .bind(TARGET_RECEIPT_PREFIXES)
        .bind(CampaignKind::SandboxForceRestarts.as_str())
        .bind(UNSTARTED_PREFIX)
        .bind(unstarted_expired.as_deref())
        .bind(TARGET_START_SETTLED)
        .bind(TARGET_START_SETTLED_PREFIX)
        .bind(TARGET_STARTING)
        .bind(TARGET_STARTING_PREFIX)
        .bind(target_starting_expired.as_deref())
        .bind(TARGET_START_FAILED_PREFIX)
        .bind(TARGET_START_FAILED_RECOVERY_PREFIX)
        .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
        .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
        .bind(ItemError::MAX_CHARS as i32)
        .fetch_all(executor.into_sqlx())
        .await?;
    let count = |p: ItemPhase| phases.iter().filter(|s| s.as_str() == p.as_str()).count() as u64;
    Ok(RedriveReport {
        requeued: count(ItemPhase::Pending),
        failed: count(ItemPhase::Failed),
        done: count(ItemPhase::Done),
    })
}

/// Return the in-flight items of finished campaigns whose leases lapsed to
/// pending, as [`redrive_expired`] does for an unfinished one. Only an
/// aborted campaign can have one: completion needs no item in flight. An aborted
/// campaign keeps an item in flight until its worker's lease lapses, so no
/// other campaign leases the subject while that worker may still be on it
/// ([`lease_items`]); this tidies up after. Returns how many it released.
pub async fn release_lapsed_in_finished(executor: impl Executor<'_>) -> Result<u64, DbError> {
    let partial_move_expired = ItemError::new(format!("{STARTED_HOLD_PREFIX}{LEASE_EXPIRED}"));
    let unstarted_expired = ItemError::new(format!("{UNSTARTED_PREFIX}{LEASE_EXPIRED}"));
    let target_started_expired =
        ItemError::new(format!("{TARGET_START_SETTLED_PREFIX}{LEASE_EXPIRED}"));
    let target_starting_expired =
        ItemError::new(format!("{TARGET_STARTING_PREFIX}{LEASE_EXPIRED}"));
    static RELEASE_LAPSED_SQL: LazyLock<String> = LazyLock::new(|| {
        let eb = "(CASE WHEN starts_with(last_error, $6) THEN substr(last_error, char_length($6) + 1) ELSE last_error END)";
        sql!(format!(
            "UPDATE runtime_upgrade_items
             SET phase = $2,
                 last_error = CASE
                     WHEN EXISTS (
                         SELECT 1
                         FROM runtime_upgrade_campaigns
                         WHERE id = runtime_upgrade_items.campaign_id
                           AND kind = $10
                     ) THEN CASE
                         WHEN last_error IS NULL OR starts_with(last_error, $11) THEN $12
                         WHEN {eb} = $13 OR starts_with({eb}, $14) THEN $15
                         WHEN {eb} = $16 OR starts_with({eb}, $17) THEN $18
                         WHEN starts_with({eb}, $19)
                         THEN left($20 || COALESCE(NULLIF(substr({eb}, char_length($19) + 1), ''), $3), $21)
                         WHEN starts_with({eb}, $20) THEN {eb}
                         ELSE $3
                     END
                     WHEN last_error = ANY($8)
                       OR EXISTS (SELECT 1 FROM unnest($9::text[]) p WHERE starts_with(last_error, p)) THEN last_error
                     WHEN last_error = $5 OR starts_with(last_error, $6) THEN $7 ELSE $3 END,
                 started = CASE
                     WHEN EXISTS (
                         SELECT 1
                         FROM runtime_upgrade_campaigns
                         WHERE id = runtime_upgrade_items.campaign_id
                           AND kind = $10
                     ) AND (last_error IS NULL OR starts_with(last_error, $11)) THEN FALSE
                     ELSE TRUE
                 END,
                 lease_token = NULL,
                 lease_expires_at = NULL
             WHERE phase = $1
               AND lease_expires_at <= clock_timestamp()
               AND campaign_id IN (
                   SELECT id
                   FROM runtime_upgrade_campaigns
                   WHERE phase = $4)"
        ))
    });
    Ok(
        sqlx::query(sqlx::AssertSqlSafe(RELEASE_LAPSED_SQL.as_str()))
            .bind(ItemPhase::InFlight.as_str())
            .bind(ItemPhase::Pending.as_str())
            .bind(LEASE_EXPIRED)
            .bind(CampaignPhase::Aborted.as_str())
            .bind(RUN_STARTED)
            .bind(STARTED_HOLD_PREFIX)
            .bind(partial_move_expired.as_deref())
            .bind(TARGET_RECEIPT_EXACT)
            .bind(TARGET_RECEIPT_PREFIXES)
            .bind(CampaignKind::SandboxForceRestarts.as_str())
            .bind(UNSTARTED_PREFIX)
            .bind(unstarted_expired.as_deref())
            .bind(TARGET_START_SETTLED)
            .bind(TARGET_START_SETTLED_PREFIX)
            .bind(target_started_expired.as_deref())
            .bind(TARGET_STARTING)
            .bind(TARGET_STARTING_PREFIX)
            .bind(target_starting_expired.as_deref())
            .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
            .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
            .bind(ItemError::MAX_CHARS as i32)
            .execute(executor.into_sqlx())
            .await?
            .rows_affected(),
    )
}
