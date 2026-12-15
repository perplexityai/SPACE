//! Item verbs: recording a driver's subjects, leasing them under a
//! campaign's pacing, and recording outcomes under the lease. Leasing and
//! renewal run the steps of [`pplx_space_rollout_queue::claim`] and
//! [`pplx_space_rollout_queue::renew`] on these tables; what differs by kind
//! is where each subject is ([`crate::kinds::Placement`]).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_rollout_queue::{
    Candidates, ClaimStore, FailedItems, LEASE_EXPIRED, Pacing, RedriveReport, RenewStore,
};
use pplx_space_sql_locator::sql;

use crate::kinds::Placement;
use crate::placement::{self, NoPublishingNodes, Placed, PublishingNodes};
use crate::{
    CampaignId, CampaignKind, CampaignPhase, ItemPhase, SubjectKind, count, end_transaction, stored,
};

/// Record `subject_ids` as pending items of `campaign_id`, of the subject
/// kind its kind names. An item that was skipped is pending again while it
/// has leases left of `max_attempts`, keeping its count, so a subject the
/// driver keeps declining is dispatched a bounded number of times. Items in
/// any other phase are left alone. Inserts nothing unless the campaign is
/// unfinished, which it locks for the insert so a concurrent completion
/// can't finish it under new items. Returns how many items were added or
/// made pending again. Opens a transaction on `db`.
pub async fn insert_pending(
    db: &Db,
    campaign_id: CampaignId,
    subject_ids: &[uuid::Uuid],
    max_attempts: u64,
) -> Result<u64, LeaseError> {
    if subject_ids.is_empty() {
        return Ok(0);
    }
    let mut tx = db.begin().await?;
    let inserted = insert_pending_in(&mut tx, campaign_id, subject_ids, max_attempts).await;
    end_transaction(tx, inserted).await
}

async fn insert_pending_in(
    tx: &mut Tx<'_>,
    campaign_id: CampaignId,
    subject_ids: &[uuid::Uuid],
    max_attempts: u64,
) -> Result<u64, LeaseError> {
    let kind = sqlx::query_scalar::<_, String>(sql!(
        "SELECT kind
         FROM rollout_campaigns
         WHERE id = $1
           AND finished_at IS NULL
         FOR SHARE"
    ))
    .bind(campaign_id)
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some(kind) = kind else {
        return Ok(0);
    };
    let subject_kind = kind.parse::<CampaignKind>()?.subject_kind();
    Ok(sqlx::query(sql!(
        "INSERT INTO rollout_campaign_items (campaign_id, subject_kind, subject_id, phase)
         SELECT DISTINCT $1, $2, subject_id, $4
         FROM unnest($3::uuid[]) AS subject_id
         ON CONFLICT (campaign_id, subject_kind, subject_id) DO UPDATE
         SET phase = EXCLUDED.phase,
             last_error = NULL
         WHERE rollout_campaign_items.phase = $5
           AND rollout_campaign_items.attempts < $6"
    ))
    .bind(campaign_id)
    .bind(subject_kind.as_str())
    .bind(subject_ids)
    .bind(ItemPhase::Pending.as_str())
    .bind(ItemPhase::Skipped.as_str())
    .bind(stored(max_attempts))
    .execute(tx.into_sqlx())
    .await
    .map_err(DbError::from)?
    .rows_affected())
}

/// One item leased to the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeasedItem {
    pub campaign_id: CampaignId,
    pub kind: CampaignKind,
    pub subject_kind: SubjectKind,
    /// The template release, sandbox or node id, as `subject_kind` says.
    pub subject_id: uuid::Uuid,
    /// The token the outcome must be recorded under.
    pub lease_token: uuid::Uuid,
    /// Leases taken on this item so far, this one included.
    pub attempts: u64,
    /// Whether an earlier lease began real work on the item
    /// ([`mark_started`]).
    pub started: bool,
    /// The node the subject is on, for a node-placed kind, if it has one.
    pub node_id: Option<NodeId>,
}

#[derive(Debug, thiserror::Error)]
pub enum LeaseError {
    #[error(
        "{0} campaigns place subjects on their publishing nodes; lease them with lease_items_placed"
    )]
    NoPublishingNodes(CampaignKind),
    #[error(transparent)]
    UnknownValue(#[from] crate::UnknownValue),
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Lease pending items of `campaign_id` for `lease` (clamped to 1 second
/// through [`MAX_LEASE`](crate::MAX_LEASE)), up to the campaign's pacing:
///
/// * nothing unless the campaign is in `canary` or `rolling` and its failed
///   items haven't reached its failure budget;
/// * in `canary`, one item at a time, a started one first, and nothing once
///   one is done: the canary then waits for an operator's resume;
/// * at most `max_in_flight_per_cluster` items in flight in all, counting
///   those already leased;
/// * for a node-placed kind, at most `max_in_flight_per_node` in flight on
///   any node, and only on an eligible node ([`Placed::Node`]);
/// * never a subject another unfinished or aborted campaign holds in flight
///   under a live lease; the item stays pending until that lease lapses.
///
/// Each call reads at most `scan_limit` pending items as a ring in
/// `subject_id` order from just after `*after`, and leaves `*after` at the
/// last of them it got to. In `canary` it reads up to `scan_limit` started
/// items the same way first, and while any are pending the cursor walks
/// them, so an eligible one behind ones that can't lease is reached too. So items that can't lease, on a node that
/// isn't eligible or one at its cap, or a subject another campaign holds,
/// hold the scan back for one call, not for good: the next starts past
/// them. Start with `None` and pass the same cursor to every call for the
/// campaign. Each lease runs
/// from the moment it's written (`clock_timestamp()`), not from the
/// transaction's start.
///
/// Locks the campaign row for the whole lease, so concurrent leasers are
/// serialized and a pause committed first is seen, and then the lease
/// handoff lock of the campaign's subject kind, which renewals of that kind
/// take shared. Opens a transaction on `db`.
///
/// A kind placed on publishing nodes needs the caller's reading of them:
/// [`lease_items_placed`]. Here it's an error, whatever else would stop the
/// lease.
///
/// In-flight items of a finished campaign stay in flight until
/// [`redrive_expired`] moves them, so a reconciler runs it on aborted
/// campaigns too.
pub async fn lease_items(
    db: &Db,
    campaign_id: CampaignId,
    after: &mut Option<uuid::Uuid>,
    lease: Duration,
    scan_limit: u32,
) -> Result<Vec<LeasedItem>, LeaseError> {
    lease_in(
        db,
        campaign_id,
        &mut NoPublishingNodes,
        false,
        after,
        lease,
        scan_limit,
    )
    .await
}

/// [`lease_items`] with `publishing` placing a sandbox kind's subjects.
pub async fn lease_items_placed<P: PublishingNodes>(
    db: &Db,
    campaign_id: CampaignId,
    publishing: &mut P,
    after: &mut Option<uuid::Uuid>,
    lease: Duration,
    scan_limit: u32,
) -> Result<Vec<LeasedItem>, LeaseError> {
    lease_in(db, campaign_id, publishing, true, after, lease, scan_limit).await
}

async fn lease_in<P: PublishingNodes>(
    db: &Db,
    campaign_id: CampaignId,
    publishing: &mut P,
    has_publishing: bool,
    after: &mut Option<uuid::Uuid>,
    lease: Duration,
    scan_limit: u32,
) -> Result<Vec<LeasedItem>, LeaseError> {
    let mut tx = db.begin().await?;
    let mut claiming = Claiming {
        tx: &mut tx,
        campaign_id,
        publishing,
        has_publishing,
        on_node: HashMap::new(),
        after: *after,
        held: HashSet::new(),
        scan: Scan::default(),
    };
    let leased = pplx_space_rollout_queue::claim(&mut claiming, lease, scan_limit).await;
    let next = claiming.scan.next();
    let leased = end_transaction(tx, leased).await?;
    if let Some(next) = next {
        *after = Some(next);
    }
    Ok(leased)
}

/// [`ClaimStore::held_elsewhere`]' statement: the subjects of one kind
/// other unfinished or aborted campaigns hold under a live lease. A
/// completed campaign holds none: completion needs no item in flight. It
/// reads in-flight items only, whichever index the planner walks for them,
/// so its cost follows the subjects in flight, not the pending ones.
pub(crate) const HELD_ELSEWHERE: &str = sql!(
    "SELECT i.subject_id
     FROM rollout_campaigns c
     JOIN rollout_campaign_items i ON i.campaign_id = c.id AND i.phase = $3
     WHERE c.id <> $1
       AND c.phase <> $4
       AND i.subject_kind = $2
       AND i.lease_expires_at > clock_timestamp()"
);

/// [`ClaimStore::candidates`]' statement. Each row is a subject and its
/// branch: [`IN_FLIGHT`], [`STARTED`] (a canary's started pending items,
/// from the `(campaign_id, phase, started, subject_id)` index) or [`RING`]
/// (the other pending items, from the `(campaign_id, phase, subject_id)`
/// index). Each pending branch reads from `$6` on and then wraps, in two
/// indexed walks in `subject_id` order under a `LIMIT`, so none sorts the
/// campaign's pending items, however many there are.
pub(crate) const CANDIDATES: &str = sql!(
    "(SELECT subject_id, 0::smallint
      FROM rollout_campaign_items
      WHERE campaign_id = $1
        AND phase = $2)
     UNION ALL
     (SELECT subject_id, 1::smallint
      FROM ((SELECT subject_id
             FROM rollout_campaign_items
             WHERE campaign_id = $1
               AND phase = $3
               AND started
               AND $5
               AND subject_id > $6
             ORDER BY subject_id
             LIMIT $4)
            UNION ALL
            (SELECT subject_id
             FROM rollout_campaign_items
             WHERE campaign_id = $1
               AND phase = $3
               AND started
               AND $5
               AND subject_id <= $6
             ORDER BY subject_id
             LIMIT $4)) started
      ORDER BY subject_id <= $6, subject_id
      LIMIT $4)
     UNION ALL
     (SELECT subject_id, 2::smallint
      FROM ((SELECT subject_id
             FROM rollout_campaign_items
             WHERE campaign_id = $1
               AND phase = $3
               AND subject_id > $6
               AND NOT ($5 AND started)
             ORDER BY subject_id
             LIMIT $4)
            UNION ALL
            (SELECT subject_id
             FROM rollout_campaign_items
             WHERE campaign_id = $1
               AND phase = $3
               AND subject_id <= $6
               AND NOT ($5 AND started)
             ORDER BY subject_id
             LIMIT $4)) ring
      ORDER BY subject_id <= $6, subject_id
      LIMIT $4)"
);
const IN_FLIGHT: i16 = 0;
const STARTED: i16 = 1;
const RING: i16 = 2;

/// How far one lease's walk of the pending ring got, for the next.
#[derive(Default)]
struct Scan {
    /// The pending items the cursor walks, a canary's started ones while
    /// any are pending and the rest otherwise, and the last of them read in
    /// ring order.
    ring: HashSet<uuid::Uuid>,
    read_last: Option<uuid::Uuid>,
    /// Whether any item read could lease: on no node or an eligible one,
    /// and not held by another campaign.
    any_leasable: bool,
    /// The last ring item offered to [`ClaimStore::claim`]. The claim stops
    /// offering once the campaign is at its cluster cap, so items after it
    /// weren't considered.
    offered_last: Option<uuid::Uuid>,
}

impl Scan {
    /// Where the next lease starts: past the last item this one considered,
    /// or past all it read if none of them could lease. `None` leaves the
    /// cursor where it was.
    fn next(&self) -> Option<uuid::Uuid> {
        self.offered_last.or(if self.any_leasable {
            None
        } else {
            self.read_last
        })
    }
}

/// [`lease_items`]'s steps. The shared claim paces by the cluster cap; the
/// per-node cap is this store's, applied in [`ClaimStore::claim`].
///
/// `'c` is how long the borrow of the transaction lasts and `'t` the
/// transaction's own lifetime: a struct that holds a reference names both.
struct Claiming<'c, 't, 'p, P> {
    tx: &'c mut Tx<'t>,
    campaign_id: CampaignId,
    publishing: &'p mut P,
    has_publishing: bool,
    /// Items in flight on each node, counting those this lease takes.
    on_node: HashMap<NodeId, u64>,
    /// Where the walk of the pending ring starts ([`lease_items`]). `None`
    /// reads as the nil UUID, `Uuid`'s default, which sorts before every
    /// subject.
    after: Option<uuid::Uuid>,
    /// The subjects other campaigns hold, as [`ClaimStore::held_elsewhere`]
    /// read them just before [`ClaimStore::candidates`].
    held: HashSet<uuid::Uuid>,
    scan: Scan,
}

/// What [`lease_items`] read of the campaign under its lock that it needs
/// after.
struct LeaseHeader {
    kind: CampaignKind,
    canary: bool,
    per_node: u64,
}

impl<P: PublishingNodes> FailedItems for Claiming<'_, '_, '_, P> {
    type Error = LeaseError;

    async fn failed(&mut self) -> Result<u64, LeaseError> {
        Ok(crate::phase::count_failed(self.tx, self.campaign_id).await?)
    }
}

impl<P: PublishingNodes> ClaimStore for Claiming<'_, '_, '_, P> {
    type Header = LeaseHeader;
    type Subject = uuid::Uuid;
    type Placement = Placed;
    type Claimed = LeasedItem;

    async fn lock_leasable(&mut self) -> Result<Option<(LeaseHeader, Pacing)>, LeaseError> {
        let row = sqlx::query_as::<_, (String, bool, i64, i64, i64)>(sql!(
            "SELECT kind, phase = $2, max_in_flight_per_node, max_in_flight_per_cluster,
                    failure_budget
             FROM rollout_campaigns
             WHERE id = $1
               AND phase = ANY($3)
             FOR UPDATE"
        ))
        .bind(self.campaign_id)
        .bind(CampaignPhase::Canary.as_str())
        .bind(CampaignPhase::leasing())
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        let Some((kind, canary, per_node, per_cluster, failure_budget)) = row else {
            return Ok(None);
        };
        let kind: CampaignKind = kind.parse()?;
        if kind.placement() == Placement::PublishingNode && !self.has_publishing {
            return Err(LeaseError::NoPublishingNodes(kind));
        }
        Ok(Some((
            LeaseHeader {
                kind,
                canary,
                per_node: count(per_node),
            },
            Pacing {
                canary,
                per_header: count(per_cluster),
                failure_budget: count(failure_budget),
            },
        )))
    }

    async fn canary_progress(&mut self) -> Result<(bool, u64), LeaseError> {
        let (done, in_flight) = sqlx::query_as::<_, (bool, i64)>(sql!(
            "SELECT coalesce(bool_or(phase = $2), false), count(*) FILTER (WHERE phase = $3)
             FROM rollout_campaign_items
             WHERE campaign_id = $1
               AND phase = ANY(ARRAY[$2, $3])"
        ))
        .bind(self.campaign_id)
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::InFlight.as_str())
        .fetch_one((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        Ok((done, count(in_flight)))
    }

    async fn lock_handoff(&mut self, header: &LeaseHeader) -> Result<(), LeaseError> {
        Ok(lock_lease_handoff(self.tx, header.kind.subject_kind(), Handoff::Lease).await?)
    }

    async fn held_elsewhere(
        &mut self,
        header: &LeaseHeader,
    ) -> Result<HashSet<uuid::Uuid>, LeaseError> {
        let held = sqlx::query_scalar::<_, uuid::Uuid>(HELD_ELSEWHERE)
            .bind(self.campaign_id)
            .bind(header.kind.subject_kind().as_str())
            .bind(ItemPhase::InFlight.as_str())
            .bind(CampaignPhase::Completed.as_str())
            .fetch_all((&mut *self.tx).into_sqlx())
            .await
            .map_err(DbError::from)?;
        let held: HashSet<uuid::Uuid> = held.into_iter().collect();
        // The shared claim skips these itself; `candidates` needs them too,
        // so a page of held subjects moves the cursor on.
        self.held.clone_from(&held);
        Ok(held)
    }

    async fn candidates(
        &mut self,
        header: &LeaseHeader,
        scan_limit: u32,
    ) -> Result<Candidates<uuid::Uuid, Placed>, LeaseError> {
        // One statement: the in-flight items, a canary's started items, then
        // the pending ring from just past the cursor.
        let rows = sqlx::query_as::<_, (uuid::Uuid, i16)>(CANDIDATES)
            .bind(self.campaign_id)
            .bind(ItemPhase::InFlight.as_str())
            .bind(ItemPhase::Pending.as_str())
            .bind(i64::from(scan_limit))
            .bind(header.canary)
            .bind(self.after.unwrap_or_default())
            .fetch_all((&mut *self.tx).into_sqlx())
            .await
            .map_err(DbError::from)?;
        // Placed in one call, so in-flight and pending items see each
        // subject on the same node.
        let subjects: Vec<uuid::Uuid> = rows.iter().map(|(subject, ..)| *subject).collect();
        let placed = placement::place(
            self.tx,
            header.kind,
            &subjects,
            self.publishing,
            self.has_publishing,
        )
        .await?;
        let place = |subject: &uuid::Uuid| placed.get(subject).copied().unwrap_or(Placed::Cluster);
        let after = self.after.unwrap_or_default();
        // `UNION ALL` doesn't promise its branches' order, so restore it: a
        // canary's started items first, then the rest, each from past the
        // cursor and wrapping. Sorting by a tuple compares it field by field,
        // and `false` sorts before `true`.
        let mut rows = rows;
        rows.sort_unstable_by_key(|(subject, branch)| {
            (*branch, *branch != IN_FLIGHT && *subject <= after, *subject)
        });
        let walked = if rows.iter().any(|(_, branch)| *branch == STARTED) {
            STARTED
        } else {
            RING
        };
        let mut in_flight = 0;
        let mut pending = Vec::new();
        for (subject, branch) in rows {
            let ring = branch == walked;
            if ring {
                self.scan.read_last = Some(subject);
                self.scan.ring.insert(subject);
            }
            match (branch == IN_FLIGHT, place(&subject)) {
                (true, Placed::Node { node, .. }) => {
                    in_flight += 1;
                    *self.on_node.entry(node).or_default() += 1;
                }
                (true, Placed::Cluster) => in_flight += 1,
                (
                    _,
                    Placed::Node {
                        eligible: false, ..
                    },
                ) => {}
                _ if self.held.contains(&subject) => {}
                (_, placed) => {
                    self.scan.any_leasable |= ring;
                    pending.push((subject, placed));
                }
            }
        }
        Ok(Candidates { in_flight, pending })
    }

    async fn claim(
        &mut self,
        header: &LeaseHeader,
        subject_id: uuid::Uuid,
        placed: &Placed,
        lease_token: uuid::Uuid,
        lease: Duration,
    ) -> Result<Option<LeasedItem>, LeaseError> {
        if self.scan.ring.contains(&subject_id) {
            self.scan.offered_last = Some(subject_id);
        }
        let node_id = match *placed {
            Placed::Node { node, .. } => Some(node),
            Placed::Cluster => None,
        };
        if let Some(node) = node_id
            && self.on_node.get(&node).copied().unwrap_or(0) >= header.per_node
        {
            return Ok(None);
        }
        let claimed = sqlx::query_as::<_, (i64, bool)>(sql!(
            "UPDATE rollout_campaign_items
             SET phase = $4,
                 lease_token = $5,
                 lease_expires_at = clock_timestamp() + make_interval(secs => $6),
                 attempts = attempts + 1
             WHERE campaign_id = $1
               AND subject_kind = $2
               AND subject_id = $3
               AND phase = $7
             RETURNING attempts, started"
        ))
        .bind(self.campaign_id)
        .bind(header.kind.subject_kind().as_str())
        .bind(subject_id)
        .bind(ItemPhase::InFlight.as_str())
        .bind(lease_token)
        .bind(lease.as_secs_f64())
        .bind(ItemPhase::Pending.as_str())
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        let Some((attempts, started)) = claimed else {
            return Ok(None);
        };
        if let Some(node) = node_id {
            *self.on_node.entry(node).or_default() += 1;
        }
        Ok(Some(LeasedItem {
            campaign_id: self.campaign_id,
            kind: header.kind,
            subject_kind: header.kind.subject_kind(),
            subject_id,
            lease_token,
            attempts: count(attempts),
            started,
            node_id,
        }))
    }
}

/// Who takes the lease handoff lock, which decides its mode.
#[derive(Clone, Copy)]
enum Handoff {
    /// A lease: exclusive, so leases of one subject kind serialize with each
    /// other and with renewals.
    Lease,
    /// A renewal: shared, so renewals don't block each other.
    Renewal,
}

/// Take the transaction-scoped advisory lock that hands `subject_kind`'s
/// subjects between campaigns, so a lease reads another campaign's lease
/// either before a renewal or after it commits, never one written but not
/// yet committed.
async fn lock_lease_handoff(
    tx: &mut Tx<'_>,
    subject_kind: SubjectKind,
    handoff: Handoff,
) -> Result<(), DbError> {
    let statement = match handoff {
        Handoff::Lease => sql!("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"),
        Handoff::Renewal => sql!("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))"),
    };
    sqlx::query(statement)
        .bind(format!("rollout_campaign_items/lease/{subject_kind}"))
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}

/// Extend `item`'s lease to `lease` from now (clamped as for
/// [`lease_items`]). `false` when the lease is no longer the caller's: it
/// expired on the database clock, it was re-driven, another outcome was
/// recorded, or its campaign finished (an operator aborted it). The caller
/// then stops working on the item. Opens a transaction on `db`.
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
        // Shared, so renewals of one campaign don't wait on each other.
        let unfinished = sqlx::query_scalar::<_, i32>(sql!(
            "SELECT 1
             FROM rollout_campaigns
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
        lock_item(self.tx, self.item).await
    }

    async fn extend(&mut self, lease: Duration) -> Result<bool, DbError> {
        let renewed = sqlx::query(sql!(
            "UPDATE rollout_campaign_items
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

/// Lock `item`'s row on `tx`, so a statement after it reads the clock only
/// once no other transaction holds the row. A single `UPDATE` that waits on
/// a lock-only holder (such as [`insert_pending`]'s conflict check) keeps
/// the clock it read before waiting, so an expiry check in it can pass for
/// a lease that lapsed during the wait.
async fn lock_item(tx: &mut Tx<'_>, item: &LeasedItem) -> Result<(), DbError> {
    sqlx::query(sql!(
        "SELECT 1
         FROM rollout_campaign_items
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
         FOR UPDATE"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    Ok(())
}

/// Record that `item`'s lease began real work on its subject, so a later
/// lease knows ([`LeasedItem::started`]) and a canary prefers it. `false`
/// when the lease is no longer the caller's, judged on the database clock
/// after taking the item's row lock. Opens a transaction on `db`.
pub async fn mark_started(db: &Db, item: &LeasedItem) -> Result<bool, DbError> {
    let mut tx = db.begin().await?;
    let marked = mark_started_in(&mut tx, item).await;
    end_transaction(tx, marked).await
}

async fn mark_started_in(tx: &mut Tx<'_>, item: &LeasedItem) -> Result<bool, DbError> {
    lock_item(tx, item).await?;
    let marked = sqlx::query(sql!(
        "UPDATE rollout_campaign_items
         SET started = true
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $5
           AND lease_token = $4
           AND lease_expires_at > clock_timestamp()"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(item.lease_token)
    .bind(ItemPhase::InFlight.as_str())
    .execute(tx.into_sqlx())
    .await?
    .rows_affected();
    Ok(marked == 1)
}

/// How a leased item ended. An error is stored with NULs dropped and cut to
/// 4096 characters; an empty one stores the outcome's name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ItemOutcome {
    /// Moved, or already on the target.
    Done,
    /// Not moved, and not a failure: the subject is gone or no longer one
    /// this campaign moves.
    Skipped(String),
    /// Failed; counts against the failure budget.
    Failed(String),
    /// Not moved this time; back to pending for a later lease. The lease
    /// counts as an attempt; a caller records a retry on the item's last
    /// attempt ([`LeasedItem::attempts`]) as [`Self::Failed`] instead.
    Retry(String),
    /// Not attempted: the subject wasn't ready. Back to pending, and the
    /// lease doesn't count as an attempt.
    Release(String),
}

/// Upper bound on a stored error, in characters, matching the schema's
/// `CHECK`.
const ERROR_MAX_CHARS: usize = 4096;

impl ItemOutcome {
    const fn phase(&self) -> ItemPhase {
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

    fn error(&self) -> Option<String> {
        let (message, fallback) = match self {
            Self::Done => return None,
            Self::Skipped(message) => (message, "skipped"),
            Self::Failed(message) => (message, "failed"),
            Self::Retry(message) => (message, "retry"),
            Self::Release(message) => (message, "released"),
        };
        let stored: String = message
            .chars()
            .filter(|character| *character != '\0')
            .take(ERROR_MAX_CHARS)
            .collect();
        Some(if stored.is_empty() {
            fallback.to_owned()
        } else {
            stored
        })
    }
}

/// Record `outcome` for `item` and release its lease. `false` when the lease
/// is no longer the caller's (it was re-driven or another outcome recorded);
/// a lapsed lease nobody re-drove yet still records.
pub async fn record_outcome(
    executor: impl Executor<'_>,
    item: &LeasedItem,
    outcome: &ItemOutcome,
) -> Result<bool, DbError> {
    let recorded = sqlx::query(sql!(
        "UPDATE rollout_campaign_items
         SET phase = $5,
             last_error = $6,
             attempts = GREATEST(attempts - $8, 0),
             lease_token = NULL,
             lease_expires_at = NULL
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $7
           AND lease_token = $4"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(item.lease_token)
    .bind(outcome.phase().as_str())
    .bind(outcome.error())
    .bind(ItemPhase::InFlight.as_str())
    .bind(outcome.refunded_attempts())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(recorded == 1)
}

/// Re-drive `campaign_id`'s items stuck `in_flight` past their lease: back to
/// pending, or to failed once they've had `max_attempts` leases.
pub async fn redrive_expired(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
    max_attempts: u64,
) -> Result<RedriveReport, DbError> {
    let phases = sqlx::query_scalar::<_, String>(sql!(
        "UPDATE rollout_campaign_items
         SET phase = CASE WHEN attempts >= $2 THEN $3 ELSE $4 END,
             last_error = $5,
             lease_token = NULL,
             lease_expires_at = NULL
         WHERE campaign_id = $1
           AND phase = $6
           AND lease_expires_at <= clock_timestamp()
         RETURNING phase"
    ))
    .bind(campaign_id)
    .bind(stored(max_attempts))
    .bind(ItemPhase::Failed.as_str())
    .bind(ItemPhase::Pending.as_str())
    .bind(LEASE_EXPIRED)
    .bind(ItemPhase::InFlight.as_str())
    .fetch_all(executor.into_sqlx())
    .await?;
    let tally = |phase: ItemPhase| {
        phases
            .iter()
            .filter(|stored| stored.as_str() == phase.as_str())
            .count() as u64
    };
    Ok(RedriveReport {
        requeued: tally(ItemPhase::Pending),
        failed: tally(ItemPhase::Failed),
    })
}
