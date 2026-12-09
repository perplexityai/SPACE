//! Skipping a rolling rollout's targets whose nodes have been offline too
//! long, so one dead node can't hold the rollout open, and its adoption, until
//! an operator aborts.
//!
//! A pending target is skipped once its node is registered, not fenced
//! ([`crate::removed`]), not online as leasing judges it (reachable, with a
//! status that isn't stale), and has been so for at least the policy's
//! `after`: `coalesce(nss.stale_after, n.created_at) + after` is at or before
//! the database clock. `stale_after` is when the node's last publication
//! stopped counting as fresh, so that's when it went offline; a node that
//! never published one has been offline since it registered. A node marked
//! unreachable with a status that isn't stale yet counts from its
//! `stale_after` too, which is later than it went offline: it waits longer,
//! never less.
//!
//! The skip is a mark on the item (`skip_reason = 'node_offline'`, when, and
//! since when its node was offline), and it's sticky: leasing passes the item
//! by even if its node comes back, and completion counts it as skipped,
//! moving and waking its node as it does every skipped one. Its issued
//! assignment, if any, stays as it is, so an abort still moves it back. So a
//! status published after the read here doesn't undo a skip, and a node that
//! returns proves nothing for this rollout; the operator re-rolls to prove it.
//!
//! Two guards keep a control-plane outage, which makes every node look
//! offline, from skipping the fleet and letting completion adopt a revision
//! nothing proved:
//!
//! * The outage floor: nothing is skipped unless at least half of the
//!   rollout's registered, unfenced targets are online at the read. Targets
//!   skipped already count in that denominator; their nodes are registered
//!   and mostly still offline, so it only gets harder to pass.
//! * The budget: at most `max_percent` of the targets (at least one) are
//!   skipped per rollout, the longest offline first.
//!
//! What either guard holds back is returned, for the controller to log and
//! report.
//!
//! Only a rolling rollout skips: a canary proves one node and is pinned to
//! it, and a paused one is the operator's. The header is locked `FOR UPDATE`
//! first, as a claim locks it, so two controllers' skips serialize and the
//! second counts the first's marks against the budget; then the items.
//!
//! A mark counts only while its item is pending. An image that predates it
//! leases and may finish a marked item, and every reader then goes by the
//! phase.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::DbError;
use pplx_space_rollout_queue::HeaderPhase;
use pplx_space_sql_locator::sql;
use sqlx::{Connection, PgConnection};

use crate::removed::removed;
use crate::{ItemPhase, RolloutId, end_transaction, rollout_phase};

/// The `last_error` of a target skipped because its node was offline.
pub(crate) const SKIPPED_OFFLINE: &str =
    "skipped: the node was offline past the cutoff during the rollout";

/// Why a rollout skipped a target, as `firewall_rules_rollout_items.skip_reason`
/// stores it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SkipReason {
    /// Its node was offline past the cutoff while the rollout was rolling.
    NodeOffline,
    /// Its node wasn't registered when the rollout completed.
    NodeUnregistered,
    /// A v2 drain had fenced its node's instance for termination when the
    /// rollout completed.
    NodeFenced,
}

impl SkipReason {
    pub const ALL: [Self; 3] = [Self::NodeOffline, Self::NodeUnregistered, Self::NodeFenced];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NodeOffline => "node_offline",
            Self::NodeUnregistered => "node_unregistered",
            Self::NodeFenced => "node_fenced",
        }
    }

    pub(crate) fn parse(stored: &str) -> Result<Self, sqlx::Error> {
        Self::ALL
            .into_iter()
            .find(|reason| reason.as_str() == stored)
            .ok_or_else(|| {
                sqlx::Error::Decode(format!("unknown firewall rules skip reason {stored:?}").into())
            })
    }
}

/// Skipped targets by reason. Only pending items count.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SkipCounts {
    pub node_offline: u64,
    pub node_unregistered: u64,
    pub node_fenced: u64,
}

impl SkipCounts {
    pub const fn total(&self) -> u64 {
        self.node_offline + self.node_unregistered + self.node_fenced
    }

    pub const fn get(&self, reason: SkipReason) -> u64 {
        match reason {
            SkipReason::NodeOffline => self.node_offline,
            SkipReason::NodeUnregistered => self.node_unregistered,
            SkipReason::NodeFenced => self.node_fenced,
        }
    }

    pub(crate) fn add(&mut self, reason: SkipReason) {
        match reason {
            SkipReason::NodeOffline => self.node_offline += 1,
            SkipReason::NodeUnregistered => self.node_unregistered += 1,
            SkipReason::NodeFenced => self.node_fenced += 1,
        }
    }
}

/// When [`skip_offline_targets`] skips.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OfflineSkipPolicy {
    /// How long past its status going stale a node must stay offline.
    pub after: Duration,
    /// The most targets of a rollout it skips, as a percentage of them,
    /// rounded down but at least one. Values over 100 count as 100.
    pub max_percent: u8,
}

/// What [`skip_offline_targets`] did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OfflineSkips {
    /// The targets it skipped, in the order it chose them.
    pub skipped: Vec<NodeId>,
    /// Targets past the cutoff it didn't skip because the budget was spent.
    pub held_by_budget: u64,
    /// Targets past the cutoff it didn't skip because fewer than half of the
    /// rollout's registered targets were online.
    pub held_by_outage: u64,
}

/// Skip `rollout_id`'s pending targets whose nodes have been offline past
/// `policy.after`, within the guards in the module docs, if it's rolling.
/// Commits before it returns.
pub async fn skip_offline_targets(
    conn: &mut PgConnection,
    rollout_id: RolloutId,
    policy: OfflineSkipPolicy,
) -> Result<OfflineSkips, DbError> {
    // Its own transaction, never a savepoint: the header lock comes first.
    let mut tx = conn
        .begin_with(sql!("BEGIN ISOLATION LEVEL READ COMMITTED"))
        .await?;
    let skipped = skip(&mut tx, rollout_id, policy).await;
    end_transaction(tx, skipped.map_err(DbError::from)).await
}

async fn skip(
    tx: &mut PgConnection,
    rollout_id: RolloutId,
    policy: OfflineSkipPolicy,
) -> Result<OfflineSkips, sqlx::Error> {
    let rolling = sqlx::query_scalar::<_, i32>(sql!(
        "SELECT 1
         FROM firewall_rules_rollouts
         WHERE id = $1
           AND phase = $2
         FOR UPDATE"
    ))
    .bind(rollout_id)
    .bind(rollout_phase(HeaderPhase::Rolling))
    .fetch_optional(&mut *tx)
    .await?;
    if rolling.is_none() {
        return Ok(OfflineSkips::default());
    }
    let after = policy.after.as_secs_f64();
    // Read after the header lock, so marks another controller committed
    // before it are counted. One clock reading for every test.
    static CENSUS: LazyLock<String> = LazyLock::new(|| {
        let removed = removed("i.node_id");
        sql!(format!(
            "WITH clock AS (SELECT clock_timestamp() AS reading),
             targets AS (
                 SELECT i.node_id,
                        i.phase = $2 AND i.skip_reason = $3 AS skipped,
                        i.phase = $2 AND i.skip_reason IS NULL AS open,
                        n.id IS NOT NULL AND NOT {removed} AS registered,
                        coalesce(nss.reachable AND nss.stale_after > clock.reading, false)
                            AS online,
                        coalesce(nss.stale_after, n.created_at) + make_interval(secs => $4)
                            <= clock.reading AS past_cutoff,
                        coalesce(nss.stale_after, n.created_at) AS offline_since
                 FROM firewall_rules_rollout_items i
                 CROSS JOIN clock
                 LEFT JOIN nodes n ON n.id = i.node_id
                 LEFT JOIN node_status_snapshots nss ON nss.node_id = i.node_id
                 WHERE i.rollout_id = $1
             )
             SELECT count(*),
                    count(*) FILTER (WHERE registered),
                    count(*) FILTER (WHERE registered AND online),
                    count(*) FILTER (WHERE skipped),
                    ARRAY(SELECT node_id
                          FROM targets
                          WHERE open AND registered AND NOT online AND past_cutoff
                          ORDER BY offline_since, node_id)
             FROM targets"
        ))
    });
    let (targets, registered, online, spent, past_cutoff) =
        sqlx::query_as::<_, (i64, i64, i64, i64, Vec<uuid::Uuid>)>(CENSUS.as_str())
            .bind(rollout_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(SkipReason::NodeOffline.as_str())
            .bind(after)
            .fetch_one(&mut *tx)
            .await?;
    let count = |value: i64| u64::try_from(value).unwrap_or(0);
    let mut outcome = OfflineSkips::default();
    if past_cutoff.is_empty() {
        return Ok(outcome);
    }
    if 2 * count(online) < count(registered) {
        outcome.held_by_outage = past_cutoff.len() as u64;
        return Ok(outcome);
    }
    let budget = (count(targets) * u64::from(policy.max_percent.min(100)) / 100).max(1);
    let room = usize::try_from(budget.saturating_sub(count(spent))).unwrap_or(usize::MAX);
    let chosen: Vec<uuid::Uuid> = past_cutoff.iter().take(room).copied().collect();
    outcome.held_by_budget = (past_cutoff.len() - chosen.len()) as u64;
    if chosen.is_empty() {
        return Ok(outcome);
    }
    // The census's tests again, on this statement's clock: a node may have
    // published, or been fenced, since. Under the header lock no claim takes
    // a chosen item, but a check or requeue of another lease can still write
    // its own row, which isn't chosen: only pending, unleased items are.
    static MARK: LazyLock<String> = LazyLock::new(|| {
        let removed = removed("i.node_id");
        sql!(format!(
            "UPDATE firewall_rules_rollout_items i
             SET skip_reason = $3,
                 skipped_at = clock_timestamp(),
                 offline_since = since.at,
                 last_error = $6
             FROM (
                 SELECT n.id AS node_id, coalesce(nss.stale_after, n.created_at) AS at
                 FROM nodes n
                 LEFT JOIN node_status_snapshots nss ON nss.node_id = n.id
                 WHERE n.id = ANY($5)
                   AND NOT coalesce(nss.reachable AND nss.stale_after > clock_timestamp(),
                                    false)
             ) since
             WHERE i.rollout_id = $1
               AND i.node_id = since.node_id
               AND i.phase = $2
               AND i.skip_reason IS NULL
               AND NOT {removed}
               AND since.at + make_interval(secs => $4) <= clock_timestamp()
             RETURNING i.node_id"
        ))
    });
    let marked = sqlx::query_scalar::<_, uuid::Uuid>(MARK.as_str())
        .bind(rollout_id)
        .bind(ItemPhase::Pending.as_str())
        .bind(SkipReason::NodeOffline.as_str())
        .bind(after)
        .bind(&chosen)
        .bind(SKIPPED_OFFLINE)
        .fetch_all(&mut *tx)
        .await?;
    // In the census's order, so a caller logs the longest offline first.
    outcome.skipped = chosen
        .iter()
        .filter(|node| marked.contains(node))
        .map(|&node| NodeId::from_uuid(node))
        .collect();
    Ok(outcome)
}
