//! The v2 drain's pin repair: release the `suspended` rows that still name a
//! terminating node once a user wake would restore each of them elsewhere,
//! from the catalog, exactly as it would on the node.
//!
//! The controller runs it in short batches, each in its own transaction,
//! where it locks the node's row and re-checks the drain under that lock
//! before the batch locks any row (the caller's half). Here, a batch:
//!
//! 1. takes up to [`MAX_REPAIR_BATCH`] candidates after a cursor, by id, from
//!    one of two phases: the target keyset ([`pin_repair_candidates`]:
//!    `suspended` rows whose `target_node_id` names the node, read from the
//!    node's ordered `(target_node_id, id)` range, so a batch reads past the
//!    cursor only), then the active-only rows ([`active_only_candidates`]:
//!    `suspended` rows that name the node by `active_node_id` alone). Rows
//!    naming it by both pointers are the target keyset's;
//! 2. locks them `FOR UPDATE`, by id ([`repair_pins`]), the lock a restore
//!    claim takes, and in a later statement, which reads what committed
//!    before each lock was granted, re-reads each row's facts;
//! 3. releases only the rows those facts prove ([`decide`]): the row is
//!    still `suspended`, names the node and no other node, no restore or
//!    activation of it is in flight, and the wake's real selection
//!    ([`crate::restore_source::restore_selection_join`]) loads one
//!    capture whichever way it asks: the placement-fresh selection on the
//!    row as it is and as the release leaves it (no placement clock), and
//!    the restore-retry selection as a user wake's claim leaves it. All
//!    three pick the same full capture at a usable storage URI, with no
//!    unresolved tie, newer upload or legacy-reader disagreement. For a row the
//!    node listed evacuated, that capture is the one it listed. So the
//!    release never rewinds the capture a wake selects (but see below for
//!    the node's own copy);
//! 4. retires each released row's active execution on the node's name, and
//!    nothing else of it. The retire doesn't check that the execution's pod
//!    is gone: it runs only for a terminating node, whose pods go with the
//!    machine once the fence follows (but see below for an undrain before
//!    the fence).
//!
//! Every other row keeps naming the node, so the terminate's reference
//! check ([`super::node_references`]) refuses the node and names it. An
//! empty batch, or one whose locks the caller couldn't get, never stands for
//! "nothing names the node": only that check does.
//!
//! Only `:terminate` runs it: a terminating node's fresh clean report runs
//! the repair before the fence. A drain alone releases nothing, so on a node
//! `:terminate` has not run on, `draining` or `drained`, an undrain leaves
//! every row and execution as the drain found them. A released row keeps its
//! lifecycle and is placed nowhere. An undrain doesn't undo a release: once a
//! batch has committed, an undrain after `:terminate` and before the fence
//! leaves its rows released and their executions retired, and nothing rolls
//! them back. Neither does a refused `:terminate`: a pass that spans ticks
//! can meet a failed or non-empty fresh report, and one that reached its end
//! can find no instance recorded, and either returns the node to `drained`
//! with the committed batches' rows still released and their executions
//! retired, as a second `:terminate` or an `:undrain` finds them.
//! A pod the node still runs for such an execution is then tracked by none.
//! Before a wake creates its restore pod, pod creation deletes the sandbox's
//! pods of strictly older generations, and creates no successor while such a
//! deletion is unconfirmed or the pod cache can't list those pods: the wake
//! takes a retryable deferral instead. So the leftover pod never runs beside
//! a new one. While it runs it stays until a wake's sweep deletes it; once it
//! has terminated, the orphaned restore pod cleanup may also remove it, where
//! that cleanup is enabled with its terminal-pod scan and out of dry run (off
//! by default), while the row is `suspended` with no active execution.
//!
//! The proof is of what the wake's catalog selection picks: a wake skips
//! that selection only when the current pod, a still-active execution's,
//! carries the restore storage URI annotation, a remote storage URI, which
//! it reuses; a pod with only the source-node annotation still takes the URI
//! from the catalog. With no active execution of the sandbox left, a released
//! row's next wake restores the capture its selection picks from the
//! catalog's storage URI on any node, not through a retired execution's
//! placement. The retire takes only the active executions on this node's
//! name: one on another name, or with no node name, stays active, and a wake
//! reuses the restore storage URI annotation of that execution's pod when the
//! pod has one. The retire keeps the retired execution's node name, though,
//! so the
//! wake still names the node as the restore's preferred source (a weighted
//! scheduling preference, or, with the restore-source hard pin on, a
//! required shortlist of the node and schedulable fallbacks). While the
//! node is cordoned the pod lands elsewhere and stages the capture from the
//! URI. If the node was undrained and the pod lands on it, sandbox-manager
//! restores from the suspend snapshot files still in its cache when they
//! are there, without staging the URI and without checking them against the
//! selected capture; without them it stages the URI. The repair writes no
//! drain accounting: a pin it clears is not an evacuation.

use std::collections::HashMap;
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::fresh_restore_claim_blocked_by_clock;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use super::evacuation_verdict::{WakePick, pick};
use super::{activation_in_flight, restore_in_flight};
use crate::restore_source::{SuspendRestoreSnapshot, restore_selection_join};

/// The most rows one batch locks and proves: a batch is one short
/// transaction, which holds the node's row lock and every row lock it takes
/// until it ends.
pub const MAX_REPAIR_BATCH: u32 = 256;

/// Up to `limit` (at most [`MAX_REPAIR_BATCH`]) candidates of `node_id`'s
/// target keyset after `after` (none: from the start), by id: `suspended`
/// rows whose `target_node_id` names the node. A read: it takes no lock.
/// Fewer than `limit` means the keyset reached its end, not that nothing
/// names the node.
///
/// It first makes the rest of the caller's transaction plan each statement
/// for its bound values (`plan_cache_mode = force_custom_plan`), so the read
/// stays on the node's ordered index range. The caller must pass its open
/// transaction.
pub async fn pin_repair_candidates<C>(
    tx: &mut C,
    node_id: NodeId,
    after: Option<SandboxId>,
    limit: u32,
) -> Result<Vec<SandboxId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    plan_for_bound_values(&mut *tx).await?;
    let limit = i64::from(limit.min(MAX_REPAIR_BATCH));
    let after = after.map_or(Uuid::nil(), |after| after.as_uuid());
    Ok(sqlx::query_scalar(CANDIDATES)
        .bind(node_id)
        .bind(after)
        .bind(limit)
        .fetch_all((&mut *tx).into_sqlx())
        .await?)
}

/// `$1` = node id, `$2` = the cursor (exclusive), `$3` = limit: the node's
/// ordered `idx_sandboxes_target_node_ordered` range past the cursor.
pub(super) const CANDIDATES: &str = sql!(
    "SELECT id FROM sandboxes
      WHERE target_node_id = $1 AND id > $2 AND lifecycle = 'suspended'
      ORDER BY id
      LIMIT $3"
);

/// Up to `limit` (at most [`MAX_REPAIR_BATCH`]) ids of `suspended` rows that
/// name `node_id` by `active_node_id` and not by `target_node_id`, after
/// `after` (none: from the start), by id. A read: it takes no lock and
/// authorizes nothing; each id goes through a batch that locks the node,
/// re-checks the drain, locks the row and proves it ([`repair_pins`]).
/// Fewer than `limit` means the phase reached its end, not that nothing
/// names the node.
///
/// The read is materialized, with the order and the limit outside it
/// ([`ACTIVE_ONLY`]): the planner plans it for all of the node's matching
/// rows past the cursor, so it can't choose an ordered walk that bets on
/// meeting the limit early. It still picks the read's access path from the
/// table's statistics. It plans the rest of the caller's transaction for
/// its bound values. The caller must pass its open transaction.
pub async fn active_only_candidates<C>(
    tx: &mut C,
    node_id: NodeId,
    after: Option<SandboxId>,
    limit: u32,
) -> Result<Vec<SandboxId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    plan_for_bound_values(&mut *tx).await?;
    let limit = i64::from(limit.min(MAX_REPAIR_BATCH));
    let after = after.map_or(Uuid::nil(), |after| after.as_uuid());
    Ok(sqlx::query_scalar(ACTIVE_ONLY)
        .bind(node_id)
        .bind(after)
        .bind(limit)
        .fetch_all((&mut *tx).into_sqlx())
        .await?)
}

/// `$1` = node id, `$2` = the cursor (exclusive), `$3` = limit: the node's
/// active-only suspended rows past the cursor, read whole, then sorted and
/// cut.
pub(super) const ACTIVE_ONLY: &str = sql!(
    "WITH bucket AS MATERIALIZED (
         SELECT id FROM sandboxes
          WHERE active_node_id = $1
            AND lifecycle = 'suspended'
            AND target_node_id IS DISTINCT FROM $1
            AND id > $2
     )
     SELECT id FROM bucket ORDER BY id LIMIT $3"
);

/// Make the rest of the caller's transaction plan each statement for its
/// bound values (`plan_cache_mode = force_custom_plan`): the repair's reads
/// stay on one node's index ranges only when planned for that node, and a
/// generic plan, which can't tell the draining node's rows from another
/// node's thousands, walks the whole primary key instead.
async fn plan_for_bound_values<C>(tx: &mut C) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "SELECT set_config('plan_cache_mode', 'force_custom_plan', TRUE)"
    ))
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// What one batch did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PinRepairBatch {
    /// The rows released, by id.
    pub released: Vec<SandboxId>,
    /// The rows that keep naming the node, by id, each with why.
    pub held: Vec<(SandboxId, String)>,
}

/// One locked row's facts, as [`repair_pins`] reads them after its locks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RepairFacts {
    pub(super) lifecycle: String,
    pub(super) active_node_id: Option<NodeId>,
    pub(super) target_node_id: Option<NodeId>,
    /// An active execution in a restore's states, updated within the
    /// ownership window.
    pub(super) restore_in_flight: bool,
    /// An active execution whose activation attempt hasn't expired.
    pub(super) activation_in_flight: bool,
    pub(super) claim_clock_blocked: bool,
    pub(super) unordered: bool,
    pub(super) newer_upload: bool,
    pub(super) legacy_disagrees: bool,
    /// The placement-fresh selection on the row as it is.
    pub(super) fresh: Option<WakePick>,
    /// The restore-retry selection on the row as a user wake's claim leaves
    /// it: `restoring`, its `lifecycle_changed_at` the statement's clock, its
    /// placement clock as it is.
    pub(super) retry: Option<WakePick>,
    /// The placement-fresh selection on the row as the release leaves it: no
    /// placement clock.
    pub(super) after: Option<WakePick>,
}

/// What [`decide`] makes of one row's facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Repair {
    /// Release it.
    Release,
    /// It keeps naming the node, and why.
    Hold(String),
    /// It no longer names the node: nothing to do.
    NotNaming,
}

/// Whether `facts`, a locked row's, prove it can let go of `node_id`.
/// `listed` is the full capture the node listed evacuated for it, if it
/// listed it. Default-deny: anything but the proof holds the row.
pub(super) fn decide(node_id: NodeId, facts: &RepairFacts, listed: Option<Uuid>) -> Repair {
    use Repair::{Hold, NotNaming, Release};
    if facts.active_node_id != Some(node_id) && facts.target_node_id != Some(node_id) {
        return NotNaming;
    }
    if facts.lifecycle != "suspended" {
        return Hold(format!("it is {}, not suspended", facts.lifecycle));
    }
    for (pointer, other) in [
        ("active on", facts.active_node_id),
        ("placed for", facts.target_node_id),
    ] {
        if let Some(other) = other.filter(|other| *other != node_id) {
            return Hold(format!("it is {pointer} another node, {other}"));
        }
    }
    if facts.restore_in_flight {
        return Hold("a restore of it may be in flight".to_owned());
    }
    if facts.activation_in_flight {
        return Hold("an activation of it is in flight".to_owned());
    }
    if facts.claim_clock_blocked {
        return Hold("a fresh restore claim must wait for the database clock".to_owned());
    }
    if facts.unordered {
        return Hold("a wake refuses unordered captures".to_owned());
    }
    if facts.newer_upload {
        return Hold("a newer suspend upload may still need this node".to_owned());
    }
    let picks = [
        ("placement-fresh", &facts.fresh),
        ("restore-retry", &facts.retry),
        ("post-release placement-fresh", &facts.after),
    ];
    for (selection, picked) in picks {
        match picked {
            None => {
                return Hold(format!(
                    "the {selection} selection loads no ready full snapshot with a live location"
                ));
            }
            Some(picked) if picked.tied => {
                return Hold(format!(
                    "the {selection} selection could load more than one capture taken at the \
                     same time"
                ));
            }
            Some(_) => {}
        }
    }
    let Some(capture) = facts.fresh.as_ref().and_then(|picked| picked.artifact_id) else {
        return Hold("a wake would load a snapshot with no artifact identity".to_owned());
    };
    for (selection, picked) in picks {
        let picked = picked.as_ref().map(|picked| picked.artifact_id);
        if picked != Some(Some(capture)) {
            return Hold(format!(
                "the wake's selections disagree: placement-fresh loads {capture}, {selection} \
                 loads {}",
                picked
                    .flatten()
                    .map_or_else(|| "no artifact".to_owned(), |artifact| artifact.to_string())
            ));
        }
    }
    if let Some(listed) = listed.filter(|listed| *listed != capture) {
        return Hold(format!(
            "a wake would restore capture {capture}, not the capture {listed} the node listed"
        ));
    }
    for (selection, picked) in picks {
        if !picked
            .as_ref()
            .is_some_and(|picked| picked.restores(capture))
        {
            return Hold(format!(
                "the {selection} selection's capture {capture} isn't a full capture at a storage \
                 URI a wake accepts"
            ));
        }
    }
    if facts.legacy_disagrees {
        return Hold("the legacy restore reader does not agree on the source".to_owned());
    }
    Release
}

#[derive(sqlx::FromRow)]
struct FactsRow {
    id: SandboxId,
    lifecycle: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    restore_in_flight: bool,
    activation_in_flight: bool,
    claim_clock_blocked: bool,
    unordered: bool,
    newer_upload: bool,
    legacy_disagrees: bool,
    fresh_artifact_id: Option<Uuid>,
    fresh_artifact_kind: Option<String>,
    fresh_uri: Option<String>,
    fresh_tied: Option<bool>,
    retry_artifact_id: Option<Uuid>,
    retry_artifact_kind: Option<String>,
    retry_uri: Option<String>,
    retry_tied: Option<bool>,
    after_artifact_id: Option<Uuid>,
    after_artifact_kind: Option<String>,
    after_uri: Option<String>,
    after_tied: Option<bool>,
}

impl FactsRow {
    fn facts(self) -> (SandboxId, RepairFacts) {
        (
            self.id,
            RepairFacts {
                lifecycle: self.lifecycle,
                active_node_id: self.active_node_id,
                target_node_id: self.target_node_id,
                restore_in_flight: self.restore_in_flight,
                activation_in_flight: self.activation_in_flight,
                claim_clock_blocked: self.claim_clock_blocked,
                unordered: self.unordered,
                newer_upload: self.newer_upload,
                legacy_disagrees: self.legacy_disagrees,
                fresh: pick(
                    self.fresh_artifact_id,
                    self.fresh_artifact_kind,
                    self.fresh_uri,
                    self.fresh_tied,
                ),
                retry: pick(
                    self.retry_artifact_id,
                    self.retry_artifact_kind,
                    self.retry_uri,
                    self.retry_tied,
                ),
                after: pick(
                    self.after_artifact_id,
                    self.after_artifact_kind,
                    self.after_uri,
                    self.after_tied,
                ),
            },
        )
    }
}

/// `$1` = the candidate ids. Locks them in id order.
pub(super) const LOCK: &str =
    sql!("SELECT id FROM sandboxes WHERE id = ANY($1) ORDER BY id FOR UPDATE");

/// `$1` = the ids (a batch's locked ones), `$2` = the ownership window in
/// seconds. The claim's clock is `clock_timestamp()`, read by this statement
/// after the batch's locks, not the transaction's start: a claim made now
/// would see every snapshot this statement sees.
pub(super) static FACTS: LazyLock<String> = LazyLock::new(|| {
    let restore = restore_in_flight("$2");
    let activation = activation_in_flight();
    let fresh = restore_selection_join("fresh", "s", SuspendRestoreSnapshot::PlacementFresh);
    let retry = restore_selection_join(
        "retry",
        "claimed",
        SuspendRestoreSnapshot::RestoreRetrySource,
    );
    let after = restore_selection_join("after", "released", SuspendRestoreSnapshot::PlacementFresh);
    // Release clears placement but keeps the pin. Admission before release
    // therefore also covers the same clock with the placement bound removed.
    let blocked = fresh_restore_claim_blocked_by_clock("claimed", "claimed.lifecycle_changed_at");
    sql!(format!(
        "SELECT s.id, s.lifecycle, s.active_node_id, s.target_node_id,
                {restore} AS restore_in_flight,
                {activation} AS activation_in_flight,
                {blocked} AS claim_clock_blocked,
                COALESCE(fresh.unordered OR retry.unordered OR after.unordered, FALSE) AS unordered,
                fresh.newer_upload OR retry.newer_upload OR after.newer_upload AS newer_upload,
                fresh.legacy_disagrees OR retry.legacy_disagrees OR after.legacy_disagrees AS legacy_disagrees,
                fresh.local_artifact_id AS fresh_artifact_id,
                fresh.artifact_kind AS fresh_artifact_kind,
                fresh.uri AS fresh_uri,
                fresh.tied AS fresh_tied,
                retry.local_artifact_id AS retry_artifact_id,
                retry.artifact_kind AS retry_artifact_kind,
                retry.uri AS retry_uri,
                retry.tied AS retry_tied,
                after.local_artifact_id AS after_artifact_id,
                after.artifact_kind AS after_artifact_kind,
                after.uri AS after_uri,
                after.tied AS after_tied
           FROM sandboxes s
           CROSS JOIN LATERAL (
             SELECT s.id, 'restoring'::TEXT AS lifecycle,
                    clock_timestamp() AS lifecycle_changed_at,
                    s.placement_changed_at, s.current_local_artifact_id,
                    s.current_local_artifact_kind
           ) claimed
           CROSS JOIN LATERAL (
             SELECT s.id, s.lifecycle, s.lifecycle_changed_at,
                    NULL::TIMESTAMPTZ AS placement_changed_at,
                    s.current_local_artifact_id, s.current_local_artifact_kind
           ) released
           {fresh}
           {retry}
           {after}
          WHERE s.id = ANY($1)
          ORDER BY s.id"
    ))
});

/// `$1` = the proven ids, `$2` = node id. Each still `suspended`, naming the
/// node and no other node: what the locked facts read.
pub(super) const RELEASE: &str = sql!(
    "UPDATE sandboxes s
            SET active_node_id = NULL,
                target_node_id = NULL,
                placement = 'unplaced',
                command_ready_pending = FALSE,
                placement_changed_at = NULL
          WHERE s.id = ANY($1)
            AND s.lifecycle = 'suspended'
            AND (s.active_node_id = $2 OR s.target_node_id = $2)
            AND (s.active_node_id IS NULL OR s.active_node_id = $2)
            AND (s.target_node_id IS NULL OR s.target_node_id = $2)
         RETURNING s.id"
);

/// `$1` = the released ids, `$2` = the node's Kubernetes name. Retires their
/// active executions on that name as `forgotten`, the pod-tracking write-off
/// state, without checking that the pod is gone: only a terminating node's
/// repair runs it, and its pods go with the machine once the fence follows.
/// An undrain that lands before the fence leaves such a pod tracked by no
/// execution. A wake's restore pod creation first deletes the sandbox's pods
/// of strictly older generations and creates no successor until it confirms
/// that (a retryable deferral meanwhile), so the pod never runs beside a new
/// one; while it runs it stays until such a sweep deletes it, and once it has
/// terminated the orphaned restore pod cleanup may also remove it where that
/// is enabled (off by default). An execution on another name is left as it
/// is.
pub(super) const RETIRE: &str = sql!(
    "UPDATE sandbox_k8s_executions
            SET active = FALSE,
                state = 'forgotten',
                pod_ip = NULL,
                terminated_at = COALESCE(terminated_at, NOW()),
                updated_at = NOW()
          WHERE sandbox_id = ANY($1)
            AND active
            AND k8s_node_name = $2"
);

/// Each of `ids`' facts ([`FACTS`], one statement) and what [`decide`]
/// makes of them, by id, with `listed` the full capture the node listed
/// evacuated for each row it listed and `execution_ownership_ttl_secs` the
/// window an active execution owns a restore for; a row gone is left out.
/// A read: it takes no lock and writes nothing. The batch passes the ids it
/// locked ([`repair_pins`]); the readiness preview
/// ([`super::preview_node_references`]) passes the holders it read, in its
/// read-only snapshot, so both answer by the same facts and proof.
pub(super) async fn read_and_decide<C>(
    tx: &mut C,
    node_id: NodeId,
    ids: &[Uuid],
    listed: &HashMap<SandboxId, Uuid>,
    execution_ownership_ttl_secs: i64,
) -> Result<Vec<(SandboxId, Repair)>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<FactsRow> = sqlx::query_as(sqlx::AssertSqlSafe(FACTS.as_str()))
        .bind(ids)
        .bind(execution_ownership_ttl_secs)
        .fetch_all(tx.into_sqlx())
        .await?;
    Ok(rows
        .into_iter()
        .map(FactsRow::facts)
        .map(|(sandbox_id, facts)| {
            let repair = decide(node_id, &facts, listed.get(&sandbox_id).copied());
            (sandbox_id, repair)
        })
        .collect())
}

/// One batch of `node_id`'s pin repair over `candidates` (the target
/// keyset's, [`pin_repair_candidates`], or the active-only rows',
/// [`active_only_candidates`]), in the caller's transaction, which has
/// locked the node's row and re-checked its drain under that lock: lock the
/// candidates by id, re-read their facts, release the rows [`decide`]
/// proves, and retire their active executions on `k8s_node_name` (none: no
/// execution is retired). `listed` maps each row the node listed evacuated
/// to the full capture it listed. `execution_ownership_ttl_secs` is the
/// window an active execution owns a restore for. A lock the caller's
/// `lock_timeout` cuts off fails the statement, and the caller rolls the
/// batch back. The caller must pass its open transaction.
pub async fn repair_pins<C>(
    tx: &mut C,
    node_id: NodeId,
    k8s_node_name: Option<&str>,
    candidates: &[SandboxId],
    listed: &HashMap<SandboxId, Uuid>,
    execution_ownership_ttl_secs: i64,
) -> Result<PinRepairBatch, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if candidates.is_empty() {
        return Ok(PinRepairBatch::default());
    }
    plan_for_bound_values(&mut *tx).await?;
    let ids: Vec<Uuid> = candidates.iter().map(|id| id.as_uuid()).collect();
    let locked: Vec<Uuid> = sqlx::query_scalar(LOCK)
        .bind(&ids)
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
    if locked.is_empty() {
        return Ok(PinRepairBatch::default());
    }
    let mut proven = Vec::new();
    let mut held = Vec::new();
    for (sandbox_id, repair) in read_and_decide(
        &mut *tx,
        node_id,
        &locked,
        listed,
        execution_ownership_ttl_secs,
    )
    .await?
    {
        match repair {
            Repair::Release => proven.push(sandbox_id.as_uuid()),
            Repair::Hold(why) => held.push((sandbox_id, why)),
            Repair::NotNaming => {}
        }
    }
    if proven.is_empty() {
        return Ok(PinRepairBatch {
            released: Vec::new(),
            held,
        });
    }
    let mut released: Vec<SandboxId> = sqlx::query_scalar(RELEASE)
        .bind(&proven)
        .bind(node_id)
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
    released.sort_unstable();
    if let Some(k8s_node_name) = k8s_node_name {
        let released_ids: Vec<Uuid> = released.iter().map(|id| id.as_uuid()).collect();
        sqlx::query(RETIRE)
            .bind(&released_ids)
            .bind(k8s_node_name)
            .execute((&mut *tx).into_sqlx())
            .await?;
    }
    Ok(PinRepairBatch { released, held })
}

#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod tests;
