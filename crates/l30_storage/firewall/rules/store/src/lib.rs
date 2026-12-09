//! Owning store for firewall-rules rollouts in control-plane Postgres: the
//! rollout header, its per-node work items, and their supporting records.
//!
//! * `firewall_rules_rollouts`: the operator's rollout header.
//! * `firewall_rules_rollout_items`: the fixed set of nodes a rollout targets,
//!   and their work state.
//! * `firewall_rules_revisions`: immutable rulesets.
//! * `firewall_rules_control`: the default revision for newly enrolled nodes.
//! * `firewall_rules_node_assignments`: each node's current intent.
//! * `firewall_rules_node_observations`: each node's pending round and
//!   accepted observations.
//!
//! [`read_adopted`] reads the default a candidate is reviewed against, and
//! [`start_rollout`] saves a reviewed revision and the nodes it targets
//! without adopting it. [`start_rollback`] does the same for a former default,
//! a revision a completed rollout adopted, without saving it again.
//!
//! [`read_rollout`], [`list_rollouts`] and [`list_rollout_items`] show an
//! operator a rollout's progress out of its frozen targets, and
//! [`read_revision_by_id`] any stored revision. They only read.
//!
//! [`unfinished_rollout`] finds the rollout a controller drives.
//! [`lease_targets`] leases its saved targets to the controller under the
//! shared queue's rules ([`pplx_space_rollout_queue`]), each holding a slot
//! until its check passes; [`lease_checks`] leases only their due checks,
//! while [`rollout_has_failed`]. [`renew_lease`], [`requeue`], [`fail_target`]
//! and [`redrive_expired`] keep or end the lease.
//! [`issue_first_assignment`] issues a leased target's first assignment with
//! its node's wakeup. [`lease_first_canary`] and [`issue_canary_and_release`]
//! do both for a canary's one target, leaving it pending once issued;
//! [`issue_and_release`] issues and releases a rolling target.
//!
//! [`open_round`] asks an issued target's node to verify that assignment,
//! with its wakeup. [`fetch_instructions`] reads one node's assignment and
//! pending round, and [`assign_default`] first saves a node that has none, or
//! a stale one, on the default. [`accept_report`] records the node's answer
//! to that round. [`check_target`] judges a leased due check: it asks, waits,
//! or writes the item's outcome (done, a retry or failed). [`complete_rollout`]
//! finishes a rolling rollout once every saved target is done, or pending on
//! a removed node (deregistered, or fenced for termination by a v2 drain;
//! see [`removed`]), adopting its
//! revision and moving every other live worker on the old default, or on
//! none, to it unless it's there already; [`all_targets_done`] says,
//! unlocked, whether it might. A removed node is never leased and holds no
//! slot, and one with any drain phase is never made a new canary.
//!
//! [`pause_rollout`], [`resume_rollout`], [`promote_rollout`] and
//! [`abort_rollout`] are an operator's phase changes. Promotion trusts the
//! canary's done item and confirms only its assignment; resume is never a
//! promotion; abort is final and moves each node still assigned what the
//! rollout's items issued to the adopted default, if there is one. The move
//! proves nothing: [`start_rollback`] proves a return to a former default as
//! a rollout of its own.

use std::fmt;

use pplx_space_postgres_pool::{DbError, Tx};

mod check;
mod complete;
mod fetch;
mod issue;
mod lease;
mod leased_item;
mod operator;
mod read;
mod removed;
mod report;
mod round;
mod skip;
mod start;
mod status;

pub use check::{
    Check, CheckPolicy, CheckPolicyError, RecheckWakeup, Unproven, Wait, check_target,
};
pub use complete::{Completion, all_targets_done, complete_rollout};
pub use fetch::{Assignment, NodeInstructions, PendingRound, assign_default, fetch_instructions};
pub use issue::{
    Issuance, Refusal, Stamp, Wakeup, issue_and_release, issue_canary_and_release,
    issue_first_assignment,
};
pub use lease::{
    LeasedTarget, Requeue, Work, fail_target, lease_checks, lease_first_canary, lease_targets,
    redrive_expired, renew_lease, requeue, rollout_has_failed, unfinished_rollout,
};
pub use operator::{
    ChangePhaseError, MoveWakeup, PhaseChange, PhaseChanged, PhaseRefusal, abort_rollout,
    pause_rollout, promote_rollout, resume_rollout,
};
pub use pplx_space_rollout_queue::{HeaderPhase, MAX_LEASE, RedriveReport, clamp_lease};
pub use read::{StoredStateError, read_adopted, read_revision_by_id};
pub use report::{
    Acceptance, Census, CensusGap, Failure, InvalidReport, REPORT_MAX_AGE, Report, ReportRefusal,
    SlotEvidence, SlotOutcome, UnknownReason, accept_report,
};
pub use round::{OpenRefusal, Opening, open_round};
pub use skip::{OfflineSkipPolicy, OfflineSkips, SkipCounts, SkipReason, skip_offline_targets};
pub use start::{
    AdoptedRevision, REASON_MAX_CHARS, Review, StartError, StartRollback, StartRollout,
    StartedRollout, start_rollback, start_rollout, valid_reason,
};
pub use status::{
    Blocker, CurrentAssignment, Evidence, Issued, ItemCounts, ItemPage, NodeState, RolloutItem,
    RolloutPage, RolloutStatus, Skip, latest_completed_rollout, list_rollout_items, list_rollouts,
    read_rollout,
};

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
#[cfg(test)]
mod tests;

/// A rollout's id.
#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(transparent)]
pub struct RolloutId(pub uuid::Uuid);

impl fmt::Display for RolloutId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A revision's id.
#[derive(Clone, Copy, Debug, Eq, PartialEq, sqlx::Type)]
#[sqlx(transparent)]
pub struct RevisionId(pub uuid::Uuid);

impl fmt::Display for RevisionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// `firewall_rules_rollouts.phase` for each phase of the shared queue.
pub const fn rollout_phase(phase: HeaderPhase) -> &'static str {
    match phase {
        HeaderPhase::Canary => "canary",
        HeaderPhase::Rolling => "rolling",
        HeaderPhase::Paused => "paused",
        HeaderPhase::Completed => "completed",
        HeaderPhase::Aborted => "aborted",
    }
}

/// The phase `firewall_rules_rollouts.phase` stores.
fn header_phase(stored: &str) -> Result<HeaderPhase, DbError> {
    [
        HeaderPhase::Canary,
        HeaderPhase::Rolling,
        HeaderPhase::Paused,
        HeaderPhase::Completed,
        HeaderPhase::Aborted,
    ]
    .into_iter()
    .find(|&phase| rollout_phase(phase) == stored)
    .ok_or_else(|| {
        sqlx::Error::Decode(format!("unknown firewall rules rollout phase {stored:?}").into())
            .into()
    })
}

/// `firewall_rules_rollout_items.phase`. The schema leaves the value set to
/// this enum.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ItemPhase {
    Pending,
    InFlight,
    Done,
    Failed,
}

impl ItemPhase {
    pub const ALL: [Self; 4] = [Self::Pending, Self::InFlight, Self::Done, Self::Failed];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InFlight => "in_flight",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }
}

/// Which lease verbs a statement serves: [`lease_targets`] and
/// [`redrive_expired`], only [`lease_first_canary`], or only [`lease_checks`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Scope {
    Any,
    FirstCanary,
    Checks,
}

/// Commit on `Ok`, roll back otherwise, so a verb's locks end with it rather
/// than when the connection is next used.
async fn end_transaction<T, E: From<DbError>>(
    tx: sqlx::Transaction<'_, sqlx::Postgres>,
    result: Result<T, E>,
) -> Result<T, E> {
    match result {
        Ok(value) => {
            tx.commit().await.map_err(DbError::from)?;
            Ok(value)
        }
        Err(error) => {
            roll_back(tx).await;
            Err(error)
        }
    }
}

/// [`end_transaction`] for a transaction opened on a [`pplx_space_postgres_pool::Db`].
async fn end_db_transaction<T, E: From<DbError>>(tx: Tx<'_>, result: Result<T, E>) -> Result<T, E> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            if let Err(rollback) = tx.rollback().await {
                tracing::warn!(
                    error = %rollback,
                    "couldn't roll back a firewall rules store verb's transaction"
                );
            }
            Err(error)
        }
    }
}

async fn roll_back(tx: sqlx::Transaction<'_, sqlx::Postgres>) {
    if let Err(rollback) = tx.rollback().await {
        tracing::warn!(
            error = %rollback,
            "couldn't roll back a firewall rules store verb's transaction"
        );
    }
}

/// [`roll_back`] for a transaction opened on a [`pplx_space_postgres_pool::Db`].
async fn roll_back_db(tx: Tx<'_>) {
    if let Err(rollback) = tx.rollback().await {
        tracing::warn!(
            error = %rollback,
            "couldn't roll back a firewall rules store verb's transaction"
        );
    }
}
