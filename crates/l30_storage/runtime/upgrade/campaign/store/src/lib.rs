//! Data access for runtime upgrade campaigns (`runtime_upgrade_campaigns`)
//! and their items (`runtime_upgrade_items`).
//!
//! A campaign moves template releases or sandboxes from one execution
//! environment to another. Each item tracks one subject through its upgrade.
//! The verbs here are kind-agnostic: the cluster controller's
//! `runtime_upgrade` reconciler records the subjects a kind's driver finds
//! ([`insert_pending`]), leases them under the campaign's pacing
//! ([`lease_items`]), and records each outcome under its lease
//! ([`finish_item`]). Sandbox campaign drivers find their subjects with
//! [`sandbox_candidates`] or [`force_restart_candidates`] and re-read one with
//! [`subject_sandbox`]. The admin API starts ([`create_campaign`]), pauses ([`pause_campaign`]),
//! resumes ([`resume_campaign`]), aborts ([`abort_campaign`]) and reads
//! ([`get_record`], [`list_records`]) campaigns.
//!
//! # Rules the store enforces
//!
//! The schema enforces that `finished_at` is set exactly when a campaign is
//! `completed` or `aborted`, and that a lease is held exactly while an item
//! is `in_flight`. On top of that:
//!
//! * **Database clock.** `finished_at` is written from `clock_timestamp()`,
//!   so it's never before `created_at` even in a transaction that began
//!   before the campaign was created, and `lease_expires_at` from
//!   `clock_timestamp()` when the lease is granted or renewed, never from the
//!   caller's clock.
//! * **Bounded leases.** A lease is at most [`MAX_LEASE`] long, since a live
//!   lease blocks the down migration.
//! * **Fenced outcomes.** An item leaves `in_flight` only under the token
//!   that leased it, or by [`redrive_expired`] or
//!   [`release_lapsed_in_finished`] once that lease has lapsed. A worker
//!   whose item was re-driven or released records nothing; one whose lease
//!   lapsed but wasn't re-driven yet still records its outcome.
//! * **One worker per subject.** A lease skips a subject another campaign
//!   holds in flight under a live lease, and a finished campaign's leases
//!   can't be renewed, so an aborted campaign's worker stops before its lease
//!   lapses and a new campaign's worker starts only after ([`lease_items`]).
//!   A lease serializes with every other lease and every renewal of its
//!   subject kind on one lock, so it never misses a renewal that's written
//!   but not committed.
//! * **Subject kind follows the campaign.** Items go only into unfinished
//!   campaigns whose kind names their subject kind
//!   ([`CampaignKind::subject_kind`]).
//! * **Per-node pacing only where the campaign paces by node.** `sandboxes`
//!   and `sandbox_force_restarts` items count against `max_in_flight_per_node`
//!   on the node that last published their sandbox; `templates` and
//!   `sandbox_memory_drops` items run in the controller rather than on a worker
//!   node, so they count against the cluster cap only
//!   ([`CampaignKind::paces_per_node`]).
//! * **Generation.** The schema owns `generation`: a `BEFORE UPDATE`
//!   trigger raises it by exactly one whenever an update changes another
//!   column (other than `updated_at` and the user columns), and overrides any
//!   value a writer sets. The store never writes it. Here the changes are an
//!   operator's pause, resume and abort ([`pause_campaign`],
//!   [`resume_campaign`], [`abort_campaign`]), and the reconciler's pause at
//!   the failure budget ([`pause_if_over_budget`]) and completion
//!   ([`complete_if_drained`]). Item progress doesn't touch the campaign row.
//!   A new campaign starts at generation 0.
//! * **Errors fit the column.** [`ItemError`] truncates to 4096 characters
//!   and maps an empty message to `NULL`.
//! * **Lock order.** A verb that touches a campaign and its items locks the
//!   campaign row first, as the down migration does, then the per-kind lease
//!   handoff lock if it takes one, then item rows.
//! * **Locks end with the verb.** A verb that opens a transaction commits or
//!   rolls it back before it returns, on every path; a rollback that itself
//!   fails is logged and left to the connection's cleanup. A verb whose
//!   future is dropped before it finishes, as a caller's timeout drops it,
//!   doesn't end its transaction itself: the transaction rolls back when the
//!   pool takes the connection back or closes it.
//! * **One unfinished campaign per kind and source.** [`create_campaign`]
//!   refuses a second, so two campaigns don't compete for the same subjects
//!   on that source. Campaigns from different sources can name one subject;
//!   a lease never gives it to two at once (**One worker per subject**).
//! * **Unknown kinds are skipped on read.** A campaign row whose `kind` this
//!   build doesn't know (written by a newer build during a rollout or before a
//!   rollback) is logged as a warning and omitted from [`list_unfinished`],
//!   [`get_record`] and [`list_records`], without shrinking a page. Every
//!   other unreadable column on a known kind still fails closed.
//!
//! Nothing here deletes a campaign.

use std::fmt;
use std::str::FromStr;

use pplx_space_accounts::UserId;
use pplx_space_content_digest::DigestParseError;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_rollout_queue::HeaderPhase;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

mod admin;
mod create;
mod direct;
mod items;
mod nodeless_stranded;
mod phase;
mod sandboxes;
mod twin_readers;

pub use admin::{
    ChangePhaseError, PhaseChange, PhaseChanged, abort_campaign, pause_campaign, resume_campaign,
};
pub use create::{
    CreateCampaignError, NewCampaign, REASON_MAX_CHARS, check_reason, create_campaign, validate,
};
pub use items::{
    ItemOutcome, LeaseError, LeasedItem, RETIRED_ATTEMPTS, RedriveReport,
    clear_leased_starting_on_target, clear_starting_on_target, continuing_run,
    fast_complete_twinned_template_items, finish_item, finish_item_phase, insert_pending,
    lease_items, lease_items_after, lease_selected_items, leased_partial_move_recorded,
    lock_leasing_campaign, mark_leased_partial_move, mark_leased_started_on_target,
    mark_leased_starting_on_target, mark_leased_target_start_failed,
    mark_leased_target_start_failed_cleanup_pending, mark_run_started, mark_started_on_target,
    mark_starting_on_target, pending_target_start_failure, redrive_expired,
    release_lapsed_in_finished, renew_lease, retire_skipped, share_lock_leasing_force_restarts,
    started_on_target, starting_on_target,
};
pub use nodeless_stranded::{PendingNodelessPage, pending_nodeless_subjects};
pub use phase::{
    BlockedCanary, CompletionGate, complete_if_drained, complete_if_drained_when,
    pause_if_canary_blocked, pause_if_over_budget,
};
pub use pplx_space_rollout_queue::{MAX_LEASE, clamp_lease};
pub use sandboxes::{
    ExternalOperation, ForceRestartCandidate, ForceRestartCandidatePage, LIVE_CENSUS_MAX_AGE,
    LIVE_PLACEMENT_SETTLE, LiveExecutionEvidence, SandboxCandidate, StartedPendingTargetPage,
    StartedPendingTargetSandbox, StoppedExecutionOwnership, SubjectSandbox,
    external_activation_since, external_stop_since, force_restart_candidates,
    live_execution_evidence, sandbox_candidates, started_pending_target_sandboxes,
    stopped_execution_ownership, stopped_pending_target_sandboxes, subject_sandbox,
};
pub use twin_readers::{
    HOLDING_SAMPLE, KubernetesWorkerPresence, TwinReaders, WorkerTwinStatus, worker_twin_statuses,
    workers_not_reading_twins,
};

#[cfg(test)]
mod nodeless_plan_tests;
#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

/// End a verb's transaction: commit it when `result` is `Ok`, roll it back
/// otherwise. A read-only `Ok` commits too, which releases its row locks just
/// as a rollback would. A failed rollback is logged and left to the
/// connection's own cleanup; the verb's error is the one the caller needs.
pub(crate) async fn end_transaction<T, E: From<DbError>>(
    tx: Tx<'_>,
    result: Result<T, E>,
) -> Result<T, E> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            if let Err(rollback) = tx.rollback().await {
                tracing::warn!(
                    error = %rollback,
                    "couldn't roll back a runtime upgrade campaign verb's transaction"
                );
            }
            Err(error)
        }
    }
}

/// A campaign's id.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, sqlx::Type)]
#[sqlx(transparent)]
pub struct CampaignId(pub uuid::Uuid);

impl fmt::Display for CampaignId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Names the fixed vocabulary of a text column: `as_str`, `ALL`, `Display`
/// and a `FromStr` that refuses anything else, so a stored value outside the
/// set is never treated as one of them.
macro_rules! closed_vocabulary {
    ($(#[$meta:meta])* $name:ident, $error:literal { $($(#[$variant_meta:meta])* $variant:ident => $value:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
        pub enum $name {
            $($(#[$variant_meta])* $variant),+
        }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value),+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = UnknownValue;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($value => Ok(Self::$variant),)+
                    other => Err(UnknownValue { column: $error, value: other.to_owned() }),
                }
            }
        }
    };
}

/// A stored value outside a column's vocabulary.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unknown {column} {value:?}")]
pub struct UnknownValue {
    column: &'static str,
    value: String,
}

closed_vocabulary!(
    /// What a campaign upgrades (`runtime_upgrade_campaigns.kind`).
    CampaignKind, "campaign kind" {
        Templates => "templates",
        Sandboxes => "sandboxes",
        SandboxMemoryDrops => "sandbox_memory_drops",
        /// Cold-restart running and paused sandboxes from a blocked source
        /// onto the target and start them again on the target.
        SandboxForceRestarts => "sandbox_force_restarts",
    }
);

closed_vocabulary!(
    /// Where a campaign is (`runtime_upgrade_campaigns.phase`).
    CampaignPhase, "campaign phase" {
        /// Upgrading one item, then waiting for an operator's resume.
        Canary => "canary",
        /// Upgrading items under the campaign's pacing.
        Rolling => "rolling",
        /// Stopped by an operator or by the failure budget; nothing new is
        /// leased.
        Paused => "paused",
        Completed => "completed",
        Aborted => "aborted",
    }
);

impl CampaignPhase {
    /// Whether items may be leased in this phase.
    pub const fn leases(self) -> bool {
        self.queue_phase().leases()
    }

    /// Whether the campaign is over: `finished_at` is set.
    pub const fn finished(self) -> bool {
        self.queue_phase().finished()
    }

    const fn queue_phase(self) -> HeaderPhase {
        match self {
            Self::Canary => HeaderPhase::Canary,
            Self::Rolling => HeaderPhase::Rolling,
            Self::Paused => HeaderPhase::Paused,
            Self::Completed => HeaderPhase::Completed,
            Self::Aborted => HeaderPhase::Aborted,
        }
    }

    const fn from_queue(phase: HeaderPhase) -> Self {
        match phase {
            HeaderPhase::Canary => Self::Canary,
            HeaderPhase::Rolling => Self::Rolling,
            HeaderPhase::Paused => Self::Paused,
            HeaderPhase::Completed => Self::Completed,
            HeaderPhase::Aborted => Self::Aborted,
        }
    }
}

closed_vocabulary!(
    /// Where an item is (`runtime_upgrade_items.phase`).
    ItemPhase, "item phase" {
        Pending => "pending",
        InFlight => "in_flight",
        Done => "done",
        Failed => "failed",
        Skipped => "skipped",
    }
);

closed_vocabulary!(
    /// Which table an item's subject names (`runtime_upgrade_items.subject_kind`).
    SubjectKind, "subject kind" {
        TemplateRelease => "template_release",
        Sandbox => "sandbox",
    }
);

impl CampaignKind {
    /// The kind of subject this campaign's items name.
    pub const fn subject_kind(self) -> SubjectKind {
        match self {
            Self::Templates => SubjectKind::TemplateRelease,
            Self::Sandboxes | Self::SandboxMemoryDrops | Self::SandboxForceRestarts => {
                SubjectKind::Sandbox
            }
        }
    }

    /// Whether [`lease_items`] paces this campaign's items by the node that
    /// last published each subject (`max_in_flight_per_node`) and gates them
    /// on that node's reachability and environment evidence. `sandboxes` and
    /// `sandbox_force_restarts` pace by the source worker node; `templates`
    /// and `sandbox_memory_drops` run in the controller and count against
    /// `max_in_flight_per_cluster` alone.
    pub const fn paces_per_node(self) -> bool {
        match self {
            Self::Sandboxes | Self::SandboxForceRestarts => true,
            Self::Templates | Self::SandboxMemoryDrops => false,
        }
    }
}

/// Campaign kinds a cluster-controller driver moves, so the API starts
/// campaigns of them: templates. The sandbox drivers add their kinds here as
/// they land, with the controller's `runtime_upgrade::Drivers` registration. A
/// campaign of a kind without a driver would sit in canary forever.
pub const RUNTIME_UPGRADE_DRIVEN_KINDS: &[CampaignKind] = &[CampaignKind::Templates];

/// A campaign, as the reconciler drives it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Campaign {
    pub id: CampaignId,
    pub from: EnvironmentReference,
    pub to: EnvironmentReference,
    pub kind: CampaignKind,
    pub phase: CampaignPhase,
    /// At least 1, and at most [`Self::max_in_flight_per_cluster`]; the
    /// schema enforces both. Applies only to kinds where
    /// [`CampaignKind::paces_per_node`] holds.
    pub max_in_flight_per_node: u64,
    pub max_in_flight_per_cluster: u64,
    /// Failed items at which the campaign pauses itself; at least 1.
    pub failure_budget: u64,
    /// Whether a [`CampaignKind::Sandboxes`] campaign also takes running and
    /// paused sandboxes. Other kinds refuse `true` at creation and ignore it.
    pub include_running: bool,
    /// Raised by exactly one with every change to the campaign row.
    pub generation: u64,
}

/// A campaign with its provenance, as the admin API reports it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CampaignRecord {
    pub campaign: Campaign,
    /// Why the campaign runs, as its creator gave it.
    pub reason: String,
    pub created_at: OffsetDateTime,
    pub created_by: Option<UserId>,
    pub updated_at: OffsetDateTime,
    /// `None` when the reconciler made the last change, or the user is gone.
    pub updated_by: Option<UserId>,
    pub finished_at: Option<OffsetDateTime>,
}

/// Reading a campaign failed. Every variant fails closed.
#[derive(Debug, thiserror::Error)]
pub enum ReadCampaignError {
    #[error("campaign {campaign_id} holds an invalid environment reference {value:?}")]
    InvalidEnvironmentReference {
        campaign_id: CampaignId,
        value: String,
        #[source]
        source: DigestParseError,
    },
    #[error("campaign {campaign_id}: {source}")]
    UnknownValue {
        campaign_id: CampaignId,
        #[source]
        source: UnknownValue,
    },
    #[error("campaign {campaign_id} holds a negative {column}")]
    Negative {
        campaign_id: CampaignId,
        column: &'static str,
    },
    #[error(transparent)]
    Database(#[from] DbError),
}

#[derive(sqlx::FromRow)]
struct CampaignRow {
    id: CampaignId,
    from_environment_ref: String,
    to_environment_ref: String,
    kind: String,
    phase: String,
    max_in_flight_per_node: i64,
    max_in_flight_per_cluster: i64,
    failure_budget: i64,
    include_running: bool,
    generation: i64,
}

impl CampaignRow {
    /// Decode `self`, or log and skip it when `kind` is one this build doesn't
    /// know. Every other unreadable column on a known kind still fails closed.
    fn decode(self) -> Result<Option<Campaign>, ReadCampaignError> {
        let campaign_id = self.id;
        let Ok(kind) = self.kind.parse() else {
            tracing::warn!(
                %campaign_id,
                kind = %self.kind,
                "skipping runtime upgrade campaign of an unknown kind"
            );
            return Ok(None);
        };
        let reference = |value: String| {
            value
                .parse()
                .map_err(|source| ReadCampaignError::InvalidEnvironmentReference {
                    campaign_id,
                    value,
                    source,
                })
        };
        let vocabulary = |source| ReadCampaignError::UnknownValue {
            campaign_id,
            source,
        };
        let count = |value: i64, column| {
            u64::try_from(value).map_err(|_| ReadCampaignError::Negative {
                campaign_id,
                column,
            })
        };
        Ok(Some(Campaign {
            id: campaign_id,
            from: reference(self.from_environment_ref)?,
            to: reference(self.to_environment_ref)?,
            kind,
            phase: self.phase.parse().map_err(vocabulary)?,
            max_in_flight_per_node: count(self.max_in_flight_per_node, "max_in_flight_per_node")?,
            max_in_flight_per_cluster: count(
                self.max_in_flight_per_cluster,
                "max_in_flight_per_cluster",
            )?,
            failure_budget: count(self.failure_budget, "failure_budget")?,
            include_running: self.include_running,
            generation: count(self.generation, "generation")?,
        }))
    }
}

#[derive(sqlx::FromRow)]
struct CampaignRecordRow {
    #[sqlx(flatten)]
    campaign: CampaignRow,
    reason: String,
    created_at: OffsetDateTime,
    created_by_user_id: Option<UserId>,
    updated_at: OffsetDateTime,
    updated_by_user_id: Option<UserId>,
    finished_at: Option<OffsetDateTime>,
}

impl CampaignRecordRow {
    fn decode(self) -> Result<Option<CampaignRecord>, ReadCampaignError> {
        let Some(campaign) = self.campaign.decode()? else {
            return Ok(None);
        };
        Ok(Some(CampaignRecord {
            campaign,
            reason: self.reason,
            created_at: self.created_at,
            created_by: self.created_by_user_id,
            updated_at: self.updated_at,
            updated_by: self.updated_by_user_id,
            finished_at: self.finished_at,
        }))
    }
}

/// Every campaign of a known kind that hasn't finished (canary, rolling or
/// paused), oldest first. A row whose kind this build doesn't know is logged
/// and skipped; an unreadable column on a known kind fails the whole read.
/// Takes no lock.
pub async fn list_unfinished(
    executor: impl Executor<'_>,
) -> Result<Vec<Campaign>, ReadCampaignError> {
    let rows = sqlx::query_as::<_, CampaignRow>(sql!(
        "SELECT id, from_environment_ref, to_environment_ref, kind, phase,
                max_in_flight_per_node, max_in_flight_per_cluster, failure_budget,
                include_running, generation
         FROM runtime_upgrade_campaigns
         WHERE finished_at IS NULL
         ORDER BY created_at, id"
    ))
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    rows.into_iter()
        .filter_map(|row| row.decode().transpose())
        .collect()
}

/// `campaign_id` with its provenance, or `None` when there's no such campaign
/// or its kind is one this build doesn't know (logged and skipped). An
/// unreadable column on a known kind fails the read. Takes no lock.
pub async fn get_record(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
) -> Result<Option<CampaignRecord>, ReadCampaignError> {
    let row = sqlx::query_as::<_, CampaignRecordRow>(sql!(
        "SELECT id, from_environment_ref, to_environment_ref, kind, phase,
                max_in_flight_per_node, max_in_flight_per_cluster, failure_budget,
                include_running, generation, reason, created_at, created_by_user_id,
                updated_at, updated_by_user_id, finished_at
         FROM runtime_upgrade_campaigns
         WHERE id = $1"
    ))
    .bind(campaign_id)
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let Some(row) = row else {
        return Ok(None);
    };
    row.decode()
}

/// Up to `limit` campaigns of known kinds after `after`, in id order. Ids are
/// UUIDv7, so that's creation order to the millisecond; campaigns created
/// within one millisecond come in no particular order. With `unfinished_only`,
/// only canary, rolling and paused ones. Rows whose kind this build doesn't
/// know are logged and skipped without shrinking the page; an unreadable column
/// on a known kind fails the whole read. Takes no lock.
pub async fn list_records(
    executor: impl Executor<'_>,
    unfinished_only: bool,
    after: Option<CampaignId>,
    limit: u32,
) -> Result<Vec<CampaignRecord>, ReadCampaignError> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let known_kinds: Vec<&str> = CampaignKind::ALL.iter().map(|kind| kind.as_str()).collect();
    // Stop at the `limit`th known-kind row so skipped unknown-kind rows don't
    // shrink the page below `limit`, while still scanning and logging every
    // unknown-kind row the page walks past.
    let rows = sqlx::query_as::<_, CampaignRecordRow>(sql!(
        "WITH page_end AS (
             SELECT id
             FROM runtime_upgrade_campaigns
             WHERE (NOT $1 OR finished_at IS NULL)
               AND ($2::uuid IS NULL OR id > $2)
               AND kind = ANY($4)
             ORDER BY id
             OFFSET $3
             LIMIT 1
         )
         SELECT id, from_environment_ref, to_environment_ref, kind, phase,
                max_in_flight_per_node, max_in_flight_per_cluster, failure_budget,
                include_running, generation, reason, created_at, created_by_user_id,
                updated_at, updated_by_user_id, finished_at
         FROM runtime_upgrade_campaigns
         WHERE (NOT $1 OR finished_at IS NULL)
           AND ($2::uuid IS NULL OR id > $2)
           AND id <= COALESCE((SELECT id FROM page_end), $5)
         ORDER BY id"
    ))
    .bind(unfinished_only)
    .bind(after)
    .bind(i64::from(limit - 1))
    .bind(&known_kinds)
    .bind(uuid::Uuid::max())
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    rows.into_iter()
        .filter_map(|row| row.decode().transpose())
        .collect()
}

/// The id of an unfinished campaign of `kind` from `source`, if any, read
/// under the advisory lock every such [`create_campaign`] takes first. Run
/// inside a caller's transaction, it holds off any such create until that
/// transaction ends, so a caller that refuses to act while a campaign is
/// unfinished (a policy block, say) can't race one into existence. The lock
/// lasts until the caller's transaction ends. Don't call [`create_campaign`]
/// for the same kind and source while holding it: the create opens its own
/// transaction, which waits for this one to end.
///
/// The caller's transaction must run at `READ COMMITTED`, Postgres's
/// default. Under `REPEATABLE READ` or `SERIALIZABLE` its snapshot can
/// predate the lock, so the read would miss a campaign a create committed
/// while this waited. The caller must pass its open transaction.
pub async fn unfinished_from_locked<C>(
    tx: &mut C,
    kind: CampaignKind,
    source: EnvironmentReference,
) -> Result<Option<CampaignId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
    ))
    .bind(format!("runtime_upgrade_campaigns/{kind}/{source}"))
    .execute((&mut *tx).into_sqlx())
    .await?;
    unfinished_from(tx, kind, source).await
}

/// Whether an unfinished campaign of `kind` moves `source`: the one
/// [`create_campaign`] would refuse a second for. Takes no lock, so it's a
/// read for a caller's check, not a guarantee; [`unfinished_from_locked`]
/// is the guarded form.
pub(crate) async fn unfinished_from(
    executor: impl Executor<'_>,
    kind: CampaignKind,
    source: EnvironmentReference,
) -> Result<Option<CampaignId>, DbError> {
    Ok(sqlx::query_scalar::<_, CampaignId>(sql!(
        "SELECT id
         FROM runtime_upgrade_campaigns
         WHERE from_environment_ref = $1
           AND kind = $2
           AND finished_at IS NULL
         ORDER BY id
         LIMIT 1"
    ))
    .bind(source.to_string())
    .bind(kind.as_str())
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// A campaign's items, counted by phase.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ItemCounts {
    pub pending: u64,
    pub in_flight: u64,
    pub done: u64,
    pub failed: u64,
    pub skipped: u64,
}

impl ItemCounts {
    pub const fn get(&self, phase: ItemPhase) -> u64 {
        match phase {
            ItemPhase::Pending => self.pending,
            ItemPhase::InFlight => self.in_flight,
            ItemPhase::Done => self.done,
            ItemPhase::Failed => self.failed,
            ItemPhase::Skipped => self.skipped,
        }
    }

    const fn get_mut(&mut self, phase: ItemPhase) -> &mut u64 {
        match phase {
            ItemPhase::Pending => &mut self.pending,
            ItemPhase::InFlight => &mut self.in_flight,
            ItemPhase::Done => &mut self.done,
            ItemPhase::Failed => &mut self.failed,
            ItemPhase::Skipped => &mut self.skipped,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ItemCountsError {
    #[error(transparent)]
    UnknownValue(#[from] UnknownValue),
    #[error(transparent)]
    Database(#[from] DbError),
}

/// `campaign_id`'s items counted by phase. Takes no lock.
pub async fn item_counts(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
) -> Result<ItemCounts, ItemCountsError> {
    let rows = sqlx::query_as::<_, (String, i64)>(sql!(
        "SELECT phase, count(*)
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
         GROUP BY phase"
    ))
    .bind(campaign_id)
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let mut counts = ItemCounts::default();
    for (phase, count) in rows {
        // count(*) is never negative.
        let count = u64::try_from(count).unwrap_or(0);
        *counts.get_mut(phase.parse::<ItemPhase>()?) = count;
    }
    Ok(counts)
}

/// The items of each of `campaign_ids` counted by phase, in one read; a
/// campaign with no items gets zero counts. Takes no lock.
pub async fn item_counts_of(
    executor: impl Executor<'_>,
    campaign_ids: &[CampaignId],
) -> Result<std::collections::HashMap<CampaignId, ItemCounts>, ItemCountsError> {
    let rows = sqlx::query_as::<_, (CampaignId, String, i64)>(sql!(
        "SELECT campaign_id, phase, count(*)
         FROM runtime_upgrade_items
         WHERE campaign_id = ANY($1)
         GROUP BY campaign_id, phase"
    ))
    .bind(campaign_ids)
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let mut counts: std::collections::HashMap<CampaignId, ItemCounts> = campaign_ids
        .iter()
        .map(|campaign_id| (*campaign_id, ItemCounts::default()))
        .collect();
    for (campaign_id, phase, count) in rows {
        // count(*) is never negative.
        *counts
            .entry(campaign_id)
            .or_default()
            .get_mut(phase.parse::<ItemPhase>()?) = u64::try_from(count).unwrap_or(0);
    }
    Ok(counts)
}

/// An item's error as `last_error` stores it: at most 4096 characters, and
/// never empty.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ItemError(Option<String>);

impl ItemError {
    /// Upper bound on a stored error, in characters, matching the schema's
    /// `CHECK`.
    pub const MAX_CHARS: usize = 4096;

    /// `message` truncated to [`Self::MAX_CHARS`] characters, with NULs
    /// (which Postgres text can't hold) dropped; an empty message stores
    /// `NULL`.
    pub fn new(message: impl AsRef<str>) -> Self {
        let message: String = message
            .as_ref()
            .chars()
            .filter(|character| *character != '\0')
            .take(Self::MAX_CHARS)
            .collect();
        Self((!message.is_empty()).then_some(message))
    }

    pub fn as_deref(&self) -> Option<&str> {
        self.0.as_deref()
    }

    /// `message` with NULs and internal receipt markers stripped, falling back
    /// to `fallback` when nothing remains so callers never store `NULL` or forge
    /// a receipt marker on an untouched subject.
    pub fn sanitized(message: impl AsRef<str>, fallback: &'static str) -> Self {
        let raw = message.as_ref();
        let clean: std::borrow::Cow<'_, str> = if raw.contains('\0') {
            raw.chars()
                .filter(|c| *c != '\0')
                .collect::<String>()
                .into()
        } else {
            raw.into()
        };
        let fb = items::receipts::strip_internal_prefixes(fallback);
        let fb = if fb.is_empty() || fb.contains('\0') {
            "error"
        } else {
            fb
        };
        Self::new(items::receipts::sanitized_outcome_str(&clean, fb))
    }
}
