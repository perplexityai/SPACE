//! Owning store for generic rollout campaigns in control-plane Postgres: a
//! paced move of many subjects (template releases, sandboxes or nodes) from
//! one version to another.
//!
//! * `rollout_campaigns`: the operator's campaign header.
//! * `rollout_campaign_items`: one subject of a campaign, and its work state.
//!
//! The lease, pacing and phase rules are the shared queue's
//! ([`pplx_space_rollout_queue`]); this crate runs their steps on these
//! tables. What differs by kind is in [`kinds`]: the subjects a kind's items
//! name, where those subjects are for node pacing
//! ([`kinds::Placement`]), what its refs hold and which parameters it takes.
//!
//! [`create_campaign`] starts a campaign and [`read_campaign`] reads one.
//! [`insert_pending`] records a driver's subjects, [`lease_items`] leases
//! them under the campaign's pacing, [`renew_lease`] keeps a lease,
//! [`record_outcome`] ends it and [`redrive_expired`] takes back lapsed
//! ones. [`pause_if_over_budget`] and [`complete_if_drained`] are the
//! campaign's own phase changes, and [`pause_campaign`], [`resume_campaign`]
//! and [`abort_campaign`] an operator's.
//!
//! Every verb's transaction must run at `READ COMMITTED`, Postgres's default;
//! `Db::begin` sets no isolation level of its own.

use std::fmt;
use std::str::FromStr;

use pplx_space_postgres_pool::{DbError, Tx};
use pplx_space_rollout_queue::HeaderPhase;

mod create;
mod items;
pub mod kinds;
mod operator;
mod phase;
mod placement;
mod read;

#[cfg(test)]
mod tests;

pub use create::{CreateCampaignError, NewCampaign, check_reason, create_campaign, validate};
pub use items::{
    ItemOutcome, LeaseError, LeasedItem, insert_pending, lease_items, lease_items_placed,
    mark_started, record_outcome, redrive_expired, renew_lease,
};
pub use operator::{
    ChangePhaseError, PhaseChange, PhaseChanged, abort_campaign, pause_campaign, resume_campaign,
};
pub use phase::{complete_if_drained, pause_if_over_budget};
pub use placement::{NoPublishingNodes, Placed, PublishingNodes};
pub use pplx_space_rollout_queue::{LEASE_EXPIRED, MAX_LEASE, RedriveReport};
pub use read::{Campaign, ReadCampaignError, read_campaign};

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
    /// What a campaign moves (`rollout_campaigns.kind`). [`kinds`] says what
    /// each means.
    CampaignKind, "campaign kind" {
        Templates => "templates",
        Sandboxes => "sandboxes",
        SandboxMemoryDrops => "sandbox_memory_drops",
        SandboxForceRestarts => "sandbox_force_restarts",
        /// A rollout to every node, one item per node.
        Nodes => "nodes",
    }
);

closed_vocabulary!(
    /// Where a campaign is (`rollout_campaigns.phase`).
    CampaignPhase, "campaign phase" {
        /// Moving one item, then waiting for an operator's resume.
        Canary => "canary",
        /// Moving items under the campaign's pacing.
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

    /// The phases [`Self::leases`] holds for, as stored.
    fn leasing() -> Vec<&'static str> {
        Self::ALL
            .iter()
            .filter(|phase| phase.leases())
            .map(|phase| phase.as_str())
            .collect()
    }
}

closed_vocabulary!(
    /// Where an item is (`rollout_campaign_items.phase`).
    ItemPhase, "item phase" {
        Pending => "pending",
        InFlight => "in_flight",
        Done => "done",
        Failed => "failed",
        Skipped => "skipped",
    }
);

closed_vocabulary!(
    /// Which table an item's subject names
    /// (`rollout_campaign_items.subject_kind`).
    SubjectKind, "subject kind" {
        TemplateRelease => "template_release",
        Sandbox => "sandbox",
        /// A node (`nodes.id`).
        Node => "node",
    }
);

/// A count from the database, which the schema keeps non-negative.
fn count(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

/// A count for the database, saturating at `i64::MAX`.
fn stored(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Commit `tx` if `result` is `Ok`, and roll it back otherwise.
async fn end_transaction<T, E: From<DbError>>(tx: Tx<'_>, result: Result<T, E>) -> Result<T, E> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            if let Err(rollback) = tx.rollback().await {
                tracing::warn!(
                    error = %rollback,
                    "couldn't roll back a rollout campaign verb's transaction"
                );
            }
            Err(error)
        }
    }
}
