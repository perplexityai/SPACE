//! Accepting a worker's report on its pending round: the round's evidence
//! moves from pending to accepted in one transaction, or nothing is written.
//! A duplicate or a refusal rolls back before any update, so the row and its
//! `updated_at` stay as they were.
//!
//! Locks, in order: the node's assignment row (shared), then its observation
//! row, as [`open_round`](crate::open_round) takes them. Freshness is judged
//! on the clock reading of the write, after both locks.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use serde::{Deserialize, Serialize};

use crate::{RevisionId, roll_back_db};

/// How long after its round was issued, on the database clock, a report may
/// be accepted. It covers wake delivery, fetch, observation and report. A
/// round this old can't be answered, so [`open_round`](crate::open_round)
/// replaces it rather than return it.
pub const REPORT_MAX_AGE: Duration = Duration::from_secs(300);

/// Most slots one report may describe: one past node-mgr's largest pool,
/// `MAX_IPV4_NETWORK_SLOTS`.
const MAX_REPORT_SLOTS: usize = 16_384;
/// Most bytes of an install error the document keeps, as node-manager's
/// `MAX_INSTALL_ERROR_BYTES` cuts it.
const MAX_INSTALL_ERROR_BYTES: usize = 128;
/// Most managed namespaces no slot accounts for one report may count, 64
/// times `MAX_REPORT_SLOTS`. A larger count is malformed, not stored.
const MAX_EXTRA_NAMESPACES: u64 = 64 * MAX_REPORT_SLOTS as u64;
/// The accepted document's only schema version. Any change to an existing
/// document's form needs a new one: a retained document would otherwise compare
/// as a conflict. A new value, or a new key omitted when unset, leaves every
/// existing document as it was. No caller stores a report yet, so version 1
/// may still change until one does.
const DOCUMENT_VERSION: u64 = 1;

/// Why a report isn't well formed.
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum InvalidReport {
    #[error("{field} {value} is larger than the largest stored integer")]
    OutOfRange { field: &'static str, value: u64 },
    #[error("{0} slots is more than {MAX_REPORT_SLOTS}")]
    TooManySlots(usize),
    #[error("{0} extra namespaces is more than {MAX_EXTRA_NAMESPACES}")]
    TooManyExtraNamespaces(u64),
    #[error("slot {0} is reported more than once")]
    DuplicateSlot(u32),
    #[error("census gap {0:?} is listed more than once")]
    RepeatedGap(CensusGap),
    #[error("a census gap names slot {0}, which the report doesn't list")]
    GapForUnlistedSlot(u32),
    #[error("slot {0}'s outcome contradicts its census gap")]
    GapContradictsSlot(u32),
    #[error("an incomplete census lists no gap and counts no extra namespace")]
    NoGaps,
}

/// Whether the worker accounted for every eligible slot it knows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Census {
    /// No gap and no extra namespace.
    Complete,
    /// What couldn't be accounted for, whatever the slots say: at least one
    /// gap or extra namespace.
    Incomplete {
        gaps: Vec<CensusGap>,
        /// Managed namespaces no slot accounts for, which only an older
        /// node-manager counts.
        extra_namespaces: u64,
    },
}

/// Why a census is incomplete. A slot gap names a slot the report lists, at
/// most one per slot, and each host-wide gap appears at most once. Its serde
/// form is the document's.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "gap", rename_all = "snake_case", deny_unknown_fields)]
pub enum CensusGap {
    InventoryFailed,
    /// The host names no directory only managed namespaces occupy.
    Unowned,
    ListingFailed,
    /// An eligible slot has no namespace. Its slot is
    /// `Unknown(NamespaceMissing)`.
    Missing {
        slot_id: u32,
    },
    /// An eligible slot wasn't read at its final lifecycle. Its slot is
    /// `Unknown(Unconfirmed)` or `Unknown(NamespaceUnreadable)`.
    Unread {
        slot_id: u32,
    },
}

impl CensusGap {
    const fn slot_id(self) -> Option<u32> {
        match self {
            Self::Missing { slot_id } | Self::Unread { slot_id } => Some(slot_id),
            Self::InventoryFailed | Self::Unowned | Self::ListingFailed => None,
        }
    }

    /// Whether the outcome of the slot this gap names agrees with it.
    fn fits(self, outcome: &SlotOutcome) -> bool {
        use UnknownReason as R;
        match self {
            Self::Missing { .. } => *outcome == SlotOutcome::Unknown(R::NamespaceMissing),
            Self::Unread { .. } => matches!(
                outcome,
                SlotOutcome::Unknown(R::Unconfirmed | R::NamespaceUnreadable)
            ),
            Self::InventoryFailed | Self::Unowned | Self::ListingFailed => true,
        }
    }
}

/// What the worker observed in one slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SlotOutcome {
    Verified,
    /// Mismatched while apply work for the slot was pending.
    Applying,
    Failed(Failure),
    Unknown(UnknownReason),
}

/// Its serde form is the document's.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Failure {
    RulesMismatch,
    /// An install of the revision failed on the slot and none has verified
    /// there since, with nft's error.
    InstallRefused {
        error: String,
    },
}

/// Its serde form is the document's.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownReason {
    /// Not a slot the apply takes.
    Ineligible,
    NamespaceMissing,
    NamespaceUnreadable,
    TableUnreadable,
    /// Read, but not shown unchanged at the end.
    Unconfirmed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotEvidence {
    pub slot_id: u32,
    /// The slot's lifecycle generation when observed.
    pub slot_generation: u64,
    pub outcome: SlotOutcome,
}

/// The accepted document, schema version 1. Derived field order is the
/// canonical key order; [`Report::new`] sorts both lists.
#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReportV1 {
    pub(crate) schema_version: u64,
    pub(crate) round: u64,
    pub(crate) assignment_generation: u64,
    pub(crate) revision_id: uuid::Uuid,
    pub(crate) manager_epoch: u64,
    pub(crate) census: CensusV1,
    /// Empty, like `extra_namespaces` is 0, when the census is complete.
    pub(crate) census_gaps: Vec<CensusGap>,
    pub(crate) extra_namespaces: u64,
    pub(crate) slots: Vec<SlotV1>,
    /// nft's error when the worker refused the generation before accepting
    /// it; the census is then incomplete with nothing listed. Omitted
    /// otherwise, so every other document reads as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) install_refused: Option<String>,
}

impl ReportV1 {
    /// A stored document. Unknown fields are refused, but another version
    /// could reuse these names with other meanings.
    pub(crate) fn read(document: &str) -> Result<Self, sqlx::Error> {
        let report = serde_json::from_str::<Self>(document)
            .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        if report.schema_version != DOCUMENT_VERSION {
            return Err(sqlx::Error::Decode(
                format!(
                    "report schema version {} isn't {DOCUMENT_VERSION}",
                    report.schema_version
                )
                .into(),
            ));
        }
        Ok(report)
    }
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CensusV1 {
    Complete,
    Incomplete,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum SlotV1 {
    Verified {
        slot_id: u32,
        slot_generation: u64,
    },
    Applying {
        slot_id: u32,
        slot_generation: u64,
    },
    Failed {
        slot_id: u32,
        slot_generation: u64,
        reason: Failure,
    },
    Unknown {
        slot_id: u32,
        slot_generation: u64,
        reason: UnknownReason,
    },
}

impl From<SlotEvidence> for SlotV1 {
    fn from(slot: SlotEvidence) -> Self {
        let SlotEvidence {
            slot_id,
            slot_generation,
            outcome,
        } = slot;
        match outcome {
            SlotOutcome::Verified => Self::Verified {
                slot_id,
                slot_generation,
            },
            SlotOutcome::Applying => Self::Applying {
                slot_id,
                slot_generation,
            },
            SlotOutcome::Failed(reason) => Self::Failed {
                slot_id,
                slot_generation,
                reason,
            },
            SlotOutcome::Unknown(reason) => Self::Unknown {
                slot_id,
                slot_generation,
                reason,
            },
        }
    }
}

/// A well-formed answer to one round, with its canonical document.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Report {
    round: i64,
    assignment_generation: i64,
    revision_id: RevisionId,
    manager_epoch: i64,
    document: String,
}

impl Report {
    /// Slots and gaps may come in any order; the document sorts both, slots
    /// by ID and gaps host-wide first, then by slot.
    pub fn new(
        round: u64,
        assignment_generation: u64,
        revision_id: RevisionId,
        manager_epoch: u64,
        census: Census,
        mut slots: Vec<SlotEvidence>,
    ) -> Result<Self, InvalidReport> {
        if slots.len() > MAX_REPORT_SLOTS {
            return Err(InvalidReport::TooManySlots(slots.len()));
        }
        slots.sort_by_key(|slot| slot.slot_id);
        if let Some(slot) = slots.windows(2).find_map(|pair| match pair {
            [first, second] if first.slot_id == second.slot_id => Some(first.slot_id),
            _ => None,
        }) {
            return Err(InvalidReport::DuplicateSlot(slot));
        }
        for slot in &mut slots {
            stored("slot_generation", slot.slot_generation)?;
            if let SlotOutcome::Failed(Failure::InstallRefused { error }) = &mut slot.outcome {
                cut(error);
            }
        }
        stored("round", round)?;
        stored("assignment_generation", assignment_generation)?;
        stored("manager_epoch", manager_epoch)?;
        let (census, census_gaps, extra_namespaces) = match census {
            Census::Complete => (CensusV1::Complete, Vec::new(), 0),
            Census::Incomplete {
                mut gaps,
                extra_namespaces,
            } => {
                if gaps.is_empty() && extra_namespaces == 0 {
                    return Err(InvalidReport::NoGaps);
                }
                if extra_namespaces > MAX_EXTRA_NAMESPACES {
                    return Err(InvalidReport::TooManyExtraNamespaces(extra_namespaces));
                }
                gaps.sort_unstable_by_key(|&gap| (gap.slot_id(), gap));
                if let Some(repeated) = gaps.windows(2).find_map(|pair| match pair {
                    [first, second] if first == second => Some(*first),
                    _ => None,
                }) {
                    return Err(InvalidReport::RepeatedGap(repeated));
                }
                // Each slot gap names a listed slot whose outcome agrees with
                // it. No outcome fits both kinds, so with no repeats each listed
                // slot has at most one gap; with the three host-wide gaps,
                // MAX_REPORT_SLOTS bounds the total.
                for gap in &gaps {
                    let Some(slot_id) = gap.slot_id() else {
                        continue;
                    };
                    let slot = slots
                        .binary_search_by_key(&slot_id, |slot| slot.slot_id)
                        .ok()
                        .and_then(|index| slots.get(index));
                    match slot {
                        None => return Err(InvalidReport::GapForUnlistedSlot(slot_id)),
                        Some(slot) if !gap.fits(&slot.outcome) => {
                            return Err(InvalidReport::GapContradictsSlot(slot_id));
                        }
                        Some(_) => {}
                    }
                }
                (CensusV1::Incomplete, gaps, extra_namespaces)
            }
        };
        let document = ReportV1 {
            schema_version: DOCUMENT_VERSION,
            round,
            assignment_generation,
            revision_id: revision_id.0,
            manager_epoch,
            census,
            census_gaps,
            extra_namespaces,
            slots: slots.into_iter().map(SlotV1::from).collect(),
            install_refused: None,
        };
        Ok(Self::of(document, revision_id))
    }

    /// The worker's answer that it refused the generation's ruleset before
    /// accepting it, with nft's `error`.
    pub fn install_refused(
        round: u64,
        assignment_generation: u64,
        revision_id: RevisionId,
        manager_epoch: u64,
        mut error: String,
    ) -> Result<Self, InvalidReport> {
        stored("round", round)?;
        stored("assignment_generation", assignment_generation)?;
        stored("manager_epoch", manager_epoch)?;
        cut(&mut error);
        let document = ReportV1 {
            schema_version: DOCUMENT_VERSION,
            round,
            assignment_generation,
            revision_id: revision_id.0,
            manager_epoch,
            census: CensusV1::Incomplete,
            census_gaps: Vec::new(),
            extra_namespaces: 0,
            slots: Vec::new(),
            install_refused: Some(error),
        };
        Ok(Self::of(document, revision_id))
    }

    /// Its integers were checked by [`stored`].
    fn of(document: ReportV1, revision_id: RevisionId) -> Self {
        let (round, assignment_generation, manager_epoch) = (
            document.round.cast_signed(),
            document.assignment_generation.cast_signed(),
            document.manager_epoch.cast_signed(),
        );
        let document = match serde_json::to_string(&document) {
            Ok(text) => text,
            // Every map key is a string and no type here returns an error, so
            // writing to a String cannot fail.
            Err(error) => unreachable!("report serialization failed: {error}"),
        };
        Self {
            round,
            assignment_generation,
            revision_id,
            manager_epoch,
            document,
        }
    }
}

/// Cut, not refused, so a sender with a longer bound still reports; jsonb
/// refuses a NUL.
fn cut(error: &mut String) {
    error.retain(|c| c != '\0');
    error.truncate(error.floor_char_boundary(MAX_INSTALL_ERROR_BYTES));
}

/// Every stored integer is a `BIGINT`.
fn stored(field: &'static str, value: u64) -> Result<i64, InvalidReport> {
    i64::try_from(value).map_err(|_| InvalidReport::OutOfRange { field, value })
}

/// What [`accept_report`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Acceptance {
    /// This call stored the report and committed.
    Accepted,
    /// The accepted report is this one: an earlier call stored it. It needn't
    /// be current. Nothing changed.
    Duplicate,
    /// Nothing changed.
    Refused(ReportRefusal),
}

/// Why a report wasn't accepted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReportRefusal {
    /// The report's round isn't the node's pending round.
    NotPending,
    /// A different report for this round was already accepted.
    Conflict,
    /// The node's observations belong to another manager epoch.
    EpochMismatch,
    /// The pending round asks about another assignment generation.
    GenerationMismatch,
    /// The node's assignment is no longer the generation and revision reported.
    Superseded,
    /// The round was issued [`REPORT_MAX_AGE`] or longer ago.
    Expired,
}

/// Accept `report` as `node`'s answer to its pending round. Commits only when
/// it returns [`Acceptance::Accepted`].
///
/// Accepted under the locks: the observations' manager epoch, pending round
/// and the generation it asks about all match the report, and the node is
/// still assigned the reported generation and revision. The round must have
/// been issued less than [`REPORT_MAX_AGE`] before the write's clock reading.
/// A missing observation row is never created. Opens a transaction on `db`.
///
/// The transaction must run at `READ COMMITTED`, Postgres's default;
/// `db.begin()` sets no isolation level of its own. Under `REPEATABLE READ`
/// or `SERIALIZABLE` its snapshot can predate the locks, so a read after a
/// lock wait would fail rather than see what the lock's previous holder
/// committed: a racing acceptance or supersede.
pub async fn accept_report(db: &Db, node: NodeId, report: &Report) -> Result<Acceptance, DbError> {
    let mut tx = db.begin().await?;
    match accept(&mut tx, node, report).await {
        Ok(Acceptance::Accepted) => {
            tx.commit().await?;
            Ok(Acceptance::Accepted)
        }
        other => {
            roll_back_db(tx).await;
            other
        }
    }
}

async fn accept(tx: &mut Tx<'_>, node: NodeId, report: &Report) -> Result<Acceptance, DbError> {
    // Shared, as the opener takes it: no supersede commits while this waits.
    let current = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT assignment_generation = $2 AND revision_id = $3
         FROM firewall_rules_node_assignments
         WHERE node_id = $1
         FOR SHARE"
    ))
    .bind(node)
    .bind(report.assignment_generation)
    .bind(report.revision_id)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    // Read after any wait for the lock, so a racing acceptance is seen.
    let observed = sqlx::query_as::<_, (i64, Option<i64>, Option<i64>, Option<i64>, bool)>(sql!(
        "SELECT manager_epoch, pending_round, pending_assignment_generation, accepted_round,
                coalesce(accepted_report = $2::jsonb, false)
         FROM firewall_rules_node_observations
         WHERE node_id = $1
         FOR UPDATE"
    ))
    .bind(node)
    .bind(&report.document)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    let Some((epoch, pending, asked, accepted, duplicate)) = observed else {
        return Ok(Acceptance::Refused(ReportRefusal::NotPending));
    };
    // jsonb equality ignores formatting and key order.
    if duplicate {
        return Ok(Acceptance::Duplicate);
    }
    let refusal = if accepted == Some(report.round) {
        Some(ReportRefusal::Conflict)
    } else if epoch != report.manager_epoch {
        Some(ReportRefusal::EpochMismatch)
    } else if pending != Some(report.round) {
        Some(ReportRefusal::NotPending)
    } else if asked != Some(report.assignment_generation) {
        Some(ReportRefusal::GenerationMismatch)
    } else if current != Some(true) {
        Some(ReportRefusal::Superseded)
    } else {
        None
    };
    if let Some(refusal) = refusal {
        return Ok(Acceptance::Refused(refusal));
    }
    // clock_timestamp(), not now(): now() is from before the lock waits.
    let written = sqlx::query(sql!(
        "UPDATE firewall_rules_node_observations
         SET accepted_round = pending_round,
             accepted_round_issued_at = pending_round_issued_at,
             accepted_report = $2::jsonb,
             pending_round = NULL,
             pending_round_issued_at = NULL,
             pending_assignment_generation = NULL
         WHERE node_id = $1
           AND clock_timestamp() < pending_round_issued_at + make_interval(secs => $3)"
    ))
    .bind(node)
    .bind(&report.document)
    .bind(REPORT_MAX_AGE.as_secs_f64())
    .execute((&mut *tx).into_sqlx())
    .await?;
    Ok(if written.rows_affected() == 1 {
        Acceptance::Accepted
    } else {
        Acceptance::Refused(ReportRefusal::Expired)
    })
}

#[cfg(test)]
mod tests;
