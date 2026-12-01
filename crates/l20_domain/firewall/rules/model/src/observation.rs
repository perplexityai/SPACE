//! What a worker observed in one slot when asked to verify its rules.

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SlotOutcome {
    Verified,
    /// Mismatched while apply work for the slot's target and generation was
    /// pending.
    Applying,
    Failed(Failure),
    Unknown(UnknownReason),
}

/// Its serde form is the firewall-rules store's report document's.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Failure {
    RulesMismatch,
}

/// Its serde form is the firewall-rules store's report document's.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownReason {
    /// Not a slot the apply takes, such as a transitional one.
    Ineligible,
    NamespaceMissing,
    NamespaceUnreadable,
    TableUnreadable,
    /// No reading stands: read but not shown unchanged at the end, or not
    /// read in time.
    Unconfirmed,
}
