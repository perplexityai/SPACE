//! The typed runtime drop-only firewall rules and the [`diff`] between two
//! revisions. [`Match`] and its reads and values serialize as nft JSON `match`
//! operands and deserialize only into validated values;
//! `pplx-space-firewall-rules-protocol` adds the versioned document.
//! Rule IDs and names are limited to the sets on [`RuleId`] and [`Name`].
//! The caller supplies the comparisons; SPACE owns placement, the interface
//! guard and the verdict, and must render nft input as structured JSON with
//! namespaced rule IDs in comments. A revision that decodes may still be one
//! Linux cannot install or enforce. [`Enrollment`] is the switch that says
//! which workers take part in delivery.

mod diff;
mod enrollment;
mod model;
mod shape;

#[cfg(test)]
mod test_fixtures;

pub use diff::{RuleChange, RuleRevisionDiff, diff};
pub use enrollment::Enrollment;

/// The manager epoch every node-manager reports, and the controller checks
/// with: fixed at 1 for milestone one, with no durable epoch planned. A
/// node-manager restart keeps it, so a proof from before a restart still
/// counts; the saved assignment, the restart pass and the launch gate cover
/// restarts, so the epoch need not change on one. The epoch field stays in the
/// protos, the store and the database, so a real counter, if ever needed,
/// needs no protocol or schema change.
pub const MILESTONE_ONE_MANAGER_EPOCH: u64 = 1;
pub use model::{
    EmptyAllOfError, FirewallRuleRevision, IntegerRange, Ipv4Prefix, Match, Name, NameError,
    PayloadHeader, PrefixLengthError, Read, ReversedRangeError, Rule, RuleId, RuleRevisionError,
    Value,
};
