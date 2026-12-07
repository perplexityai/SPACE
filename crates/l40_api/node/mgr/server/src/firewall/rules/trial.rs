//! Whether this node's nft and kernel hold a revision's table, tried by the
//! slots' own install and readback in a namespace no sandbox uses. `nft -c`
//! would read nothing back and skips the kernel's commit-time validation.

use std::fs::File;
use std::time::{Duration, Instant};

use pplx_space_firewall_rules_model::FirewallRuleRevision;

use super::install::{InstallOutcome, install_with};
use super::verify::{Verification, verify_with};
use super::{Nft, render};
use crate::slot_pool::firewall_rules::cut_install_error;

/// The budget the trial's nft runs share, inside node-ctl's 10 s budget for a
/// delivery, which the untimed scheduling and namespace creation before them
/// also spend.
const BUDGET: Duration = crate::host_command::PROBE_BUDGET;

#[derive(Debug, PartialEq, Eq)]
pub enum Trial {
    /// The namespace then listed exactly the revision.
    Holds,
    /// nft refused it, or committed something that lists as other rules; cut
    /// as a slot's install error is.
    Refused(String),
    /// The trial didn't finish or couldn't tell.
    Untested(String),
}

/// Installs `revision` in `netns`, which no sandbox may use, and reads it
/// back, every nft run within one [`BUDGET`].
pub(crate) fn trial_with(revision: &FirewallRuleRevision, netns: &File, nft: &Nft<'_>) -> Trial {
    let deadline = Instant::now() + BUDGET;
    let bounded = |netns: &File, args: &[&str], stdin: &[u8], budget: Duration| {
        let left = deadline.saturating_duration_since(Instant::now());
        nft(netns, args, stdin, budget.min(left))
    };
    let submitted = install_with(&render(revision), netns, &bounded);
    let mut refused = match (submitted, verify_with(revision, netns, &bounded)) {
        // nft can exit 1 after the kernel committed.
        (_, Verification::Match) => return Trial::Holds,
        (_, Verification::Inconclusive(why)) => return Trial::Untested(why),
        (InstallOutcome::Rejected { stderr }, _) if stderr.is_empty() => {
            "nft exited 1 without an error".to_owned()
        }
        (InstallOutcome::Rejected { stderr }, _) => stderr,
        // Every slot would read back the same, so no launch could verify it.
        (InstallOutcome::Committed, Verification::Mismatch(why)) => {
            format!("nft committed it, but it lists as other rules: {why}")
        }
        (InstallOutcome::Unknown { error }, _) => return Trial::Untested(format!("nft: {error}")),
    };
    cut_install_error(&mut refused);
    Trial::Refused(refused)
}

#[cfg(test)]
mod tests;
