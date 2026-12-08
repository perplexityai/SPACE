//! Immutable agent bundles and the crash-recovery contract shared by both slots.
//!
//! Artifact identity is independent of promotion order. The journal decision,
//! not service readiness or either filesystem selector, determines commitment.

pub mod artifact;
pub mod catalog;
pub mod journal;
pub mod policy;

pub use artifact::{
    ArtifactDigest, Binary, BinaryIdentity, BundleDescriptor, DescriptorError, RecoveryPlatform,
};
pub use journal::{Attempt, Journal, JournalState, Selection, Slot, TrialProgress};

/// Installed unit/selector ABI; updating binaries cannot change this contract.
pub const SEED_CONTRACT: &str = "linux-systemd-selector-v1";
pub const WINDOWS_SEED_CONTRACT: &str = "windows-scm-two-slot-v1";
/// Bound descriptor and journal reads independently of untrusted file metadata.
pub const MAX_METADATA_BYTES: usize = 64 * 1024;
/// Bound each agent payload before transfer or hashing begins.
pub const MAX_BINARY_BYTES: u64 = 256 * 1024 * 1024;
/// Node-installed promotion policy that the manager reads and the CLI's `apply` defaults to.
pub const INSTALLED_POLICY_PATH: &str = "/etc/space/guest-update/policy.json";

#[cfg(test)]
mod tests;

/// Candidate confirmation window for selector-v1, starting at selection.
/// The seed's TimeoutStartSec must cover this window and selector work; changing
/// the installed unit timeout requires qualifying a new seed contract.
pub const TRIAL_CONFIRMATION_WINDOW: std::time::Duration = std::time::Duration::from_secs(30);

/// First committed guest release supported by manager-owned maintenance.
/// Independent of the host release and ordinary guest workload compatibility.
pub const MANAGED_GUEST_UPDATE_MINIMUM: semver::Version = semver::Version::new(0, 8, 2);
