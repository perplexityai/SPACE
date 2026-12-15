//! What each campaign kind means: the subjects its items name, where those
//! subjects are for node pacing, what its `from_ref` and `to_ref` hold, which
//! parameters it takes, and how many of its campaigns may be unfinished at
//! once. The verbs read these here rather than branching on kinds of their
//! own, so a new kind is one match arm in each function below.

use pplx_space_execution_spec::EnvironmentReference;

use crate::{CampaignKind, SubjectKind};

/// Where a kind's subjects are, which decides how its leases are paced.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Placement {
    /// Cluster-wide: items count against `max_in_flight_per_cluster` only.
    Cluster,
    /// A sandbox, on the node that last published it. The caller supplies
    /// that node and whether it may take work
    /// ([`crate::PublishingNodes`]), since reading it is the sandbox
    /// driver's business, not this store's.
    PublishingNode,
    /// The subject is the node itself. Items count against
    /// `max_in_flight_per_node` on it, and lease while the node isn't
    /// draining (by either drain path) and its status is fresh and
    /// reachable. A subject no node row names any more, or a soft-deleted
    /// node, leases counting toward the cluster cap only, for the driver to
    /// skip: pending, it would hold the campaign open for good.
    SubjectNode,
}

/// How many campaigns of a kind may be unfinished at once.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exclusivity {
    /// One per source (`from_ref`): campaigns off different sources may run
    /// together.
    PerSource,
    /// One of the kind, whatever its source.
    PerKind,
}

/// How a kind's refs are spelled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefForm {
    /// An execution environment reference (`sha256:` or `blake3:` and 64
    /// hex digits).
    Environment,
    /// 1 to [`REF_MAX_CHARS`] characters with no NUL, which the kind's
    /// driver interprets.
    Opaque,
}

/// Kind-specific settings (`rollout_campaigns.parameters`). A create refuses
/// a setting its kind doesn't take ([`CampaignKind::check_parameters`]), and
/// a read refuses stored JSON with a key no kind takes.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Parameters {
    /// Whether a sandbox campaign also takes running and paused sandboxes.
    /// The sandbox driver gives it its meaning.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_running: bool,
}

/// The most characters a ref may hold, matching the schema's `CHECK`.
pub const REF_MAX_CHARS: usize = 1024;

impl CampaignKind {
    /// The kind of subject this campaign's items name.
    pub const fn subject_kind(self) -> SubjectKind {
        match self {
            Self::Templates => SubjectKind::TemplateRelease,
            Self::Sandboxes | Self::SandboxMemoryDrops | Self::SandboxForceRestarts => {
                SubjectKind::Sandbox
            }
            Self::Nodes => SubjectKind::Node,
        }
    }

    /// Where this kind's subjects are, for pacing and lease eligibility.
    /// `templates` and `sandbox_memory_drops` run in the controller, so they
    /// have no node.
    pub const fn placement(self) -> Placement {
        match self {
            Self::Templates | Self::SandboxMemoryDrops => Placement::Cluster,
            Self::Sandboxes | Self::SandboxForceRestarts => Placement::PublishingNode,
            Self::Nodes => Placement::SubjectNode,
        }
    }

    /// How many of this kind's campaigns may be unfinished at once. Runtime
    /// upgrades off different environments don't share subjects, so they
    /// may run together; a node rollout targets the fleet, so a second would
    /// compete with the first for every node.
    pub const fn exclusivity(self) -> Exclusivity {
        match self {
            Self::Templates
            | Self::Sandboxes
            | Self::SandboxMemoryDrops
            | Self::SandboxForceRestarts => Exclusivity::PerSource,
            Self::Nodes => Exclusivity::PerKind,
        }
    }

    /// How this kind's refs are spelled.
    pub const fn ref_form(self) -> RefForm {
        match self {
            Self::Templates
            | Self::Sandboxes
            | Self::SandboxMemoryDrops
            | Self::SandboxForceRestarts => RefForm::Environment,
            Self::Nodes => RefForm::Opaque,
        }
    }

    /// Why `parameters` don't fit this kind: `include_running` applies only
    /// to sandbox campaigns.
    pub fn check_parameters(self, parameters: &Parameters) -> Result<(), &'static str> {
        if parameters.include_running && self != Self::Sandboxes {
            Err("include_running applies only to sandboxes campaigns")
        } else {
            Ok(())
        }
    }

    /// Why `value` isn't a ref of this kind.
    pub fn check_ref(self, value: &str) -> Result<(), &'static str> {
        match self.ref_form() {
            RefForm::Environment => value
                .parse::<EnvironmentReference>()
                .map(drop)
                .map_err(|_| "this kind's source and target are execution environment references"),
            RefForm::Opaque => {
                let chars = value.chars().count();
                if chars == 0 || chars > REF_MAX_CHARS || value.contains('\0') {
                    Err("a source or target must be 1 to 1024 characters with no NUL")
                } else {
                    Ok(())
                }
            }
        }
    }
}
