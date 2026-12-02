//! Per-sandbox node-group placement resolution, as performed by every service
//! that builds a sandbox pod (`space-api` on create/restore/evacuation,
//! `space-cluster-controller` on warm-pool fill).
//!
//! Counters, not gauges: each series here is one pod build's decision, and the
//! interesting quantity is the rate at which each outcome occurs. That is the
//! opposite of `node_group_labeler`, whose conditions are standing fleet states.
//!
//! Nothing is emitted while `SPACE_SANDBOX_NODE_GROUP_PLACEMENT` is off — the
//! resolver returns before it queries anything — so total silence is the
//! signal that the gate is closed in an environment, and the appearance of
//! `outcome:unprovisioned` is the signal that it was opened before any node
//! group existed.

use pplx_space_metrics_emit::{counter, tag};

/// What resolving one sandbox's candidate set produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveOutcome {
    /// Resolved to a set that includes the caller org's own dedicated groups,
    /// so the pod carries the dedicated preference and toleration.
    Dedicated,
    /// Resolved to shared (generic) capacity only.
    Shared,
    /// No **generic** node group admits this template, so the pod carries no
    /// node-group constraints because the generic group is not provisioned.
    ///
    /// Almost always cluster-wide: with no generic group, every generic
    /// template resolves this way for every caller. But it is resolved
    /// per-caller, so it is *not* strictly a cluster property — an org that
    /// owns a compatible dedicated group resolves `dedicated` on the same
    /// cluster in the same instant, so this outcome and `dedicated` can both
    /// be non-zero at once. Read a non-zero rate as a stage-ordering fault to
    /// correct rather than as a per-sandbox condition, but do not read it as
    /// proof that *nothing* is enforced anywhere.
    Unprovisioned,
    /// No node group admits this (org, template) pair: the template is
    /// org-specific and its org has no compatible dedicated group. Fails the
    /// operation closed — there is no shared fallback for an org-specific
    /// template — except on `path:pool_claim`, where it is the expected
    /// decline and the create builds cold instead.
    ///
    /// It does **not** imply the cluster has generic capacity: the resolver
    /// does not check for a generic group before booking this, so an
    /// org-specific template on a cluster with no node groups at all reports it
    /// too, alongside `Unprovisioned` from that cluster's generic templates.
    NoCompatibleGroup,
    /// The `templates` row the sandbox names is gone, so its visibility is
    /// unknowable and no candidate set can be derived. Fails closed.
    TemplateAbsent,
    /// Resolution itself failed (database, decode, or a rejected candidate).
    /// Fails closed.
    Error,
}

impl ResolveOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dedicated => "dedicated",
            Self::Shared => "shared",
            Self::Unprovisioned => "unprovisioned",
            Self::NoCompatibleGroup => "no_compatible_group",
            Self::TemplateAbsent => "template_absent",
            Self::Error => "error",
        }
    }
}

impl std::fmt::Display for ResolveOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Which pod build asked for the candidate set. Kept separate from the
/// outcome so a `no_compatible_group` on `create` (a user-visible 409) can be
/// told apart from one on `restore` (an existing sandbox that can no longer be
/// placed and needs migrating) without reading logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvePath {
    /// A user create, resolved from the create request in the substrate
    /// adapter. The only path whose failure is a client-visible `409`.
    Create,
    /// The reconcile-side materialization of an on-demand sandbox's pod, which
    /// has no create request in hand.
    Materialize,
    /// The warm-pool adoption check on the create path: is the node a claimed
    /// slot already runs on inside this sandbox's candidate set? Resolved for
    /// the sandbox's own org, and only once a slot has actually been claimed.
    ///
    /// Distinct from [`Self::WarmPool`], which is the cluster-controller's
    /// per-config fill decision — this one is per *create* and emitted by
    /// `space-api`, so folding the two would sum a per-tick controller rate and
    /// a per-create API rate into one unreadable series.
    ///
    /// The adoption *decision* is not here: this counter only says a set was
    /// resolved. See `pool_claim_admission` for what happened to the slot.
    PoolClaim,
    Restore,
    Evacuation,
    WarmPool,
}

impl ResolvePath {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Materialize => "materialize",
            Self::PoolClaim => "pool_claim",
            Self::Restore => "restore",
            Self::Evacuation => "evacuation",
            Self::WarmPool => "warm_pool",
        }
    }
}

impl std::fmt::Display for ResolvePath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One candidate-set resolution.
pub fn resolved(path: ResolvePath, outcome: ResolveOutcome) {
    counter(
        "node_group_placement.resolved",
        1,
        &[tag("path", path.as_str()), tag("outcome", outcome.as_str())],
    );
}

/// Verdict of the pre-flight a local-only restore runs before it pins
/// `spec.nodeName` to its source node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalRestorePreflight {
    /// The source node's live label names a group inside the candidate set;
    /// the pin stands.
    InSet,
    /// The source node's label names a group outside the candidate set. The
    /// restore is refused: its bytes are on that node and nowhere else, so the
    /// pin cannot be relaxed, and kubelet would reject the pod anyway.
    OutOfSet,
    /// The source node carries no node-group label at all — mid-rollout, or a
    /// worker the labeler's gate suppressed. Refused for the same reason as
    /// [`Self::OutOfSet`]: an `In (…)` term does not match a node lacking the
    /// key.
    LabelAbsent,
    /// The node reflector had not completed its initial `LIST`, so the live
    /// label is unknown. The pin stands and kubelet admission remains the
    /// backstop — a cold cache is a control-plane state and must not convert
    /// into a restore failure.
    CacheCold,
    /// The source node is absent from a warm cache: it is gone, and the
    /// restore fails on binding rather than on placement. The pin stands so
    /// the failure keeps its existing shape.
    NodeAbsent,
}

impl LocalRestorePreflight {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InSet => "in_set",
            Self::OutOfSet => "out_of_set",
            Self::LabelAbsent => "label_absent",
            Self::CacheCold => "cache_cold",
            Self::NodeAbsent => "node_absent",
        }
    }
}

impl std::fmt::Display for LocalRestorePreflight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One local-only restore pre-flight against the source node's live label.
pub fn local_restore_preflight(verdict: LocalRestorePreflight) {
    counter(
        "node_group_placement.local_restore_preflight",
        1,
        &[tag("verdict", verdict.as_str())],
    );
}
