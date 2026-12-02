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

pub use pplx_space_substrate_placement::metrics::node_group_placement::{
    LocalRestorePreflight, ResolveOutcome, ResolvePath, local_restore_preflight, resolved,
};

/// Verdict on adopting a warm-pool slot whose pod is already running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolClaimAdmission {
    /// The slot's node is inside the claiming sandbox's candidate set; adopted.
    Admitted,
    /// The slot's node belongs to a node group while no generic group admits
    /// this template — so a dedicated group exists without a default generic
    /// one. The slot is released and the sandbox builds cold, because with no
    /// candidate set there is nothing to test membership against and the node
    /// is, by elimination, another org's dedicated hardware.
    ///
    /// **Any occurrence is a provisioning-order fault**, not a per-sandbox
    /// condition. Create the default generic group before dedicated groups,
    /// or disable the gate until provisioning is complete.
    UnprovisionedLabeledNode,
    /// The gate is on but this cluster has no generic node group, so the
    /// resolution imposed no boundary and the slot was adopted without its
    /// node being read.
    ///
    /// Booked so this counter still totals placement decisions when the gate
    /// is enabled before a generic group exists: `admitted` is necessarily
    /// zero while adoption works normally. Nothing is booked when the gate is
    /// *off*: there is no decision to record, and the series stays silent until
    /// a cluster enables
    /// the feature.
    Unconstrained,
    /// The template is one no pooled pod can ever host — it is org-specific.
    /// Reached two ways: the sandbox's set resolved dedicated-only and the
    /// pool's own org-less re-resolve then refused, or the sandbox's own
    /// resolve refused outright (which, for a caller that has an org, can only
    /// mean an org-specific template). A pool config is per template-release,
    /// so every slot under it serves that one template and none of them can be
    /// adopted by anybody: the slot is invalidated, one per create, and the
    /// config's refill is suppressed for the same reason, so the pool drains to
    /// zero. Those slots also hold a private rootfs on shared workers, which is
    /// the second reason not to leave them parked.
    OrgSpecificTemplate,
    /// The sandbox's set is dedicated-only, but the template itself is generic
    /// and the pool can still host it for a caller that owns no dedicated
    /// capacity. Reachable when a cluster has a dedicated group and **no**
    /// generic group: this caller's candidates are all its own hardware, while
    /// an org-less resolve of the same template reports `unprovisioned` and
    /// keeps filling.
    ///
    /// Released, not invalidated. The refusal is about *this caller*, not about
    /// the slot, and destroying a pod another org can still adopt would churn
    /// the pool once per create forever.
    CallerDedicatedOnly,
    /// A resolution failed for a reason that is **not** proof the config is
    /// dead, so the slot is handed back rather than taken out of the pool.
    ///
    /// This verdict is about the *slot's* fate and says nothing on its own
    /// about what the client saw — a momentary catalog failure and a reaped
    /// `templates` row both land here, and only the first is retryable. What
    /// separates them is the refusal the claim also reports, which carries the
    /// answer's class; this crate cannot name that type, since it sits above
    /// this one in the dependency graph, so see `PooledClaimRefusal` in
    /// `pplx-space-api`. Every cause:
    ///
    /// * The sandbox's own resolution hit a **catalog failure** — momentary, no
    ///   refusal reported, and the cold create is retried against the same
    ///   catalog and may well succeed.
    /// * The sandbox's own resolution found a **reaped `templates` row** or a
    ///   predicate disagreement. Standing, and reported as a refusal so a
    ///   strict `boot_mode=pool` create gets the cold path's own 500.
    /// * The claim's **second** resolution — for the pool's org-less subject —
    ///   failed for any reason, on a sandbox whose own set already resolved
    ///   dedicated-only. There the cold create succeeds on its dedicated
    ///   affinity and only the slot was affected.
    ///
    /// An org-specific template whose org has no compatible dedicated group is
    /// *not* here: that failure proves the template unhostable by any pooled
    /// pod, so it books [`Self::OrgSpecificTemplate`] and invalidates. The two
    /// verdicts therefore do not divide on whether a set was produced — neither
    /// produced one — but on whether the reason rules out every future caller.
    Unresolved,
    /// The slot's node is outside the set. The slot is taken out of the pool so
    /// the reconciler replaces it somewhere admissible; sustained non-zero
    /// means a node group was reassigned under resident warm slots.
    OutsideSet,
    /// The slot's node carries no node-group label. The adoption is refused —
    /// an `In (…)` term excludes an unlabeled node — but the slot is
    /// **released**, not invalidated, because this is the labeler lagging
    /// rather than the node changing groups.
    ///
    /// Expected in bursts: EKS strips an MNG-set label from live nodes on an
    /// unrelated MNG change, and the labeler repairs it on its next tick. A
    /// burst that decays is that window. Sustained non-zero means the labeler
    /// is not repairing — compare `node_group_labeler.suppressed_nodes` — and
    /// is worth acting on, because every claim on those nodes builds cold.
    LabelAbsent,
    /// The slot's node could not be read: the reflector has no entry for it.
    /// (An unscheduled pod also reaches the same branch, but the claim's
    /// usability gate makes that unreachable in production — see
    /// `pooled_pod_node_admission`.) The slot is handed back
    /// untouched and the create builds cold. A burst on process start is the
    /// node cache filling; sustained non-zero is not.
    Unknown,
}

impl PoolClaimAdmission {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::Unconstrained => "unconstrained",
            Self::UnprovisionedLabeledNode => "unprovisioned_labeled_node",
            Self::OrgSpecificTemplate => "org_specific_template",
            Self::CallerDedicatedOnly => "caller_dedicated_only",
            Self::Unresolved => "unresolved",
            Self::OutsideSet => "outside_set",
            Self::LabelAbsent => "label_absent",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for PoolClaimAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One warm-pool adoption decision.
///
/// Separate from [`resolved`] because that counter says only that a candidate
/// set was computed: `outcome:shared` increments identically whether the pod
/// was then adopted or refused, so without this one an adoption rate of zero
/// across a healthy pool is invisible.
pub fn pool_claim_admission(verdict: PoolClaimAdmission) {
    counter(
        "node_group_placement.pool_claim_admission",
        1,
        &[tag("verdict", verdict.as_str())],
    );
}

/// One restore whose node-group narrowing removed **every** fallback, leaving
/// the shortlist as the bare source pin.
///
/// Untagged and deliberately rare. It separates "the candidate set excluded
/// every fallback" from "the fleet is genuinely full", which produce the same
/// rendered pod: a required source pin with no alternatives, `Unschedulable` if
/// the source cannot take it. The first is a provisioning gap — a group with no
/// schedulable node, or a labeler that has not caught up — and the second is
/// ordinary load. Non-zero means restores are one busy node away from failing
/// for a reason no other series reports.
pub fn restore_shortlist_emptied() {
    counter("node_group_placement.restore_shortlist_emptied", 1, &[]);
}
