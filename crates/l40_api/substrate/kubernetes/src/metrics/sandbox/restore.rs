//! Per-restore placement metrics for source-aware and host-CPU-aware restore
//! placement.
//!
//! [`placement_directed`] fires once per restore pod the API substrate
//! creates, capturing where the pod was directed relative to its snapshot
//! source node, how the source was pinned, and the bounded [`HostCpuPlacement`]
//! decision (`host_cpu` tag). A `cross_node` sample with `pin=none` is emitted
//! both when no source was known and when a source-pinned pod was re-driven
//! cross-node after the source left it `Unschedulable`; both in-request and
//! retry re-drives tag the sample with the successor pod's own `host_cpu`
//! decision. A pod adopted after a `409` emits nothing.
//!
//! Emission is request-local, not durably deduplicated: a request that crashes
//! between creating a pod and emitting drops that sample, and a concurrent
//! re-drive race can record one extra. Both distortions are bounded by the
//! crash/concurrency rate of restore recovery — noise well inside the
//! cross-node-share signal this counter feeds — and are deliberately not worth
//! a durable per-execution emission marker.
//!
//! [`host_cpu_shortlist`] fires once per source-aware restore shortlist built
//! while a host-CPU allowlist is in effect (`sandbox.restore.host_cpu.shortlist`,
//! bounded `result` tag); silent when gate-off, withheld, or without a shortlist.
//!
//! With the gate on, each committed restore-pod create (and each cross-node
//! re-drive successor) also emits one `tracing::info!` line carrying
//! `sandbox_id`, `pod_name`, `pod_uid`, `restore_kind`, `host_cpu`,
//! `capture_host_cpu`, and `allowed_host_cpus` for per-pod join diagnostics.
//!
//! ## Host-CPU telemetry emission contract for rollout owners
//!
//! - **Pre-enable:** ensure the metrics backend allowlists `host_cpu` on
//!   `sandbox.restore.placement` (preserving existing allowed tags) and verify
//!   `host_cpu:off` on restore traffic before enabling the gate.
//! - **Post-enable:** once all API replicas enable the gate, `host_cpu:off`
//!   drops to zero; eligible remote full restores emit `none_excluded` when
//!   zero cached sandbox nodes are excluded, `rendered_unreachable` when only
//!   unreachable cached sandbox nodes are excluded, and `rendered` when at
//!   least one reachable sandbox node is excluded.
//! - **Rollback:** additive bounded telemetry; disabling the gate immediately
//!   returns to `host_cpu:off` and silences the shortlist counter and log line.
//!
//! [`cross_node_redrive`] fires once per in-request cross-node re-drive
//! attempt on a `required_affinity` pod the scheduler ruled `Unschedulable`.
//! A re-drive that fails, is dropped, or loses ownership returns before its
//! request emits a placement sample, so this counter is that request's only
//! record of the re-drive.
//!
//! [`claim_reverted`] fires once per failed fresh restore claim the API
//! rolls back toward `suspended`, tagged with what happened to the
//! execution the claim created. `execution_left_active` is the case that
//! still leaves an adoptable same-generation pod on a `suspended` row.
//!
//! End-to-end restore duration stays on the existing
//! `snapshot.restore.duration_ms` distribution (node side); this module owns
//! only the placement decision and its re-drive.

use pplx_space_metrics_emit::{counter, tag};

/// Where a restore pod landed relative to its snapshot's source node. How
/// faithfully the value reports the landing depends on the pin (see
/// [`SourcePin`]): `node_name` bypasses the scheduler (landing = source by
/// construction); `required_affinity` is outcome-corrected — the create path
/// watches the scheduler's decision and records the bound node, so
/// `CrossNode`/`required_affinity` means the pod landed on a shortlist
/// fallback (and a re-driven pod re-records as `pin:none`); `none` carries no
/// source targeting. The legacy `preferred_affinity` is a scoring preference
/// the scheduler may ignore, so a `SameNode`/`preferred_affinity` sample can
/// land cross-node — that gap is the very bug source-aware placement fixes.
/// Share queries and alerts must therefore scope to
/// `pin:required_affinity|none` **and** `placement:same_node|cross_node`
/// (excluding `placement:unknown`, the undecided-at-emit case), where the
/// value reports the landing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestorePlacement {
    /// Directed at the source node (via `spec.nodeName`, a required
    /// `matchFields` pin, or a preferred affinity term) so the source's local
    /// suspend bytes can be reused.
    SameNode,
    /// Directed at any eligible node through the portable S3 snapshot, carrying
    /// no source pin — either no source node was known, or the source-pinned
    /// pod was re-driven cross-node in-request after it went `Unschedulable`.
    CrossNode,
    /// A `required_affinity` pod whose scheduler decision was still undecided
    /// when the synchronous watch budget expired — the landing node is unknown
    /// at emit time, and the pod may still bind to a shortlist fallback. This
    /// is neither a confirmed same-node nor cross-node landing; share/alert
    /// queries must exclude `placement:unknown`.
    Unknown,
}

impl RestorePlacement {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SameNode => "same_node",
            Self::CrossNode => "cross_node",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for RestorePlacement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How a restore pod's source node was pinned at create time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourcePin {
    /// `spec.nodeName` direct assignment — no portable S3 fallback existed, so
    /// the pod can only restore from the source node's local bytes.
    NodeName,
    /// Required `nodeAffinity.matchFields: metadata.name` term (source-aware
    /// hard pin). Portable fallback exists; an `Unschedulable` source triggers
    /// an in-request cross-node re-drive.
    RequiredAffinity,
    /// Weight-100 preferred `nodeAffinity` term (legacy soft preference).
    PreferredAffinity,
    /// No source pin — the pod is free to schedule anywhere via S3.
    None,
}

impl SourcePin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NodeName => "node_name",
            Self::RequiredAffinity => "required_affinity",
            Self::PreferredAffinity => "preferred_affinity",
            Self::None => "none",
        }
    }
}

impl std::fmt::Display for SourcePin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bounded outcome of host-CPU restore placement evaluation for one restore pod.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HostCpuPlacement {
    /// The host-CPU restore placement gate is off.
    Off,
    /// The restore does not load a remote full VM snapshot (local-only,
    /// disk-only `Stopped` lifecycle, stopped materialization, or runtime
    /// upgrade).
    NotApplicable,
    /// No reachable schedulable node inside the restore's placement bounds
    /// published a canonical host-CPU label (including a cold node cache).
    WithheldNoLabeled,
    /// Reachable labeled nodes exist, but the snapshot's capture CPU is
    /// unknown.
    UnknownCapture,
    /// The capture CPU is known, but no reachable schedulable node inside the
    /// restore's placement bounds publishes a compatible CPU identity.
    WithheldNoCompatible,
    /// A compatible reachable host exists and the pod renders the paired
    /// `(HOST_CPU_LABEL In allowed) OR (HOST_CPU_LABEL DoesNotExist)` affinity
    /// to guard against unseen CPUs, while every currently cached labeled node
    /// satisfies `allowed` (zero cached nodes excluded).
    NoneExcluded,
    /// A compatible reachable host exists and the pod renders the paired CPU
    /// affinity; at least one cached node publishes an excluded CPU identity,
    /// but no reachable node inside the pod's placement bounds does.
    RenderedUnreachable,
    /// A compatible reachable host exists and the pod renders the paired CPU
    /// affinity, excluding at least one reachable node inside the pod's
    /// placement bounds.
    Rendered,
}

impl HostCpuPlacement {
    /// All valid `host_cpu` tag values on `sandbox.restore.placement`.
    #[cfg(test)]
    pub const ALL: &'static [Self] = &[
        Self::Off,
        Self::NotApplicable,
        Self::WithheldNoLabeled,
        Self::UnknownCapture,
        Self::WithheldNoCompatible,
        Self::NoneExcluded,
        Self::RenderedUnreachable,
        Self::Rendered,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::NotApplicable => "not_applicable",
            Self::WithheldNoLabeled => "withheld_no_labeled",
            Self::UnknownCapture => "unknown_capture",
            Self::WithheldNoCompatible => "withheld_no_compatible",
            Self::NoneExcluded => "none_excluded",
            Self::RenderedUnreachable => "rendered_unreachable",
            Self::Rendered => "rendered",
        }
    }
}

impl std::fmt::Display for HostCpuPlacement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One restore pod's placement decision, captured at create time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PlacementSample {
    pub placement: RestorePlacement,
    /// The source node still holds trusted local suspend bytes (a same-node
    /// restore is a local-copy option, not just an S3 pull).
    pub local_snapshot_present: bool,
    pub pin: SourcePin,
    pub host_cpu: HostCpuPlacement,
}

/// Emit the per-restore placement decision. Called once per created restore
/// pod on the winning materialization; see the module docs for the bounded
/// crash/concurrency distortions this request-local emission accepts.
pub fn placement_directed(sample: PlacementSample) {
    let tags = [
        tag("placement", sample.placement.as_str()),
        tag("local_snapshot_present", sample.local_snapshot_present),
        tag("pin", sample.pin.as_str()),
        tag("host_cpu", sample.host_cpu.as_str()),
    ];
    counter("sandbox.restore.placement", 1, &tags);
}

/// Bounded outcome of building a source-aware restore shortlist while a
/// host-CPU allowlist is in effect.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HostCpuShortlistResult {
    /// At least one CPU-compatible fallback node was listed (services-ready
    /// fallbacks when the readiness filter applies, otherwise all compatible
    /// fallbacks).
    Fallbacks,
    /// The source node's CPU is excluded, no viable services-ready compatible
    /// fallback existed, and only services-not-ready compatible fallbacks were
    /// listed.
    NotReadyFallback,
    /// No fallback node was listed and the source node is not known to be
    /// CPU-excluded (compatible, unlabeled, or uncached), leaving the bare
    /// source pin.
    SourceOnly,
    /// No fallback node was listed and the source node's CPU is excluded.
    Empty,
}

impl HostCpuShortlistResult {
    /// All valid `result` tag values on `sandbox.restore.host_cpu.shortlist`.
    #[cfg(test)]
    pub const ALL: &'static [Self] = &[
        Self::Fallbacks,
        Self::NotReadyFallback,
        Self::SourceOnly,
        Self::Empty,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fallbacks => "fallbacks",
            Self::NotReadyFallback => "not_ready_fallback",
            Self::SourceOnly => "source_only",
            Self::Empty => "empty",
        }
    }
}

impl std::fmt::Display for HostCpuShortlistResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Emit one host-CPU-constrained restore shortlist decision.
pub fn host_cpu_shortlist(result: HostCpuShortlistResult) {
    counter(
        "sandbox.restore.host_cpu.shortlist",
        1,
        &[tag("result", result.as_str())],
    );
}

/// Which request path ran a cross-node re-drive.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedrivePath {
    /// The create path's scheduling watch, in the attempt that created the
    /// pinned pod, saw it ruled `Unschedulable`.
    FreshCreate,
    /// The existing-pod path found an already-created pinned pod ruled
    /// `Unschedulable`.
    Retry,
}

impl RedrivePath {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FreshCreate => "fresh_create",
            Self::Retry => "retry",
        }
    }
}

impl std::fmt::Display for RedrivePath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How one cross-node re-drive attempt ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedriveOutcome {
    /// A successor without the source pin was created and persisted under the
    /// same generation.
    Redriven,
    /// This attempt created no successor: it found the pod bound, found a pod
    /// without the source pin at the name, or lost the successor POST to a
    /// concurrent re-drive.
    Retained,
    /// This attempt stepped aside without a successor of its own: its
    /// create-claim reset or its successor's persist matched no row it owns.
    /// That doesn't prove another attempt is driving the restore.
    OwnershipLost,
    /// The re-drive returned an error, which the caller propagates. It may
    /// have failed before or after deleting the pinned pod.
    Failed,
    /// The re-drive's future was dropped or unwound before it returned, for
    /// example when a caller's wait budget expired around it, including
    /// during cleanup after an outcome was already reached. It produced no
    /// result, so failure ratios should count it with `Failed`.
    Dropped,
}

impl RedriveOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Redriven => "redriven",
            Self::Retained => "retained",
            Self::OwnershipLost => "ownership_lost",
            Self::Failed => "failed",
            Self::Dropped => "dropped",
        }
    }
}

impl std::fmt::Display for RedriveOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Emit one cross-node re-drive attempt's outcome. A retry that re-drives the
/// same pinned pod again emits again, so this counts attempts, not sandboxes.
pub fn cross_node_redrive(path: RedrivePath, outcome: RedriveOutcome) {
    let tags = [tag("path", path.as_str()), tag("outcome", outcome.as_str())];
    counter("sandbox.restore.redrive", 1, &tags);
}

/// What a failed fresh restore claim's rollback did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RevertOutcome {
    /// Reverted to `suspended`, and the claim's execution was retired as
    /// abandoned.
    ExecutionRetired,
    /// Reverted to `suspended` with no active execution left.
    LifecycleOnly,
    /// Reverted to `suspended` with an execution still active: the claim's
    /// own, unproven, or one the claim reused rather than created.
    ExecutionLeftActive,
    /// The row had moved on from the claim; nothing was reverted.
    NotReverted,
}

impl RevertOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExecutionRetired => "execution_retired",
            Self::LifecycleOnly => "lifecycle_only",
            Self::ExecutionLeftActive => "execution_left_active",
            Self::NotReverted => "not_reverted",
        }
    }
}

impl std::fmt::Display for RevertOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Emit one failed fresh restore claim's rollback outcome.
pub fn claim_reverted(outcome: RevertOutcome) {
    counter(
        "sandbox.restore.claim_revert",
        1,
        &[tag("outcome", outcome.as_str())],
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn assert_bounded_vocab<'a>(values: impl IntoIterator<Item = &'a str>, expected: &[&str]) {
        let mut seen = BTreeSet::new();
        for v in values {
            assert!(
                v.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'),
                "{v}"
            );
            assert!(seen.insert(v), "duplicate tag value: {v}");
        }
        assert_eq!(seen, expected.iter().copied().collect());
    }

    #[test]
    fn host_cpu_telemetry_vocabularies_are_bounded_and_emitted() {
        assert_bounded_vocab(
            HostCpuPlacement::ALL.iter().map(|v| {
                assert_eq!(v.to_string(), v.as_str());
                let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
                placement_directed(PlacementSample {
                    placement: RestorePlacement::CrossNode,
                    local_snapshot_present: false,
                    pin: SourcePin::None,
                    host_cpu: *v,
                });
                let c = capture.finish();
                assert_eq!(c.len(), 1);
                assert_eq!(
                    (c[0].name.as_str(), c[0].value),
                    ("sandbox.restore.placement", 1)
                );
                assert!(c[0].tags.contains(&format!("host_cpu:{}", v.as_str())));
                v.as_str()
            }),
            &[
                "off",
                "not_applicable",
                "withheld_no_labeled",
                "unknown_capture",
                "withheld_no_compatible",
                "none_excluded",
                "rendered_unreachable",
                "rendered",
            ],
        );

        assert_bounded_vocab(
            HostCpuShortlistResult::ALL.iter().map(|r| {
                assert_eq!(r.to_string(), r.as_str());
                let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
                host_cpu_shortlist(*r);
                let c = capture.finish();
                assert_eq!(c.len(), 1);
                assert_eq!(
                    (c[0].name.as_str(), c[0].value),
                    ("sandbox.restore.host_cpu.shortlist", 1)
                );
                assert_eq!(c[0].tags, vec![format!("result:{}", r.as_str())]);
                r.as_str()
            }),
            &["fallbacks", "not_ready_fallback", "source_only", "empty"],
        );
    }
}
