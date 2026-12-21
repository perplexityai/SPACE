//! Host-CPU-aware restore placement: the capture CPU a restore pod must
//! require, the compatible CPU identities it accepts, and the bounded
//! instrumentation decision recorded for each restore pod.

use super::*;
use crate::metrics::sandbox::restore::HostCpuPlacement;

/// Resolved host-CPU placement decision for one restore pod create.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HostCpuPlacementDecision {
    pub(crate) outcome: HostCpuPlacement,
    pub(crate) capture_host_cpu: Option<HostCpu>,
    pub(crate) allowed_host_cpus: Vec<HostCpu>,
}

impl HostCpuPlacementDecision {
    fn without_constraint(outcome: HostCpuPlacement, capture_host_cpu: Option<HostCpu>) -> Self {
        Self {
            outcome,
            capture_host_cpu,
            allowed_host_cpus: Vec::new(),
        }
    }
}

impl KubernetesSubstrate {
    /// Evaluate the host-CPU placement constraint and its bounded telemetry
    /// outcome for one restore pod build.
    ///
    /// Returns an empty `allowed_host_cpus` (rendering no CPU constraint) when
    /// [`SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV`](pplx_space_sandbox_pod::SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV)
    /// is off, for disk-only or local-only restores, when no reachable node
    /// publishes a canonical CPU label, when the capture CPU is unknown
    /// (falling back to the uploader node's live label via
    /// [`Self::capture_host_cpu`]), or when no reachable schedulable node
    /// satisfies the pod's placement bounds with a compatible CPU
    /// ([`Self::restore_schedulable_node_exists`]).
    ///
    /// When `allowed_host_cpus` is non-empty, the pod builder renders
    /// `(HOST_CPU_LABEL In allowed_host_cpus) OR (HOST_CPU_LABEL DoesNotExist)`,
    /// leaving unlabeled nodes eligible while rejecting both already-published
    /// incompatible CPUs and newly joining unseen CPUs. The bounded `outcome`
    /// separates whether any currently cached node is excluded by that affinity:
    /// `Rendered` (a reachable node is excluded), `RenderedUnreachable` (only
    /// unreachable cached nodes are excluded), or `NoneExcluded` (zero currently
    /// cached nodes are excluded).
    pub(crate) async fn restore_host_cpu_decision(
        &self,
        sandbox: &Sandbox,
        context: &PodCreateContext<'_>,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<&PodEnvironment>,
    ) -> Result<HostCpuPlacementDecision, SubstrateError> {
        if !self
            .k8s
            .sandbox_pod_config
            .restore_host_cpu_placement_enabled
        {
            return Ok(HostCpuPlacementDecision::without_constraint(
                HostCpuPlacement::Off,
                None,
            ));
        }
        let storage_uri = match context {
            PodCreateContext::Restore(RestoreContext::UserRestore {
                suspend_restore_storage_uri: Some(storage_uri),
                runtime_upgrade: None,
                ..
            }) => *storage_uri,
            PodCreateContext::Restore(RestoreContext::Evacuation {
                suspend_restore_storage_uri: Some(storage_uri),
                stopped_materialization: None,
                ..
            }) => *storage_uri,
            _ => {
                return Ok(HostCpuPlacementDecision::without_constraint(
                    HostCpuPlacement::NotApplicable,
                    None,
                ));
            }
        };
        if sandbox.lifecycle.parse::<SandboxLifecycle>() == Ok(SandboxLifecycle::Stopped) {
            return Ok(HostCpuPlacementDecision::without_constraint(
                HostCpuPlacement::NotApplicable,
                None,
            ));
        }
        // Checked before the snapshot read: a cluster whose nodes publish no
        // CPU at all can't have a qualifying node, whatever the snapshot says.
        let bounds =
            RestorePlacementBounds::for_context(context, node_group_placement, environment);
        if !self.restore_schedulable_node_exists(bounds, |node| node_host_cpu(node).is_some()) {
            return Ok(HostCpuPlacementDecision::without_constraint(
                HostCpuPlacement::WithheldNoLabeled,
                None,
            ));
        }
        let Some(host_cpu) = self
            .store
            .snapshot_capture_host(sandbox.id, storage_uri)
            .await?
            .and_then(|capture| self.capture_host_cpu(&capture))
        else {
            return Ok(HostCpuPlacementDecision::without_constraint(
                HostCpuPlacement::UnknownCapture,
                None,
            ));
        };
        if !self.restore_schedulable_node_exists(bounds, |node| self.node_can_load(node, &host_cpu))
        {
            // Debug, not warn: this fires on every restore of such a snapshot
            // for as long as no reachable node has its CPU, which a fleet
            // change can make the norm, and which nodes carry which value is
            // directly visible on the Node objects.
            tracing::debug!(
                sandbox_id = %sandbox.id,
                %host_cpu,
                node_cache_ready = self.k8s.caches.nodes_ready(),
                "no schedulable node's CPU can load the snapshot's capture host CPU; restoring \
                 without a CPU constraint"
            );
            return Ok(HostCpuPlacementDecision::without_constraint(
                HostCpuPlacement::WithheldNoCompatible,
                Some(host_cpu),
            ));
        }
        let allowed_host_cpus = self.allowed_host_cpus(Some(&host_cpu));
        let selector = self.k8s.sandbox_pod_config.base_node_selector();
        let outcome = if self.restore_schedulable_node_exists(bounds, |node| {
            !node_matches_allowed_host_cpus(node, &allowed_host_cpus)
        }) {
            HostCpuPlacement::Rendered
        } else if self
            .k8s
            .caches
            .nodes
            .find(|node| {
                selector.matches(node) && !node_matches_allowed_host_cpus(node, &allowed_host_cpus)
            })
            .is_some()
        {
            HostCpuPlacement::RenderedUnreachable
        } else {
            HostCpuPlacement::NoneExcluded
        };
        Ok(HostCpuPlacementDecision {
            outcome,
            capture_host_cpu: Some(host_cpu),
            allowed_host_cpus,
        })
    }

    /// The capture host CPU a restore pod must require so it lands only where
    /// the snapshot's vCPU state can be loaded, or `None` to render no CPU
    /// constraint. See [`Self::restore_host_cpu_decision`].
    #[cfg(test)]
    pub(crate) async fn restore_host_cpu_requirement(
        &self,
        sandbox: &Sandbox,
        context: &PodCreateContext<'_>,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<&PodEnvironment>,
    ) -> Result<Option<HostCpu>, SubstrateError> {
        let decision = self
            .restore_host_cpu_decision(sandbox, context, node_group_placement, environment)
            .await?;
        Ok((!decision.allowed_host_cpus.is_empty())
            .then_some(decision.capture_host_cpu)
            .flatten())
    }

    /// Emit the gate-only per-restore-pod diagnostic log line for a committed
    /// fresh restore pod create or committed cross-node re-drive successor,
    /// carrying the pod's identity and host-CPU placement decision.
    pub(crate) fn log_restore_pod_host_cpu_decision(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        restore_kind: &'static str,
        decision: &HostCpuPlacementDecision,
    ) {
        if !self
            .k8s
            .sandbox_pod_config
            .restore_host_cpu_placement_enabled
        {
            return;
        }
        let allowed_host_cpus = decision
            .allowed_host_cpus
            .iter()
            .map(HostCpu::as_str)
            .collect::<Vec<_>>()
            .join(",");
        tracing::info!(
            sandbox_id = %sandbox_id,
            pod_name = %pod.name(),
            pod_uid = pod.uid().unwrap_or(""),
            restore_kind,
            host_cpu = %decision.outcome,
            capture_host_cpu = decision
                .capture_host_cpu
                .as_ref()
                .map(HostCpu::as_str)
                .unwrap_or(""),
            allowed_host_cpus = %allowed_host_cpus,
            "restore pod host-CPU placement decision"
        );
    }

    /// Whether `node` publishes a CPU that can load state captured on
    /// `capture`. An unlabeled node doesn't count: it isn't known to.
    fn node_can_load(&self, node: &Node, capture: &HostCpu) -> bool {
        node_host_cpu(node).is_some_and(|host| self.host_cpu_can_load(capture, &host))
    }

    /// Whether a host of CPU `host` can load state captured on `capture`, per
    /// the configured compatibility list.
    fn host_cpu_can_load(&self, capture: &HostCpu, host: &HostCpu) -> bool {
        self.k8s
            .sandbox_pod_config
            .host_cpu_compatibility
            .can_load(capture, host)
    }

    /// The CPU identities a restore pod for `capture` accepts when a node is
    /// labeled: `capture` itself plus any loaders configured in
    /// [`HostCpuCompatibility`](pplx_space_host_cpu::HostCpuCompatibility),
    /// sorted. Empty when `capture` is `None`. Rendered as `In` ORed with
    /// `DoesNotExist`, this leaves unlabeled nodes eligible while rejecting
    /// every incompatible labeled CPU — including unseen CPU models that join
    /// while a pod waits.
    pub(crate) fn allowed_host_cpus(&self, capture: Option<&HostCpu>) -> Vec<HostCpu> {
        let Some(capture) = capture else {
            return Vec::new();
        };
        self.k8s
            .sandbox_pod_config
            .host_cpu_compatibility
            .compatible_loaders(capture)
    }

    /// Whether the node cache shows a node a restore pod could land on that
    /// also satisfies `matches`: schedulable, carrying the sandbox node
    /// selector, not placement-blocked when that exclusion is rendered, inside
    /// `node_group_placement`'s candidate set, publishing a required
    /// `environment`, and carrying `extra_required_label` (an evacuation's
    /// cohort pin) when those are given, and without a `NoSchedule` or
    /// `NoExecute` taint the pod's tolerations don't cover. Those are the
    /// constraints the pod builder renders alongside the CPU term, so a
    /// matching node failing any of them can't host the pod. `false` while the
    /// cache is cold, since it can't show that any node qualifies.
    fn restore_schedulable_node_exists(
        &self,
        bounds: RestorePlacementBounds<'_>,
        matches: impl Fn(&Node) -> bool,
    ) -> bool {
        if !self.k8s.caches.nodes_ready() {
            return false;
        }
        let RestorePlacementBounds {
            node_group_placement,
            environment,
            extra_required_label,
            extra_tolerations,
        } = bounds;
        // The tolerations the pod builder renders for a restore: the
        // evacuation's, plus the dedicated-group one when the placement
        // targets dedicated capacity. Restores never carry a node-pool pin.
        let mut tolerations = extra_tolerations.to_vec();
        tolerations.extend(node_group_placement.and_then(NodeGroupPlacement::dedicated_toleration));
        let config = &self.k8s.sandbox_pod_config;
        let selector = config.base_node_selector();
        self.k8s
            .caches
            .nodes
            .find(|node| {
                adapter::node_schedulable(node)
                    && selector.matches(node)
                    && (!config.ssd_headroom_tier_affinity
                        || adapter::node_not_placement_blocked(node))
                    && node_group_placement.is_none_or(|placement| {
                        node_group_label(node).is_some_and(|group| placement.admits_group(group))
                    })
                    && environment.filter(|env| env.required).is_none_or(|env| {
                        node.metadata.labels.as_ref().is_some_and(|labels| {
                            pplx_space_sandbox_pod::node_publishes_environment(
                                labels,
                                &env.reference,
                            )
                        })
                    })
                    && extra_required_label.is_none_or(|(key, value)| {
                        node.metadata
                            .labels
                            .as_ref()
                            .and_then(|labels| labels.get(key))
                            .is_some_and(|label| label == value)
                    })
                    && node_taints_tolerated(node, &tolerations)
                    && matches(node)
            })
            .is_some()
    }

    /// The CPU that captured a snapshot: the recorded identity (on the row
    /// itself or an earlier ready backup of the same immutable artifact), else
    /// the live [`HOST_CPU_LABEL`] of the node that uploaded it when no other
    /// node uploaded the same artifact and the snapshot is not a fork. The
    /// label is only taken from a Node object created before the snapshot's
    /// second: node names derive from the instance's IP, so a replacement
    /// instance can reuse the uploader's name, and its Node object is newer
    /// than the snapshot. `None` means unknown.
    fn capture_host_cpu(
        &self,
        capture: &pplx_space_snapshot_store::capture_host::SnapshotCaptureHostRow,
    ) -> Option<HostCpu> {
        let recorded = capture
            .recorded_host_cpu
            .as_deref()
            .and_then(|value| match HostCpu::parse(value) {
                Ok(host_cpu) => Some(host_cpu),
                Err(error) => {
                    tracing::warn!(
                        recorded = %value,
                        %error,
                        "ignoring an invalid recorded snapshot capture host CPU"
                    );
                    None
                }
            });
        recorded.or_else(|| {
            let node = self
                .k8s
                .caches
                .node_by_name(capture.source_node_name.as_deref()?)?;
            let created = node.metadata.creation_timestamp.as_ref()?.0.as_second();
            // `creationTimestamp` has whole-second precision, so a Node from
            // the snapshot's own second is ambiguous and doesn't count.
            ((created as f64) < capture.snapshot_epoch_seconds.floor())
                .then(|| node_host_cpu(&node))
                .flatten()
        })
    }
}
